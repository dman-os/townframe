//! Publish a clean projection and then append its addresses to the intxt's Body. Original capture
//! data is not an input to these writes.

use super::*;
use big_cabinet_core::DatumPin;
use big_cabinet_core::DatumReference;
use big_cabinet_core::Location;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::WriteReceipt;
use big_cabinet_core::reference::ReferenceDocId;
use intxt_core::work::GitCommitEntry;
use intxt_core::work::GitCommitResult;

/// The deliberately public inputs to an association. The capture selector, source location and
/// local Git verification never enter this type.
pub struct Selection {
    repository: String,
    base: String,
    tip: String,
    result: Option<String>,
}

impl Selection {
    /// The author must verify ancestry in the recorded checkout before constructing a selection.
    pub fn external(
        repository: String,
        base: String,
        tip: String,
        result: Option<String>,
    ) -> Result<Self, Error> {
        let oid = |value: &str| {
            matches!(value.len(), 40 | 64)
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };
        if repository.trim().is_empty() || repository.chars().any(char::is_control) {
            return Err(Error::Selection("give a public repository label".into()));
        }
        if !oid(&base) || !oid(&tip) || base.len() != tip.len() || base == tip {
            return Err(Error::Selection(
                "a range needs distinct full base and tip object IDs".into(),
            ));
        }
        Ok(Self {
            repository,
            base,
            tip,
            result,
        })
    }
}

/// Entries this version can interpret. Unknown entries stay in the Body as references.
#[derive(Debug)]
pub enum Entry {
    GitRange(GitCommitEntry),
    GitResult(GitCommitResult),
    Unknown,
}

impl<H: HttpTransport + Clone> Native<H> {
    /// Resolve this cut's entry kinds in Body order. A reference cannot expand the read scope.
    pub async fn read_entries(
        &self,
        drawer: DrawerId,
        index: &DocId,
        body: &Body,
    ) -> Result<Vec<Entry>, Error> {
        if body.order.is_empty() {
            return Ok(Vec::new());
        }
        let reader = self
            .association_reader(drawer, [GitCommitEntry::ID, GitCommitResult::ID])
            .await?;
        let client = self.client();
        let mut entries = Vec::with_capacity(body.order.len());
        for reference in &body.order {
            let tag = reference.key().tag().as_str();
            if !matches!(tag, GitCommitEntry::ID | GitCommitResult::ID) {
                entries.push(Entry::Unknown);
                continue;
            }
            let doc_id = match reference.document() {
                ReferenceDocId::Concrete(doc) => doc,
                ReferenceDocId::SelfDoc => index,
            };
            let mut read = client
                .call(
                    RequestContext::root(),
                    ReadDatums {
                        capability: reader,
                        doc_id: doc_id.clone(),
                        at: At::Current,
                        datums: Some([reference.key().clone()].into()),
                        optimistic: false,
                    },
                )
                .await?;
            let Some(DatumRead::Accepted { value, .. }) = read.datums.remove(reference.key())
            else {
                return Err(IntxtError::Incomplete.into());
            };
            let entry = match tag {
                GitCommitEntry::ID => serde_json::from_value(value).map(Entry::GitRange),
                GitCommitResult::ID => serde_json::from_value(value).map(Entry::GitResult),
                _ => unreachable!(),
            }
            .map_err(|error| IntxtError::Invalid(error.to_string()))?;
            entries.push(entry);
        }
        Ok(entries)
    }

    /// Append a publication occurrence. Use a fresh command for each invocation; only the
    /// command-keyed writes can be retried here, not the source allocation. A supply that succeeds
    /// before a conflicting Body append can leave a listed clean projection with no Body entry.
    pub async fn associate(
        &self,
        root: &DrawerView,
        selection: Selection,
        command: CommandId,
    ) -> Result<DatumReference, Error> {
        if self.records(&UNIVERSE).await?.1 != Some(true) {
            return Err(Error::NotInstalled);
        }
        let client = self.client();
        let read_cap = self
            .association_reader(root.drawer.drawer, [Intxt::ID, Title::ID, Body::ID])
            .await?;
        let Some((index_doc, _)) = Caller::new(self.0.clone(), read_cap).open(root).await? else {
            return Err(IntxtError::Incomplete.into());
        };
        let body_key = record_key::<Body>();
        let mut read = client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability: read_cap,
                    doc_id: index_doc.clone(),
                    at: At::Current,
                    datums: Some([body_key.clone(), record_key::<Intxt>()].into()),
                    optimistic: false,
                },
            )
            .await?;
        if !matches!(
            read.datums.get(&record_key::<Intxt>()),
            Some(DatumRead::Accepted { .. })
        ) {
            return Err(IntxtError::Incomplete.into());
        }
        let Some(DatumRead::Accepted { value, .. }) = read.datums.remove(&body_key) else {
            return Err(IntxtError::Incomplete.into());
        };
        let mut body: Body = serde_json::from_value(value)
            .map_err(|error| IntxtError::Invalid(error.to_string()))?;
        let writer = self.association_writer(&index_doc, [Body::ID]).await?;
        let entries = self.project(&root.drawer, selection, &command).await?;
        let occurrence = entries[0].clone();
        body.order.extend(entries);
        self.association_write(WriteDatums {
            capability: writer,
            command: Some(command),
            drawer: root.drawer.drawer,
            doc_id: index_doc,
            mode: WriteMode::IfDocUnchanged { heads: read.heads },
            set: [(
                body_key,
                serde_json::to_value(body).expect("Body serializes"),
            )]
            .into(),
            remove: Default::default(),
        })
        .await?;
        Ok(occurrence)
    }

    async fn project(
        &self,
        root: &DrawerRef,
        selection: Selection,
        command: &CommandId,
    ) -> Result<Vec<DatumReference>, Error> {
        // A separate owner prevents the intxt from owning the selected content. Start fresh for
        // each occurrence: even the projection's older heads never contain private source data.
        let source = self
            .client()
            .call(
                RequestContext::root(),
                CreateDrawer {
                    capability: None,
                    accepts: None,
                },
            )
            .await
            .map_err(Error::allocation)?;
        let placement = self.put(&source, None).await?;
        if !placement.listed || placement.kind != EntryKind::Owned {
            return Err(Error::NotListed);
        }
        let doc = placement.doc;
        let writer = self
            .association_writer(&doc, [GitCommitEntry::ID, GitCommitResult::ID])
            .await?;
        let range = GitCommitEntry {
            repository: Some(selection.repository),
            base: Some(selection.base),
            tip: selection.tip,
            pack: None,
            patch: None,
            extra: Default::default(),
        };
        let reference = |key| DatumReference::new(ReferenceDocId::Concrete(doc.clone()), key);
        let entry = reference(record_key::<GitCommitEntry>());
        let write = |part, key, value, mode| WriteDatums {
            capability: writer,
            command: Some(
                CommandId::try_from(format!(
                    "intxt-{part}-{}",
                    blake3::hash(command.as_str().as_bytes()).to_hex()
                ))
                .expect("a short digest is a command id"),
            ),
            drawer: source.drawer,
            doc_id: doc.clone(),
            mode,
            set: [(key, value)].into(),
            remove: Default::default(),
        };
        let receipt = self
            .association_write(write(
                "range",
                entry.key().clone(),
                serde_json::to_value(range).expect("range serializes"),
                WriteMode::AtCurrent,
            ))
            .await?;
        let mut entries = vec![entry.clone()];
        if let Some(text) = selection.result {
            let read = self
                .client()
                .call(
                    RequestContext::root(),
                    ReadDatums {
                        capability: self
                            .association_reader(source.drawer, [GitCommitEntry::ID])
                            .await?,
                        doc_id: doc.clone(),
                        at: At::Heads(receipt.heads),
                        datums: Some([entry.key().clone()].into()),
                        optimistic: false,
                    },
                )
                .await?;
            if !matches!(
                read.datums.get(entry.key()),
                Some(DatumRead::Accepted { .. })
            ) {
                return Err(IntxtError::Incomplete.into());
            }
            let result = GitCommitResult {
                text,
                revision: DatumPin::new(
                    Location::new(entry.pinned(read.heads.clone()), None).expect("datum location"),
                ),
                extra: Default::default(),
            };
            let key = record_key::<GitCommitResult>();
            self.association_write(write(
                "result",
                key.clone(),
                serde_json::to_value(result).expect("result serializes"),
                WriteMode::IfDocUnchanged { heads: read.heads },
            ))
            .await?;
            entries.push(reference(key));
        }
        let supplied = self.put(root, Some(doc.clone())).await?;
        assert_eq!(supplied.doc, doc, "supply does not allocate a document");
        if !supplied.listed || supplied.kind != EntryKind::Shared {
            return Err(Error::NotSupplied);
        }
        Ok(entries)
    }

    async fn association_write(&self, request: WriteDatums) -> Result<WriteReceipt, Error> {
        let client = self.client();
        match client.call(RequestContext::root(), request.clone()).await {
            Err(ClientError::Transport {
                outcome_unknown: true,
                ..
            }) => {
                // Cabinet replays the receipt for the exact same command and payload. Never
                // recompute an append after a lost response, and never retry an allocation here.
                Ok(client.call(RequestContext::root(), request).await?)
            }
            result => Ok(result?),
        }
    }

    async fn association_writer<const N: usize>(
        &self,
        doc: &DocId,
        tags: [&'static str; N],
    ) -> Result<CapId, Error> {
        self.association_scope(DocScope {
            write: [(doc.clone(), kinds(tags))].into(),
            ..DocScope::default()
        })
        .await
    }

    async fn association_reader<const N: usize>(
        &self,
        drawer: DrawerId,
        tags: [&'static str; N],
    ) -> Result<CapId, Error> {
        self.association_scope(DocScope {
            drawers: [(
                DocId::new(drawer.node().0),
                DrawerReach {
                    access: DrawerAccess::Read,
                    read: kinds(tags),
                    write: DatumKinds::Only(Default::default()),
                },
            )]
            .into(),
            ..DocScope::default()
        })
        .await
    }

    async fn association_scope(&self, scope: DocScope) -> Result<CapId, Error> {
        Ok(self
            .client()
            .call(
                RequestContext::root(),
                MintDocCapability {
                    capability: None,
                    rights: Rights::USE,
                    subject: None,
                    scope,
                },
            )
            .await?
            .capability_id)
    }
}

fn record_key<T: DatumMember>() -> DatumKey {
    DatumKey::from_text(T::ID, "main").expect("a valid record key")
}

fn kinds(tags: impl IntoIterator<Item = &'static str>) -> DatumKinds {
    DatumKinds::Only(
        tags.into_iter()
            .map(|tag| DatumTag::new(tag).expect("a valid record kind"))
            .collect(),
    )
}
