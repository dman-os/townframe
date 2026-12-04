use crate::documents::RetainedRepresentation;
mod sqlite;
use crate::ownership::OwnershipTransaction;
use crate::ownership::Writer;
use crate::parts::Parts;
use crate::service::BlobService;
use crate::workers::MetadataCapabilities;
use big_automata_rpc_core::ObjKey;
use big_blobs_core::BlobId;
use big_blobs_core::BlobPin;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumsRead;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use futures::future::BoxFuture;
use service_client_core_rs::transport::Client;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use sqlite_rs::Database;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

/// Whether this node can commit to an inventory doc: its own keyhive standing on it, the
/// predicate the hive's commit gate enforces. The metadata capability cannot answer this: it is
/// minted by the operator, a cabinet superuser on every drawer the node knows, including a
/// drawer synced in from a peer where the node holds only keyhive Read.
pub(crate) type InventoryWriteAccess =
    Arc<dyn Fn(DocId) -> BoxFuture<'static, Res<bool>> + Send + Sync>;

/// The drawer whose descriptor names an inventory, which a write to it goes through (`None`: no
/// followed drawer names it, so it is not this node's to write).
pub(crate) type InventoryDrawer =
    Arc<dyn Fn(DocId) -> BoxFuture<'static, Res<Option<big_cabinet_core::drawer::node::DrawerId>>> + Send + Sync>;

pub(crate) struct Retention {
    sql: Database,
    service: Arc<BlobService>,
    docs: Client<DocsProtocol>,
    metadata: MetadataCapabilities,
    writable: InventoryWriteAccess,
    drawer_of: InventoryDrawer,
    parts: Parts,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WriterTarget {
    drawer: DocId,
    name: String,
    inventory: DocId,
}

impl Retention {
    pub(crate) async fn migrate(sql: &Database) -> Res<()> {
        crate::drawers::migrate(sql).await?;
        sql.apply_migrations(
            "big_blobs_retention_migrations",
            sqlite::queries::MIGRATIONS,
        )
        .await?;
        Ok(())
    }

    pub async fn new(
        sql: Database,
        service: Arc<BlobService>,
        docs: Client<DocsProtocol>,
        metadata: MetadataCapabilities,
        writable: InventoryWriteAccess,
        drawer_of: InventoryDrawer,
        parts: Parts,
    ) -> Res<Self> {
        Self::migrate(&sql).await?;
        let retention = Self {
            sql,
            service,
            docs,
            metadata,
            writable,
            drawer_of,
            parts,
        };
        let service = Arc::clone(&retention.service);
        retention
            .service
            .ownership
            .transaction(move |ownership| {
                Box::pin(async move {
                    sqlite::queries::refresh_effects(ownership.sql()).await?;
                    let digests = sqlite::queries::effect_digests(ownership.sql())
                        .await?
                        .into_iter()
                        .collect();

                    Self::reconcile(&service, ownership, digests).await
                })
            })
            .await?;
        retention.expire_uploads().await?;
        Ok(retention)
    }

    async fn reconcile(
        service: &BlobService,
        ownership: &mut OwnershipTransaction<impl Writer>,
        digests: BTreeSet<String>,
    ) -> Res<()> {
        for digest in digests {
            let id: BlobId = digest.parse()?;
            let available = ownership.contains(&id).await? || service.stat(&id).await?.is_some();

            let documents =
                sqlite::queries::retention_docs_by_digest(ownership.sql(), digest.clone()).await?;
            let claims = sqlite::queries::writer_claims_by_digest(ownership.sql(), digest.clone())
                .await?
                .into_iter()
                .map(|row| (row.doc_id, row.drawer_id, row.name, row.inventory_id))
                .collect::<Vec<_>>();
            let effects =
                sqlite::queries::writer_effects_by_digest(ownership.sql(), digest).await?;
            let mut document_owners = Vec::new();
            let mut writer_owners = Vec::new();
            if available {
                for document in documents {
                    document_owners.push(format!("document:retention:{document}"));
                }
                for claim in claims {
                    writer_owners.push(format!(
                        "writer:retention:claim:{}",
                        serde_json::to_string(&claim)?
                    ));
                }
                for inventory in effects {
                    writer_owners.push(format!("writer:retention:effect:{inventory}"));
                }
            }
            let document = ("document:retention:", document_owners);
            let writer = ("writer:retention:", writer_owners);
            let ordered = if document.1.is_empty() {
                [writer, document]
            } else {
                [document, writer]
            };
            for (prefix, owners) in ordered {
                ownership.reconcile(prefix, &id, &owners).await?;
            }
        }
        Ok(())
    }

    async fn read(&mut self, doc: &DocId, datums: BTreeSet<DatumKey>) -> Res<Option<DatumsRead>> {
        match self
            .metadata
            .call(doc, false, |capability| {
                self.docs.call(
                    RequestContext::root(),
                    ReadDatums {
                        capability,
                        doc_id: doc.clone(),
                        at: At::Current,
                        datums: Some(datums),
                        optimistic: false,
                    },
                )
            })
            .await
        {
            Ok(read) => Ok(Some(read)),
            Err(ClientError::Method(
                DocsError::Denied
                | DocsError::DocNotFound { .. }
                | DocsError::Pending { .. }
                | DocsError::UnknownHeads { .. }
                | DocsError::AuthorityUnavailable(_)
                | DocsError::Access(_),
            )) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn candidates(&self, doc: &DocId) -> Res<Vec<WriterTarget>> {
        let rows = sqlite::queries::candidate_targets(&self.sql, doc.to_string()).await?;
        rows.into_iter()
            .map(|row| {
                Ok(WriterTarget {
                    drawer: row.drawer_id.parse()?,
                    name: row.name,
                    inventory: row.doc_id.parse()?,
                })
            })
            .collect()
    }

    /// Brings the pins `doc` is retained under into the inventories its drawers name, from the
    /// drawer mirror ([`crate::drawers`]): a drawer that lists the doc and names the inventory
    /// claims for it, and one that stopped listing it (or naming the inventory) releases.
    async fn refresh_targets(&mut self, doc: &DocId) -> Res<()> {
        for target in self.candidates(doc).await? {
            // A doc is a candidate for the inventory of every drawer that lists it, and a drawer
            // synced in from a peer may grant this node only Read: its inventory is that peer's to
            // pin into, not ours. Such a target is left exactly as it stands: never newly claimed,
            // and claims made while the node could write are kept until it can write again (ADR 026
            // §5: an unwritable inventory must not shrink retention). Asking first keeps retention
            // from staging pins that keyhive refuses at commit; a grant arriving later rearms the
            // work queue through the permissions ingress, which reruns this.
            if !(self.writable)(target.inventory.clone()).await? {
                continue;
            }
            let current = !sqlite::queries::target_current(
                &self.sql,
                doc.to_string(),
                target.drawer.to_string(),
                target.name.clone(),
                target.inventory.to_string(),
            )
            .await?
            .is_empty();
            self.update_target(doc, &target, current.then_some(&target.inventory))
                .await?;
        }
        Ok(())
    }

    async fn update_target(
        &self,
        doc: &DocId,
        target: &WriterTarget,
        inventory: Option<&DocId>,
    ) -> Res<()> {
        let doc = doc.clone();
        let target = target.clone();
        let inventory = inventory.cloned();
        let service = Arc::clone(&self.service);
        self.service
            .ownership
            .transaction(move |ownership| {
                Box::pin(async move {
                    let inventory = inventory.as_ref();
                    let tx = ownership.sql();
                    let params = (
                        doc.to_string(),
                        target.drawer.to_string(),
                        target.name.as_str(),
                    );
                    let previous = sqlite::queries::writer_target_inventory(
                        tx,
                        params.0.clone(),
                        params.1.clone(),
                        params.2.to_owned(),
                    )
                    .await?;
                    let claims = sqlite::queries::target_claims(
                        tx,
                        params.0.clone(),
                        params.1.clone(),
                        params.2.to_owned(),
                    )
                    .await?
                    .into_iter()
                    .map(|row| (row.digest, row.length_octets as u64))
                    .collect::<Vec<_>>();
                    let desired = if inventory.is_some() {
                        sqlite::queries::target_retention(tx, doc.to_string())
                            .await?
                            .into_iter()
                            .map(|row| (row.digest, row.length_octets as u64))
                            .collect()
                    } else {
                        Vec::new()
                    };
                    if previous.as_ref() == inventory.map(ToString::to_string).as_ref()
                        && claims == desired
                    {
                        return Ok(());
                    }
                    sqlite::queries::retention_effects_from_claims(
                        tx,
                        params.0.clone(),
                        params.1.clone(),
                        params.2.to_owned(),
                    )
                    .await?;
                    sqlite::queries::writer_effects_from_claims(
                        tx,
                        params.0.clone(),
                        params.1.clone(),
                        params.2.to_owned(),
                    )
                    .await?;
                    sqlite::queries::delete_claims(
                        tx,
                        params.0.clone(),
                        params.1.clone(),
                        params.2.to_owned(),
                    )
                    .await?;
                    sqlite::queries::delete_targets(
                        tx,
                        params.0.clone(),
                        params.1.clone(),
                        params.2.to_owned(),
                    )
                    .await?;

                    if let Some(inventory) = inventory {
                        sqlite::queries::insert_target(
                            tx,
                            params.0.clone(),
                            params.1.clone(),
                            params.2.to_owned(),
                            inventory.to_string(),
                        )
                        .await?;
                        sqlite::queries::insert_claims_from_retention(
                            tx,
                            params.0.clone(),
                            params.1.clone(),
                            params.2.to_owned(),
                            inventory.to_string(),
                        )
                        .await?;
                    }
                    sqlite::queries::retention_effects_from_claims(
                        tx,
                        params.0.clone(),
                        params.1.clone(),
                        params.2.to_owned(),
                    )
                    .await?;
                    sqlite::queries::writer_effects_from_claims(
                        tx,
                        params.0,
                        params.1,
                        params.2.to_owned(),
                    )
                    .await?;

                    let digests = claims
                        .into_iter()
                        .chain(desired)
                        .map(|(digest, _)| digest)
                        .collect();
                    Self::reconcile(&service, ownership, digests).await
                })
            })
            .await
    }

    pub(crate) async fn is_inventory(&self, doc: &DocId) -> Res<bool> {
        Ok(!sqlite::queries::is_inventory(&self.sql, doc.to_string())
            .await?
            .is_empty())
    }

    pub async fn replace(
        &mut self,
        doc: &DocId,
        pairs: &[RetainedRepresentation],
        pins: BTreeMap<BlobId, u64>,
        preserve: bool,
    ) -> Res<()> {
        let mut representations = Vec::new();
        for pair in pairs {
            let Some(plain) = self.service.stat(&pair.plaintext).await? else {
                return Err(eyre::eyre!(
                    "a retained representation has no plaintext bytes"
                ));
            };
            // The ciphertext is what an inventory claims (its row links the plaintext); the plaintext
            // digest is retained beside it without a link, like a pin, and claimed by no inventory.
            representations.push((
                pair.ciphertext,
                Some(pair.plaintext.to_string()),
                pair.length_octets,
            ));
            representations.push((pair.plaintext, None, plain.length_octets));
        }
        let doc_id = doc.to_string();
        let service = Arc::clone(&self.service);
        self.service
            .ownership
            .transaction(move |ownership| {
                Box::pin(async move {
                    let tx = ownership.sql();
                    let mut digests: BTreeSet<String> =
                        sqlite::queries::retention_digests(tx, doc_id.clone())
                            .await?
                            .into_iter()
                            .collect();
                    sqlite::queries::retention_effects_for_doc(tx, doc_id.clone()).await?;
                    if !preserve {
                        sqlite::queries::delete_retention_doc(tx, doc_id.clone()).await?;
                    }
                    for (digest, plaintext, length) in representations {
                        match plaintext {
                            Some(plaintext) => {
                                sqlite::queries::insert_retention_plain(
                                    tx,
                                    doc_id.clone(),
                                    digest.to_string(),
                                    plaintext,
                                    i64::try_from(length)?,
                                )
                                .await?;
                            }
                            None => {
                                sqlite::queries::insert_retention_plaintext(
                                    tx,
                                    doc_id.clone(),
                                    digest.to_string(),
                                    i64::try_from(length)?,
                                )
                                .await?;
                            }
                        }
                    }
                    for (digest, length) in pins {
                        sqlite::queries::insert_retention_pin(
                            tx,
                            doc_id.clone(),
                            digest.to_string(),
                            i64::try_from(length)?,
                        )
                        .await?;
                    }
                    sqlite::queries::retention_effects_for_doc(tx, doc_id.clone()).await?;
                    digests.extend(sqlite::queries::retention_digests(tx, doc_id).await?);
                    Self::reconcile(&service, ownership, digests).await
                })
            })
            .await?;
        self.refresh_targets(doc).await?;
        Ok(())
    }

    async fn write_pin(
        &mut self,
        inventory: &DocId,
        id: &BlobId,
        length: Option<u64>,
    ) -> Res<bool> {
        let key = DatumKey::from_text(BlobPin::ID, id.digest_str())?;
        let Some(read) = self.read(inventory, BTreeSet::from([key.clone()])).await? else {
            return Ok(false);
        };
        let current = match read.datums.get(&key) {
            Some(DatumRead::Accepted { value, .. }) => Some(value),
            Some(
                DatumRead::Pending { .. }
                | DatumRead::Undecodable { .. }
                | DatumRead::Rejected { .. },
            ) => return Ok(false),
            _ => None,
        };
        let value = length
            .map(|length| {
                let mut pin = match current {
                    Some(value) => serde_json::from_value::<BlobPin>(value.clone())?,
                    None => BlobPin {
                        length_octets: length,
                        extra: Default::default(),
                    },
                };
                pin.length_octets = length;
                serde_json::to_value(pin)
            })
            .transpose()?;
        let (set, remove) = if current == value.as_ref() {
            (BTreeMap::new(), BTreeSet::new())
        } else {
            match value {
                Some(value) => (BTreeMap::from([(key, value)]), BTreeSet::new()),
                None => (BTreeMap::new(), BTreeSet::from([key])),
            }
        };
        // the drawer whose descriptor names the inventory; none names it: not this node's to write
        let Some(drawer) = (self.drawer_of)(inventory.clone()).await? else {
            return Ok(false);
        };
        match self
            .metadata
            .call(inventory, true, |capability| {
                self.docs.call(
                    RequestContext::root(),
                    WriteDatums {
                        capability,
                        command: None,
                        drawer,
                        doc_id: inventory.clone(),
                        mode: WriteMode::IfDocUnchanged { heads: read.heads },
                        set,
                        remove,
                    },
                )
            })
            .await
        {
            Ok(_) => Ok(true),
            Err(ClientError::Method(
                DocsError::Conflict { .. }
                | DocsError::Denied
                | DocsError::DocNotFound { .. }
                | DocsError::Pending { .. }
                | DocsError::UnknownHeads { .. }
                | DocsError::AuthorityUnavailable(_)
                | DocsError::Access(_),
            )) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn flush_writers(&mut self) -> Res<BTreeSet<DocId>> {
        let effects = sqlite::queries::writer_effects(&self.sql).await?;
        let mut changed = BTreeSet::new();
        for effect in effects {
            let inventory = effect.inventory_id;
            let digest = effect.digest;
            let inventory_id: DocId = inventory.parse()?;
            let id: BlobId = digest.parse()?;
            let lengths =
                sqlite::queries::claim_lengths(&self.sql, inventory.clone(), digest.clone())
                    .await?;
            eyre::ensure!(
                lengths.len() <= 1,
                "writer claims disagree on object length"
            );
            let length = lengths.first().copied().map(u64::try_from).transpose()?;
            let written = self.write_pin(&inventory_id, &id, length).await?;
            tracing::info!(inventory = %inventory_id, digest = %id, ?length, written, "INSTR writer effect pin"); // INSTR
            if !written {
                continue;
            }
            let part = crate::workers::inventory_part(&inventory_id);
            let service = Arc::clone(&self.service);
            let parts = self.parts.clone();
            let published = parts.clone();
            // The part row and the end of the effect that asked for it are one transaction: a
            // crash leaves either the effect to run again (the pin write and the part write are
            // both idempotent) or the part as the pin says, never a consumed effect whose part
            // was not written.
            self.service
                .ownership
                .publish(move |publication| {
                    Box::pin(async move {
                        publication
                            .transaction(&published, move |ownership| {
                                Box::pin(async move {
                                    match length {
                                        Some(length) => {
                                            parts
                                                .publish(
                                                    ownership.parts(),
                                                    ObjKey::from(id),
                                                    serde_json::json!({"lengthOctets": length}),
                                                    part,
                                                )
                                                .await?;
                                        }
                                        None => {
                                            parts
                                                .withdraw(
                                                    ownership.parts(),
                                                    ObjKey::from(id),
                                                    part,
                                                )
                                                .await?;
                                        }
                                    }
                                    let tx = ownership.sql();
                                    sqlite::queries::mark_retention_effect(tx, digest.clone())
                                        .await?;
                                    sqlite::queries::delete_writer_effect(
                                        tx,
                                        inventory,
                                        digest.clone(),
                                    )
                                    .await?;
                                    Self::reconcile(&service, ownership, BTreeSet::from([digest]))
                                        .await
                                })
                            })
                            .await
                    })
                })
                .await?;
            tracing::info!(inventory = %inventory_id, digest = %id, listed = length.is_some(), "INSTR writer effect part written"); // INSTR
            changed.insert(inventory_id);
        }
        Ok(changed)
    }

    /// Releases the upload holds that outlived their grace period without a document claiming
    /// them (ADR 042 §6). It rides on the retention pass rather than a timer of its own: the pass
    /// runs at boot and whenever retention changes, which is when a hold's expiry matters.
    async fn expire_uploads(&self) -> Res<()> {
        let grace = i64::try_from(self.service.upload_hold_grace.as_secs()).map_err(|error| {
            eyre::eyre!("the upload hold grace does not fit unix seconds: {error}")
        })?;
        let before = crate::ownership::unix_now() - grace;
        self.service.ownership.expire_uploads(before).await?;
        Ok(())
    }

    pub async fn flush(&mut self) -> Res<BTreeSet<DocId>> {
        self.expire_uploads().await?;
        let changed = self.flush_writers().await?;
        let effects = sqlite::queries::retention_effect_digests(&self.sql).await?;
        for digest in effects {
            let id: BlobId = digest.parse()?;
            let service = Arc::clone(&self.service);
            let pending = digest.clone();
            self.service
                .ownership
                .transaction(move |ownership| {
                    Box::pin(async move {
                        Self::reconcile(&service, ownership, BTreeSet::from([pending])).await
                    })
                })
                .await?;
            if self.service.ownership.contains(&id).await?
                && self.service.stat(&id).await?.is_some()
            {
                self.service.announce(id).await?;
            }
            let service = Arc::clone(&self.service);
            self.service
                .ownership
                .transaction(move |ownership| {
                    Box::pin(async move {
                        sqlite::queries::delete_retention_effect(ownership.sql(), digest.clone())
                            .await?;
                        Self::reconcile(&service, ownership, BTreeSet::from([digest])).await
                    })
                })
                .await?;
        }
        Ok(changed)
    }
}

#[cfg(test)]
mod tests;
