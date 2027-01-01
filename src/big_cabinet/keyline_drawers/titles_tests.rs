use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumTag;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::OpenActor;
use big_cabinet_core::authority::OpenedActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::doc::WriteReceipt;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::service::AssignableRole;
use big_cabinet_core::invite::KnownInviteGrantRole;
use keyhive_crypto::identifier::Identifier;
use service_utils_rs::ClientError;
use service_utils_rs::HttpMetadata;
use service_utils_rs::RequestContext;
use service_utils_rs::StopToken;

use super::*;
use crate::doc::DocsConfig;
use crate::doc::DocsRepo;
use crate::hive::Acting;
use crate::keyline_drawers::access::KeylineAccess;
use crate::keyline_drawers::access::editor_fixture;
use crate::keyline_drawers::invites::doc_ops::stage_datum;
use crate::keyline_drawers::test_hive::SQLITE;
use crate::keyline_drawers::test_hive::node;

/// The docs service over a node's drawers, called by an application whose grant names the one
/// document it reads or writes, and only the texts of it.
pub(in crate::keyline_drawers) struct Docs {
    repo: DocsRepo,
    stop: StopToken,
    acting: Acting,
    app: OpenedActor,
    authority_stop: StopToken,
}

const NODE_SEED: [u8; 32] = [7; 32];

fn key(slot: &str) -> DatumKey {
    DatumKey::from_text(TextDatum::ID, slot).unwrap()
}

fn op<T>(result: Result<T, ClientError<DocsError>>) -> Result<T, DocsError> {
    result.map_err(|error| match error {
        ClientError::Method(error) => error,
        ClientError::Transport { message, .. } => panic!("transport: {message}"),
    })
}

impl Docs {
    pub(in crate::keyline_drawers) async fn boot(drawers: &Arc<KeylineDrawers>) -> Self {
        let keyring =
            keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
        let secrets = secret_utils_rs::SecretStore::boot_with_store(keyring)
            .await
            .unwrap();
        let (authority, authority_stop) = crate::authority::boot(
            &secrets,
            "test-node",
            NODE_SEED,
            SQLITE.ephemeral(&[]).unwrap(),
        )
        .await
        .unwrap();
        let open = async |path: &str, rights| {
            authority
                .client
                .call(
                    RequestContext::root(),
                    OpenActor {
                        parent: authority.root,
                        path: path.into(),
                        rights,
                    },
                )
                .await
                .unwrap()
        };
        let issuer = open("documents", Rights::all()).await.capability;
        let app = open("app", Rights::USE | Rights::NARROW).await;
        let hive = Arc::clone(drawers.hive());
        // As in production, the node's identity is the authority's key and none of the hive's
        // realms: a write made as the identity keeps the certificate the authority issued.
        let identity = ed25519_dalek::SigningKey::from_bytes(&NODE_SEED).verifying_key();
        let acting = Acting::node(identity.try_into().unwrap());
        acting.bind(Arc::<KeylineDrawers>::clone(drawers));
        let index = Arc::clone(drawers.datum_set());
        let (repo, stop) = crate::doc::boot(DocsConfig {
            access: Arc::new(KeylineAccess::new(
                Arc::clone(&hive),
                acting.clone(),
                Arc::clone(drawers),
            )),
            hive,
            acting: acting.clone(),
            schema_repo: Arc::new(crate::schema::SchemaRepo::open([]).unwrap()),
            namespace: authority
                .service
                .open_namespace(Uuid7::new())
                .await
                .unwrap(),
            authority: authority.client.clone(),
            issuer,
            sql: index.sql().clone(),
            datum_set: Some(index),
            datum_ref: None,
        })
        .await
        .unwrap();
        Self {
            repo,
            stop,
            acting,
            app,
            authority_stop,
        }
    }

    /// The credential of a grant the application is given over `scope`.
    async fn granted(&self, scope: DocScope) -> Result<HttpMetadata, DocsError> {
        let minted = op(self
            .repo
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(self.app.capability).metadata(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await)?;
        Ok(Authorization::identity(minted.capability_id).metadata())
    }

    fn texts(doc: &DocId) -> BTreeMap<DocId, DatumKinds> {
        let text = DatumTag::new(TextDatum::ID).unwrap();
        [(doc.clone(), DatumKinds::Only(BTreeSet::from([text])))].into()
    }

    pub(in crate::keyline_drawers) async fn write_with(
        &self,
        scope: DocScope,
        drawer: DrawerId,
        doc: &DocId,
        mode: WriteMode,
        texts: &[(&str, Option<&str>)],
    ) -> Result<WriteReceipt, DocsError> {
        let grant = self.granted(scope).await?;
        let mut request = WriteDatums {
            command: None,
            drawer,
            doc_id: doc.clone(),
            mode,
            set: BTreeMap::new(),
            remove: BTreeSet::new(),
        };
        for (slot, value) in texts {
            match value {
                Some(value) => {
                    let text = serde_json::to_value(TextDatum::plain(*value)).unwrap();
                    request.set.insert(key(slot), text);
                }
                None => {
                    request.remove.insert(key(slot));
                }
            }
        }
        op(self
            .repo
            .client
            .call_with(RequestContext::root(), grant, request)
            .await)
    }

    /// Set each slot of `doc` to its text, or remove it, as this node's seat in `drawer`.
    pub(in crate::keyline_drawers) async fn write(
        &self,
        drawer: DrawerId,
        doc: &DocId,
        texts: &[(&str, Option<&str>)],
    ) -> Result<WriteReceipt, DocsError> {
        let scope = DocScope {
            write: Self::texts(doc),
            ..Default::default()
        };
        self.write_with(scope, drawer, doc, WriteMode::AtCurrent, texts)
            .await
    }

    /// The title and description of `doc`, and the version of its title.
    pub(in crate::keyline_drawers) async fn read(
        &self,
        doc: &DocId,
    ) -> Result<(DrawerText, DatumVersion), DocsError> {
        let grant = self
            .granted(DocScope {
                read: Self::texts(doc),
                ..Default::default()
            })
            .await?;
        let mut read = op(self
            .repo
            .client
            .call_with(
                RequestContext::root(),
                grant,
                ReadDatums {
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: Some([key(TITLE), key(DESCRIPTION)].into()),
                    optimistic: false,
                },
            )
            .await)?;
        let mut text = |slot| match read.datums.remove(&key(slot)).unwrap() {
            DatumRead::Accepted { value, version, .. } => {
                let text: TextDatum = serde_json::from_value(value).unwrap();
                (Some(text.value), version)
            }
            DatumRead::Absent { version } => (None, version),
            other => panic!("{slot}: {other:?}"),
        };
        let (title, version) = text(TITLE);
        let (description, _) = text(DESCRIPTION);
        Ok((DrawerText { title, description }, version))
    }

    pub(in crate::keyline_drawers) async fn stop(self) {
        self.acting.unbind();
        drop(self.repo);
        self.stop.stop().await;
        self.authority_stop.stop().await;
    }
}

fn text(title: Option<&str>, description: Option<&str>) -> DrawerText {
    DrawerText {
        title: title.map(Into::into),
        description: description.map(Into::into),
    }
}

/// The owner of this drawer is in the same hive, so a refusal here is about the seat that writes and
/// not about what the node can do.
#[tokio::test(flavor = "multi_thread")]
async fn a_curator_titles_the_cipher_meta_doc_and_only_an_owner_the_descriptor() {
    let (hive, acting, drawers, mut owner) = editor_fixture().await;
    acting.unbind();
    let docs = Docs::boot(&drawers).await;
    let drawer = owner.drawer();
    let descriptor = drawer.doc();
    let cipher_meta = owner.cipher_meta_doc().unwrap().clone();
    let group = Identifier::from_bytes(drawers.realm(drawer).await.unwrap().group.0).unwrap();
    let untitled = docs.read(&descriptor).await.unwrap();
    let write = async || {
        let title = [(TITLE, Some("Kitchen"))];
        let cipher = docs.write(drawer, &cipher_meta, &title).await;
        let clear = docs.write(drawer, &descriptor, &title).await;
        [cipher.map(drop), clear.map(drop)]
    };
    let refused = Err(DocsError::Denied);

    // It edits the drawer's content all along, which is not enough.
    assert_eq!(write().await, [refused.clone(), refused.clone()]);
    owner
        .admit(group, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    assert_eq!(write().await, [Ok(()), refused.clone()]);
    owner
        .set_role(group, AssignableRole::MemberEdit, None)
        .await
        .unwrap();
    assert_eq!(write().await, [refused.clone(), refused]);
    let kitchen = text(Some("Kitchen"), None);
    assert_eq!(docs.read(&cipher_meta).await.unwrap().0, kitchen);
    assert_eq!(drawers.drawer_text(drawer).await.unwrap(), kitchen);
    assert_eq!(docs.read(&descriptor).await.unwrap(), untitled);

    docs.stop().await;
    drop((owner, drawers));
    hive.shutdown().await;
}

/// The title on the cipherMeta doc never reaches the descriptor, which relays read, and is
/// preferred over the descriptor's while it can be read.
#[tokio::test(flavor = "multi_thread")]
async fn each_audiences_title_is_written_alone_and_the_cipher_one_is_preferred() {
    let test = node(1).await;
    let drawers = test.drawers().await;
    let docs = Docs::boot(&drawers).await;
    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    let clear = &drawer.doc();
    let cipher = &drawers
        .open_drawer(drawer)
        .await
        .unwrap()
        .cipher_meta_doc()
        .unwrap()
        .clone();
    let shown = async || drawers.drawer_text(drawer).await.unwrap();
    assert_eq!(shown().await, DrawerText::default());

    let secret = text(Some("Kitchen"), Some("Secret plans"));
    let untouched = docs.read(clear).await.unwrap();
    docs.write(
        drawer,
        cipher,
        &[
            (TITLE, Some("Kitchen")),
            (DESCRIPTION, Some("Secret plans")),
        ],
    )
    .await
    .unwrap();
    assert_eq!(docs.read(clear).await.unwrap(), untouched);
    assert_eq!(untouched.0, DrawerText::default());
    assert_eq!(shown().await, secret);

    let untouched = docs.read(cipher).await.unwrap();
    docs.write(drawer, clear, &[(TITLE, Some("Clear name"))])
        .await
        .unwrap();
    assert_eq!(docs.read(cipher).await.unwrap(), untouched);
    assert_eq!(shown().await, secret);

    // An edit based on a title that somebody has replaced since is refused.
    let (_, seen) = docs.read(clear).await.unwrap();
    let rename = async |to: &str| {
        let scope = DocScope {
            write: Docs::texts(clear),
            ..Default::default()
        };
        let unchanged = WriteMode::IfDatumsUnchanged {
            datums: [(key(TITLE), seen.clone())].into(),
        };
        docs.write_with(scope, drawer, clear, unchanged, &[(TITLE, Some(to))])
            .await
    };
    rename("First").await.unwrap();
    let refused = rename("Second").await;
    assert!(
        matches!(refused, Err(DocsError::Conflict { .. })),
        "{refused:?}"
    );

    // Without the cipher title the descriptor's is shown, and a field that isn't named stays.
    docs.write(drawer, cipher, &[(TITLE, None)]).await.unwrap();
    let mixed = text(Some("First"), Some("Secret plans"));
    assert_eq!(shown().await, mixed);

    docs.stop().await;
    drop(drawers);
    let drawers = test.drawers().await;
    assert_eq!(drawers.drawer_text(drawer).await.unwrap(), mixed);
    drop(drawers);
    test.hive.shutdown().await;
}

#[test]
fn a_change_keeps_a_texts_media_type_and_replaces_a_malformed_one() {
    let markdown = TextDatum {
        mime: "text/markdown".into(),
        value: "*Quotes*".into(),
        extra: [("language".to_owned(), "en".into())].into_iter().collect(),
    };
    let mut doc = stage_datum(DESCRIPTION, &markdown).unwrap();
    let mut tx = doc.transaction();
    let (_, datums) = tx.get(automerge::ROOT, "datums").unwrap().unwrap();
    tx.put(&datums, key(TITLE).to_string(), 7).unwrap();
    assert_eq!(DrawerText::read(&tx), text(None, Some("*Quotes*")));

    let change = text(Some("Kitchen"), Some("*Plans*"));
    change.clone().write(&mut tx).unwrap();
    tx.commit();
    assert_eq!(DrawerText::read(&doc), change);
    assert_eq!(
        read_datum::<TextDatum>(&doc, DESCRIPTION).unwrap().unwrap(),
        TextDatum {
            value: "*Plans*".into(),
            ..markdown
        }
    );
}
