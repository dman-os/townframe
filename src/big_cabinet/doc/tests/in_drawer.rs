//! Documents in a real drawer: who creates them there, and what a poll of the drawer is told as they
//! come and go.

use big_cabinet_core::DatumTag;
use big_cabinet_core::doc::DatumEvent;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::service::AssignableRole;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::*;
use crate::doc::commands::Commands;
use crate::keyline_drawers::access::KeylineAccess;
use crate::keyline_drawers::access::editor_fixture;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::members::OpenDrawer;
use crate::keyline_drawers::test_hive;
use crate::test_poll::Poller;

fn command(text: &str) -> CommandId {
    CommandId::try_from(text.to_owned()).unwrap()
}

/// A node whose realm is an editor of one real drawer, on the hive and the database that the drawer
/// lives in. The drawer's owner is another individual, who can make the realm a curator.
struct Editor {
    node: Node,
    drawers: Arc<KeylineDrawers>,
    owner: OpenDrawer,
    drawer: DrawerId,
    /// The realm's member in the drawer.
    group: Identifier,
}

impl Editor {
    async fn boot() -> Self {
        let (hive, acting, drawers, owner) = editor_fixture().await;
        let mut node = Node::boot().await;
        node.sql = drawers.datum_set().sql().clone();
        node.crash_docs().await;
        node.datum_stop.take().unwrap().stop().await;
        node.hive.take().unwrap().shutdown().await;
        node.datum_set = Arc::clone(drawers.datum_set());
        node.datum_stop = Some(run_datum_worker(&node.datum_set, &hive));
        node.hive = Some(TestHive {
            hive,
            who: acting.identity(),
            acting,
            db: node.sql.clone(),
        });
        let drawer = owner.drawer();
        let realm = drawers.realm(drawer).await.unwrap();
        let mut editor = Self {
            node,
            drawers,
            owner,
            drawer,
            group: Identifier::from_bytes(realm.group.0).unwrap(),
        };
        editor.start().await;
        editor
    }

    async fn start(&mut self) {
        let hive = self.node.hive();
        let access = KeylineAccess::new(
            Arc::clone(&hive.hive),
            hive.acting.clone(),
            Arc::clone(&self.drawers),
        );
        self.node.start_with(Arc::new(access), None).await.unwrap();
    }

    /// A scope over the drawer that writes the kinds in `write`.
    fn scope(&self, write: DatumKinds) -> DocScope {
        DocScope {
            drawers: BTreeMap::from([(
                self.drawer.doc(),
                DrawerReach {
                    access: DrawerAccess::Write,
                    read: DatumKinds::All,
                    write,
                },
            )]),
            ..DocScope::default()
        }
    }

    fn request(&self, name: &str) -> CreateDoc {
        CreateDoc {
            command: command(name),
            drawer: self.drawer,
            datums: BTreeMap::from([(key("main"), note("hello"))]),
        }
    }

    async fn create(
        &self,
        capability: CapId,
        request: CreateDoc,
    ) -> Result<WriteReceipt, DocsError> {
        op(self
            .node
            .client()
            .call_with(
                RequestContext::root(),
                Authorization::identity(capability).metadata(),
                request,
            )
            .await)
    }

    async fn listed(&self) -> BTreeSet<DocId> {
        self.drawers.datum_set().listed(self.drawer).await.unwrap()
    }

    fn docs(&self) -> usize {
        self.node.hive().hive.doc_ids().len()
    }

    async fn stop(self) {
        self.node.hive().acting.unbind();
        drop((self.owner, self.drawers));
        self.node.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_editor_who_is_not_a_curator_creates_nothing() {
    let mut editor = Editor::boot().await;
    let alice = editor.node.writer("alice").await;
    let before = editor.docs();
    let creates = DocScope {
        create: BTreeSet::from([editor.drawer]),
        ..DocScope::default()
    };
    assert_eq!(
        editor
            .node
            .capability(&alice, creates.clone())
            .await
            .unwrap_err(),
        DocsError::Denied
    );
    let reach = editor
        .node
        .capability(&alice, editor.scope(DatumKinds::All))
        .await
        .unwrap();
    let refused = async |editor: &Editor, capability, name: &str| {
        let request = editor.request(name);
        let command = request.command.clone();
        assert_eq!(
            editor.create(capability, request).await,
            Err(DocsError::Denied)
        );
        let ledger = Commands::open(editor.node.sql.clone()).await.unwrap();
        assert!(ledger.get(&command).await.unwrap().is_none());
    };
    refused(&editor, reach, "never").await;
    assert_eq!(editor.docs(), before);

    // A handle from when the realm was a curator is worth nothing after it, and what it listed then
    // stays listed.
    editor
        .owner
        .admit(editor.group, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    let creating = editor.node.capability(&alice, creates).await.unwrap();
    let created = editor
        .create(creating, editor.request("curating"))
        .await
        .unwrap();
    editor
        .owner
        .set_role(editor.group, AssignableRole::MemberEdit, None)
        .await
        .unwrap();
    refused(&editor, creating, "revoked").await;
    refused(&editor, reach, "revoked").await;
    assert_eq!(editor.docs(), before + 1);
    assert_eq!(editor.listed().await, BTreeSet::from([created.doc_id]));
    editor.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_created_document_is_owned_and_listed_when_its_receipt_returns() {
    let mut editor = Editor::boot().await;
    editor
        .owner
        .admit(editor.group, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    let alice = editor.node.writer("alice").await;
    let before = editor.docs();
    let capability = editor
        .node
        .capability(&alice, editor.scope(DatumKinds::All))
        .await
        .unwrap();
    let created = editor
        .create(capability, editor.request("create"))
        .await
        .unwrap();
    assert_eq!(
        editor.listed().await,
        BTreeSet::from([created.doc_id.clone()])
    );
    let read = editor
        .node
        .read(&alice, &created.doc_id, At::Current, false)
        .await
        .unwrap();
    assert_eq!(
        accepted(&read.datums[&key("main")]),
        (&note("hello"), created.heads.as_slice())
    );
    // The drawer owns the document, and nobody was granted it beside the drawer.
    let hive = &editor.node.hive().hive;
    let doc = Identifier::from(crate::hive::document_id(&created.doc_id).unwrap());
    let edges = hive.delegations_about(&[doc]).await.remove(&doc).unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(
        (edges[0].issuer, edges[0].audience, edges[0].conveys),
        (
            doc,
            editor
                .drawers
                .node_of(editor.drawer)
                .await
                .unwrap()
                .unwrap(),
            Some(Power::Edit)
        )
    );

    let branched = op(editor
        .node
        .client()
        .call_with(
            RequestContext::root(),
            Authorization::identity(capability).metadata(),
            BranchDoc {
                command: command("branch"),
                doc_id: created.doc_id.clone(),
                at: At::Current,
                path: "/test".into(),
                stealth: true,
                drawer: editor.drawer,
            },
        )
        .await)
    .unwrap();
    let listed = BTreeSet::from([created.doc_id.clone(), branched.doc_id]);
    assert_eq!(editor.listed().await, listed);

    editor.node.crash_docs().await;
    editor.start().await;
    let capability = editor
        .node
        .capability(&alice, editor.scope(DatumKinds::All))
        .await
        .unwrap();
    assert_eq!(
        editor
            .create(capability, editor.request("create"))
            .await
            .unwrap(),
        created
    );
    assert_eq!(editor.docs(), before + 2);
    assert_eq!(editor.listed().await, listed);
    editor.stop().await;
}

/// A grant to create in a drawer admits every kind, so a reach that writes only some of them can
/// neither mint one nor create a document that holds another.
#[tokio::test(flavor = "multi_thread")]
async fn a_reach_over_some_kinds_does_not_create_others() {
    let editor = Editor::boot().await;
    editor
        .owner
        .admit(editor.group, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    let alice = editor.node.writer("alice").await;
    let before = editor.docs();
    let mint = async |authorization: Authorization, scope, rights| {
        op(editor
            .node
            .client()
            .call_with(
                RequestContext::root(),
                authorization.metadata(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights,
                    subject: None,
                },
            )
            .await)
        .map(|minted| minted.capability_id)
    };
    let only_text = DatumKinds::Only(BTreeSet::from([DatumTag::new(TEXT_NOTE).unwrap()]));
    let narrow = mint(
        Authorization::identity(alice.capability),
        editor.scope(only_text),
        Rights::USE | Rights::NARROW,
    )
    .await
    .unwrap();
    let creates = DocScope {
        create: BTreeSet::from([editor.drawer]),
        ..DocScope::default()
    };
    let through = Authorization {
        authority: narrow,
        signer: alice.capability,
    };
    assert_eq!(
        mint(through, creates, Rights::USE).await,
        Err(DocsError::Denied)
    );
    assert_eq!(
        editor.create(narrow, editor.request("create")).await,
        Err(DocsError::Denied)
    );
    assert_eq!(editor.docs(), before);
    editor.stop().await;
}

/// The command's row is what decides: whoever commits second writes nothing and answers with the
/// receipt of the first.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_creates_of_one_command_found_one_document() {
    let editor = Editor::boot().await;
    editor
        .owner
        .admit(editor.group, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    let alice = editor.node.writer("alice").await;
    let before = editor.docs();
    let capability = editor
        .node
        .capability(&alice, editor.scope(DatumKinds::All))
        .await
        .unwrap();
    let receipts = futures::future::join_all(
        (0..4).map(|_| editor.create(capability, editor.request("create"))),
    )
    .await
    .into_iter()
    .map(Result::unwrap)
    .collect::<Vec<_>>();
    assert!(
        receipts.iter().all(|receipt| *receipt == receipts[0]),
        "{receipts:?}"
    );
    assert_eq!(editor.docs(), before + 1);
    assert_eq!(
        editor.listed().await,
        BTreeSet::from([receipts[0].doc_id.clone()])
    );
    editor.stop().await;
}

/// Every event up to the present, in the order they come.
async fn drain(poll: &mut Poller) -> Vec<DatumEvent> {
    let mut events = Vec::new();
    loop {
        let page = poll.page(0).await.unwrap();
        events.extend(page.events);
        if page.caught_up {
            return events;
        }
    }
}

/// The rows of a document that moved in, which have to be all that `events` says and be of one
/// revision after `since`.
fn moved_in(events: &[DatumEvent], doc: &DocId, since: u64) -> BTreeSet<DatumKey> {
    let mut revisions = BTreeSet::new();
    let rows: Vec<DatumKey> = events
        .iter()
        .map(|event| match event {
            DatumEvent::Datum {
                revision,
                doc_id,
                datum_key,
                datum: ObservedDatum::Present { .. },
            } if doc_id == doc => {
                revisions.insert(*revision);
                datum_key.clone()
            }
            other => panic!("not a row of the document that moved in: {other:?}"),
        })
        .collect();
    assert_eq!(revisions.len(), 1, "{events:?}");
    assert!(revisions.first().unwrap() > &since, "{events:?}");
    let distinct: BTreeSet<DatumKey> = rows.iter().cloned().collect();
    assert_eq!(distinct.len(), rows.len(), "{events:?}");
    distinct
}

/// A document's rows are older than its entry in the drawer. Whoever polls the drawer still gets all
/// of them when it moves in, and a `Leave` when it moves out, whether this node's service wrote the
/// roster or the write came from elsewhere.
#[tokio::test(flavor = "multi_thread")]
async fn a_poll_of_a_drawer_follows_its_roster() {
    let mut editor = Editor::boot().await;
    editor
        .owner
        .admit(editor.group, KnownInviteGrantRole::Curator)
        .await
        .unwrap();
    let alice = editor.node.writer("alice").await;
    let elsewhere = editor.drawers.create(Vec::new(), false).await.unwrap();
    let creating = editor
        .node
        .capability(
            &alice,
            DocScope {
                create: BTreeSet::from([elsewhere]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let keys = BTreeSet::from([key("main"), key("extra")]);
    let created = editor
        .create(
            creating,
            CreateDoc {
                command: command("moving"),
                drawer: elsewhere,
                datums: keys.iter().map(|key| (key.clone(), note("old"))).collect(),
            },
        )
        .await
        .unwrap();
    let doc = &created.doc_id;
    let index = Arc::clone(editor.drawers.datum_set());
    let hive = Arc::clone(&editor.node.hive().hive);
    index
        .settled_through(&hive, doc, &created.heads)
        .await
        .unwrap();

    let request = async |editor: &Editor, after, limit| PollDatums {
        capability: editor
            .node
            .capability(&alice, editor.scope(DatumKinds::All))
            .await
            .unwrap(),
        predicate: Predicate::InDrawer {
            drawer_id: editor.drawer.doc(),
            transitive: false,
            at_least: DrawerAccess::Read,
        },
        datums: DatumSelection::All,
        after,
        limit,
        hold_ms: 0,
    };
    let mut poll = Poller::new(editor.node.client(), request(&editor, 0, 0).await);
    assert_eq!(drain(&mut poll).await, []);

    let since = poll.cursor();
    test_hive::add_entry(
        &editor.drawers,
        editor.drawer,
        Item::doc(doc.clone()),
        Share::grant(Level::Edit, elsewhere),
    )
    .await
    .unwrap();
    assert_eq!(moved_in(&drain(&mut poll).await, doc, since), keys);

    // Alice wrote the document through the other drawer, where another device issued her
    // certificate.
    let writing = editor
        .node
        .capability(
            &alice,
            DocScope {
                write: BTreeMap::from([(doc.clone(), DatumKinds::All)]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let written = op(editor
        .node
        .client()
        .call_with(
            RequestContext::root(),
            Authorization::identity(writing).metadata(),
            WriteDatums {
                drawer: editor.drawer,
                command: None,
                doc_id: doc.clone(),
                mode: WriteMode::AtCurrent,
                set: datum_map(&[(&key("main"), note("new"))]),
                remove: BTreeSet::new(),
            },
        )
        .await)
    .unwrap();
    index
        .settled_through(&hive, doc, &written.heads)
        .await
        .unwrap();
    let edited = drain(&mut poll).await;
    assert!(
        matches!(
            edited.as_slice(),
            [DatumEvent::Datum { doc_id, datum_key, .. }] if doc_id == doc && *datum_key == key("main")
        ),
        "{edited:?}"
    );

    let removed = DrawerDocEntry::removed("elsewhere", jiff::Timestamp::now());
    test_hive::write_doc_entry(&editor.drawers, editor.drawer, doc, &removed).await;
    let left = drain(&mut poll).await;
    assert!(
        matches!(left.as_slice(), [DatumEvent::Leave { doc_id, .. }] if doc_id == doc),
        "{left:?}"
    );

    // One revision of the roster at a time: the page that holds the entry's row has to see the
    // listing that it changed.
    let since = poll.cursor();
    drop(poll);
    let mut poll = Poller::new(editor.node.client(), request(&editor, since, 1).await);
    test_hive::write_doc_entry(
        &editor.drawers,
        editor.drawer,
        doc,
        &DrawerDocEntry::listed(),
    )
    .await;
    assert_eq!(moved_in(&drain(&mut poll).await, doc, since), keys);

    let since = poll.cursor();
    drop(poll);
    editor.node.crash_docs().await;
    editor.start().await;
    let mut resumed = Poller::new(editor.node.client(), request(&editor, since, 0).await);
    assert_eq!(drain(&mut resumed).await, []);
    let mut fresh = Poller::new(editor.node.client(), request(&editor, 0, 1).await);
    let replayed: BTreeSet<DatumKey> = drain(&mut fresh)
        .await
        .into_iter()
        .filter_map(|event| match event {
            DatumEvent::Datum { datum_key, .. } => Some(datum_key),
            DatumEvent::Leave { .. } => None,
        })
        .collect();
    assert_eq!(replayed, keys);
    drop((resumed, fresh));
    drop((index, hive));
    editor.stop().await;
}
