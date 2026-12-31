use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::service::AssignableRole;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_hive::NewDoc;
use keyhive_core::principal::individual::id::IndividualId;

use super::*;
use crate::keyline_drawers::test_hive;
use crate::keyline_drawers::test_hive::doc_entry;

fn root(drawer: DrawerId) -> DocId {
    drawer.doc()
}

/// Whether the node may create in `drawer`. The three places that decide it have to agree.
async fn may_create(access: &KeylineAccess, drawer: DrawerId) -> bool {
    let context = RequestContext::root();
    let allowed = access
        .check(&context, Holder::Operator, AccessRequest::Create(drawer))
        .await
        .unwrap();
    let scope = DocScope {
        create: [drawer].into(),
        ..Default::default()
    };
    let proved = access.prove(&context, Holder::Operator, &scope).await;
    let reserved = crate::hive::doc_id(access.hive.reserve_doc().id());
    let creation = access.creation(&context, None, drawer, &reserved).await;
    if allowed {
        proved.unwrap();
        assert!(creation.unwrap().is_some());
    } else {
        assert!(matches!(proved, Err(AccessError::Refused(_))));
        assert!(matches!(creation, Err(AccessError::Refused(_))));
    }
    allowed
}

/// A drawer somebody else owns, in which this node's realm can edit but holds no curator seat, with
/// a worker that projects what the owner lists.
struct Editor {
    hive: Arc<Hive>,
    drawers: Arc<KeylineDrawers>,
    access: KeylineAccess,
    owner: OpenDrawer,
    drawer: DrawerId,
    device: IndividualId,
    roster: DocId,
    worker: service_utils_rs::StopToken,
}

impl Editor {
    async fn boot() -> Self {
        let (hive, acting, drawers, owner) = editor_fixture().await;
        let (worker, _) = test_hive::start_datum_worker(drawers.datum_set(), &hive).await;
        let drawer = owner.drawer();
        Self {
            access: KeylineAccess::new(Arc::clone(&hive), acting, Arc::clone(&drawers)),
            device: drawers.realm(drawer).await.unwrap().device,
            roster: test_hive::roster_source(&drawers, drawer).await,
            hive,
            drawers,
            owner,
            drawer,
            worker,
        }
    }

    /// A document of the owner's, over which this node's device holds `power`.
    async fn doc(&self, power: Option<Power>) -> DocId {
        let by = self.owner.acting().device;
        let doc = self.hive.create_doc(by, NewDoc::default()).await.unwrap();
        if let Some(power) = power {
            self.hive
                .grant_doc_access(by, doc, self.device.into(), power)
                .await
                .unwrap();
        }
        crate::hive::doc_id(doc)
    }

    /// The owner states `entry` in the drawer's roster.
    async fn state(&self, entry: (big_cabinet_core::DatumKey, serde_json::Value)) {
        test_hive::write_and_project(
            &self.hive,
            self.drawers.datum_set(),
            &self.roster,
            self.owner.acting().device,
            vec![entry],
        )
        .await;
    }

    async fn list(&self, doc: &DocId) {
        self.state(doc_entry(doc)).await;
    }

    async fn remove(&self, doc: &DocId) {
        let (key, mut value) = doc_entry(doc);
        value["removals"]["by-owner"] = "2026-12-31T12:00:00Z".into();
        self.state((key, value)).await;
    }

    /// The documents a handle that asks for `asked` of the drawer reaches, without its root.
    async fn reached(&self, asked: DrawerAccess) -> BTreeMap<DocId, DrawerAccess> {
        let mut docs = self
            .access
            .scoped_docs(
                &RequestContext::root(),
                &[(root(self.drawer), asked)].into(),
                false,
                None,
                DrawerAccess::Read,
            )
            .await
            .unwrap();
        docs.remove(&root(self.drawer));
        docs
    }

    async fn readable(&self) -> BTreeSet<DocId> {
        self.access
            .readable_in_drawer(
                &RequestContext::root(),
                Holder::Operator,
                &root(self.drawer),
            )
            .await
            .unwrap()
            .expect("an editor reads the drawer")
    }

    async fn writes(&self, doc: &DocId) -> bool {
        self.access.writes_in(doc, self.drawer).await.unwrap()
    }

    async fn stop(self) {
        self.worker.stop().await;
        drop((self.access, self.drawers, self.owner));
        self.hive.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn drawer_steward_scoped_docs_enumerate_drawers_and_read_only_real_roots() {
    let test = test_hive::node(1).await;
    let drawers = test.drawers().await;
    let hive = test.hive;
    let (worker, _tasks) = test_hive::start_datum_worker(drawers.datum_set(), &hive).await;
    let first = drawers.create(DocKind::everything(), false).await.unwrap();
    let second = drawers.create(DocKind::everything(), false).await.unwrap();
    let device = drawers.realm(first).await.unwrap().device;
    let access = KeylineAccess::new(
        Arc::clone(&hive),
        Acting::node(device),
        Arc::clone(&drawers),
    );
    let member = crate::hive::doc_id(hive.create_doc(device, NewDoc::default()).await.unwrap());
    test_hive::share_doc(&drawers, first, &member)
        .await
        .unwrap();
    let stranger = DocId::new([250; 32]);
    let candidates = BTreeSet::from([member.clone(), root(first), root(second), stranger]);
    let reached = async |needed| {
        access
            .scoped_docs(
                &RequestContext::root(),
                &BTreeMap::new(),
                true,
                Some(&candidates),
                needed,
            )
            .await
            .unwrap()
    };

    assert_eq!(
        reached(DrawerAccess::Read).await,
        BTreeMap::from([
            (member.clone(), DrawerAccess::Write),
            (root(first), DrawerAccess::Read),
            (root(second), DrawerAccess::Read),
        ])
    );
    assert_eq!(
        reached(DrawerAccess::Write).await,
        BTreeMap::from([(member, DrawerAccess::Write)]),
        "drawer roots remain read-only"
    );

    worker.stop().await;
    drop((access, drawers));
    hive.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drawer_reaches_what_it_lists_and_the_node_can_read() {
    let editor = Editor::boot().await;
    let unreadable = editor.doc(None).await;
    let unlisted = editor.doc(Some(Power::Edit)).await;
    let both = editor.doc(Some(Power::Edit)).await;
    editor.list(&unreadable).await;
    editor.list(&both).await;
    assert_eq!(
        editor
            .drawers
            .datum_set()
            .listed(editor.drawer)
            .await
            .unwrap(),
        [unreadable.clone(), both.clone()].into(),
        "the listing itself doesn't depend on who can read"
    );
    assert_eq!(
        editor.reached(DrawerAccess::Admin).await,
        [(both.clone(), DrawerAccess::Write)].into()
    );
    assert_eq!(editor.readable().await, [both.clone()].into());

    // A removal takes the document out of reach and leaves the node's power over it alone.
    editor.remove(&both).await;
    assert_eq!(editor.reached(DrawerAccess::Admin).await, [].into());
    assert_eq!(editor.readable().await, [].into());
    assert!(
        editor
            .access
            .check(
                &RequestContext::root(),
                Holder::Operator,
                AccessRequest::Read(&both)
            )
            .await
            .unwrap()
    );

    // Whether a write is allowed is a question of that power, and never of the listing.
    for (doc, writes) in [(&both, true), (&unlisted, true), (&unreadable, false)] {
        assert_eq!(editor.writes(doc).await, writes);
    }
    editor.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_document_is_reached_at_the_least_of_what_is_asked_held_and_granted() {
    use DrawerAccess::Read;
    use DrawerAccess::Write;

    let mut editor = Editor::boot().await;
    let read = editor.doc(Some(Power::Read)).await;
    let edit = editor.doc(Some(Power::Edit)).await;
    editor.list(&read).await;
    editor.list(&edit).await;
    let levels = async |editor: &Editor, asked| {
        let reached = editor.reached(asked).await;
        [&read, &edit].map(|doc| reached.get(doc).copied())
    };
    assert_eq!(
        levels(&editor, DrawerAccess::Admin).await,
        [Some(Read), Some(Write)]
    );
    assert_eq!(levels(&editor, Write).await, [Some(Read), Some(Write)]);
    assert_eq!(levels(&editor, Read).await, [Some(Read), Some(Read)]);
    assert_eq!(levels(&editor, DrawerAccess::Relay).await, [None, None]);
    assert!(!editor.writes(&read).await, "listed, and only readable");

    // As a reader of the drawer, the node keeps its own grant of Edit over the document.
    let group = editor.drawers.realm(editor.drawer).await.unwrap().group;
    editor
        .owner
        .set_role(
            Identifier::from_bytes(group.0).unwrap(),
            AssignableRole::MemberRead,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        levels(&editor, DrawerAccess::Admin).await,
        [Some(Read), Some(Read)]
    );
    assert!(editor.writes(&edit).await);
    editor.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_curator_creates_in_a_drawer() {
    let mut editor = Editor::boot().await;
    let group = editor.drawers.realm(editor.drawer).await.unwrap().group;
    let group = Identifier::from_bytes(group.0).unwrap();
    let writes = DocScope {
        drawers: [(
            root(editor.drawer),
            DrawerReach::all_kinds(DrawerAccess::Write),
        )]
        .into(),
        ..Default::default()
    };
    let context = RequestContext::root();
    let mut seat = false;
    for _ in 0..2 {
        // The node edits the drawer all along, which is not enough to add to it.
        editor
            .access
            .prove(&context, Holder::Operator, &writes)
            .await
            .unwrap();
        assert_eq!(may_create(&editor.access, editor.drawer).await, seat);
        if seat {
            editor
                .owner
                .set_role(group, AssignableRole::MemberEdit, None)
                .await
                .unwrap();
        } else {
            editor
                .owner
                .admit(group, KnownInviteGrantRole::Curator)
                .await
                .unwrap();
        }
        seat = !seat;
    }
    assert!(!may_create(&editor.access, editor.drawer).await);
    editor.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_created_document_is_listed_at_once_and_leaving_the_drawer_takes_no_power() {
    let test = test_hive::node(1).await;
    let drawers = test.drawers().await;
    let hive = test.hive;
    let drawer = drawers.create(DocKind::everything(), false).await.unwrap();
    // the node's docs are founded by its realm's device in the drawer
    let device = drawers.realm(drawer).await.unwrap().device;
    let access = KeylineAccess::new(
        Arc::clone(&hive),
        Acting::node(device),
        Arc::clone(&drawers),
    );
    let context = RequestContext::root();
    assert!(may_create(&access, drawer).await);
    assert!(!may_create(&access, DrawerId::new([5; 32])).await);

    // No worker projects anything yet: the entry lands with the founding.
    let mut changes = access.subscribe_changes().unwrap();
    let doc = drawers.create_owned(drawer, "Placed").await.unwrap();
    assert!(changes.has_changed().unwrap());
    let (listed_at, readable, writes) = (
        async || crate::hive::DocRealms::for_listed(drawers.as_ref(), &doc).await,
        async || {
            access
                .readable_in_drawer(&context, Holder::Operator, &root(drawer))
                .await
                .unwrap()
                .expect("the owner reads the drawer")
        },
        async || access.writes_in(&doc, drawer).await.unwrap(),
    );
    assert_eq!(readable().await, [doc.clone()].into());
    assert_eq!(listed_at().await, Some(device));
    assert!(writes().await);

    let (worker, _tasks) = test_hive::start_datum_worker(drawers.datum_set(), &hive).await;
    changes.borrow_and_update();
    test_hive::remove_doc(&drawers, drawer, &doc).await.unwrap();
    changes.changed().await.unwrap();
    assert_eq!(readable().await, [].into());
    assert!(writes().await, "removing takes no one's access");
    // The backlink writer publishes into the drawer, so it still respects the listing.
    assert_eq!(listed_at().await, None);
    test_hive::add_entry(&drawers, drawer, Item::doc(doc.clone()), Share::none())
        .await
        .unwrap();
    assert_eq!(listed_at().await, Some(device));

    // a doc held for others is not its to write: no individual of this node has standing on a
    // doc founded in another node's hive (the people of one test hive are all local)
    let (elsewhere, strangers) = test_hive::people(1).await;
    let other = elsewhere
        .create_doc(strangers[0].device, NewDoc::default())
        .await
        .unwrap();
    assert!(
        !access
            .check(
                &context,
                Holder::Operator,
                AccessRequest::Write(&crate::hive::doc_id(other))
            )
            .await
            .unwrap()
    );
    worker.stop().await;
    drop((access, drawers));
    elsewhere.shutdown().await;
    hive.shutdown().await;
}
