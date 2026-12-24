//! The browser against a real node: the four-row matrix of ADR 090 §8 over two drawers, what the
//! pages of that run cost, and a page that arrives after the session has moved on.

use super::BoardRows;
use super::BrowseError;
use super::Coverage;
use super::Session;
use super::Visit;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::ChangeListing;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListMembers;
use big_cabinet_core::drawer::service::ListingChange;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::PutDoc;
use big_cabinet_core::drawer::views::AddDoc;
use big_cabinet_core::drawer::views::MemberLevel;
use clay_cabinet::BootstrapCeiling;
use clay_cabinet::RowKey;
use clay_node::Operator;
use daytxt_views::Note;
use daytxt_views::Query;
use daytxt_views::query::QueryError;
use futures::future::BoxFuture;
use futures::future::Either;
use serde_json::Value;
use serde_json::json;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::oneshot;

#[tokio::test]
async fn profile_data_can_be_written_in_cabinet_without_a_panel_installation() {
    use big_cabinet_core::doc::At;
    use big_cabinet_core::doc::DatumRead;
    let rig = Rig::boot().await;
    let drawer = rig.create_drawer().await;
    let doc = rig.put(&drawer, None).await;
    let key: DatumKey = "org.example.daytxt.view/main".parse().unwrap();
    let view = json!({
        "$type":"org.example.daytxt.view", "version":1, "title":"intxts",
        "presentation":{"ref":"dtxt:datum:self/org.example.intxt.changeList/main"},
        "alternatives":[]
    });
    rig.write(&drawer, &doc, [(key.clone(), view.clone())], [])
        .await;
    let session = rig.session();
    let config = rig.create_drawer().await;
    let fragment = format!(
        "#/view/dtxt%3Adatum%3A{doc}%2Forg.example.daytxt.view%2Fmain/via/{}/{}",
        drawer.drawer.node(),
        drawer.descriptor
    );
    let target = daytxt_views::location::Location::from_fragment(&fragment).unwrap();
    let mut initial = daytxt_views::navigation::Arrangement::new("work".into());
    let shortcut = initial.pin("my changes".into(), target).unwrap();
    let command = CommandId::try_from("setup".to_owned()).unwrap();
    let created = session
        .create_profile(&config, &command, &initial)
        .await
        .unwrap();
    let selected = super::profile::ProfileRef {
        drawer: config,
        document: created.doc_id,
    };
    let start = rig.wire.read().methods.len();
    let mut draft = rig.session().read_profile(&selected).await.unwrap();
    let (_, entry) = draft.entries().next().unwrap();
    assert_eq!(entry.location.fragment().unwrap(), fragment);
    // One profile read, no trip into the view's drawer to discover its label.
    assert_eq!(
        rig.wire.read().methods[start..]
            .iter()
            .filter(|m| m.ends_with("readDatums"))
            .count(),
        1
    );
    draft.unpin(&shortcut).unwrap();
    session.save_profile(&draft).await.unwrap();
    let read = session
        .document(&drawer, &doc, Some(&key), At::Current)
        .await
        .unwrap();
    assert!(matches!(read.value, Some(DatumRead::Accepted { value, .. }) if value == view));
    rig.stop().await;
}

/// What the operator's port was asked, counted as the answers arrive.
#[derive(Clone, Default)]
pub(super) struct Traffic {
    /// Every method that answered, in the order it was asked.
    pub(super) methods: Vec<String>,
    /// The `pollDatums` pages that answered.
    pages: usize,
    /// The events those pages carried. A page can carry more events than the board gains rows,
    /// when a document moves into the query.
    events: usize,
}

/// What a test makes go wrong on the way to the node.
#[derive(Default)]
pub(super) struct Faults {
    /// Calls of this method present a handle the node never minted, so the refusal is the node's
    /// own.
    pub(super) forget_handles_of: Option<&'static str>,
    /// The drawers list as ones the operator no longer stands in.
    pub(super) lapse_drawers: bool,
    /// Holds the next listing's answer back until the test lets it through.
    hold_listing: Option<oneshot::Receiver<()>>,
}

/// The node's operator port, recording every call.
#[derive(Clone)]
pub(super) struct Wire {
    inner: Arc<clay_node::OperatorTransport>,
    traffic: Arc<Mutex<Traffic>>,
    faults: Arc<Mutex<Faults>>,
}

impl Wire {
    pub(super) fn fault(&self, edit: impl FnOnce(&mut Faults)) {
        edit(&mut self.faults.lock().unwrap());
    }

    pub(super) fn read(&self) -> Traffic {
        self.traffic.lock().unwrap().clone()
    }
}

impl RemoteXrpc for Wire {
    fn send(
        &self,
        mut request: XrpcRequest,
    ) -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
        let method = request
            .path
            .trim_start_matches("xrpc/")
            .split('?')
            .next()
            .unwrap_or_default()
            .to_owned();
        let (lapse, held) = {
            let mut faults = self.faults.lock().unwrap();
            if faults
                .forget_handles_of
                .is_some_and(|forgotten| method.ends_with(forgotten))
            {
                let XrpcBody::Json(body) = &mut request.body else {
                    panic!("{method} is a JSON request");
                };
                let mut call: Value = serde_json::from_slice(body).unwrap();
                call["capability"] = serde_json::to_value(CapId::new_random()).unwrap();
                *body = serde_json::to_vec(&call).unwrap();
            }
            let listing = method.ends_with("listDrawers");
            (
                listing && faults.lapse_drawers,
                faults.hold_listing.take_if(|_| listing),
            )
        };
        Box::pin(async move {
            let mut response = self.inner.send(request).await?;
            if lapse {
                let XrpcBody::Json(body) = &mut response.body else {
                    panic!("a listing is a JSON answer");
                };
                let mut listed: Value = serde_json::from_slice(body).unwrap();
                for drawer in listed["drawers"].as_array_mut().unwrap() {
                    drawer["standing"] = json!("lapsed");
                    drawer["at"] = json!(7);
                }
                *body = serde_json::to_vec(&listed).unwrap();
            }
            if let Some(held) = held {
                held.await.expect("the test lets the listing through");
            }
            let mut traffic = self.traffic.lock().unwrap();
            if method.ends_with("pollDatums") {
                traffic.pages += 1;
                if let XrpcBody::Json(body) = &response.body {
                    if let Ok(page) = serde_json::from_slice::<Value>(body) {
                        traffic.events += page["events"].as_array().map_or(0, Vec::len);
                    }
                }
            }
            traffic.methods.push(method);
            Ok(response)
        })
    }
}

pub(super) struct Rig {
    /// Kept, so that the node's directory outlives every test that uses it.
    _root: tempfile::TempDir,
    node: clay_node::NodeComposition,
    _composition: clay_node::RemoteComposition,
    pub(super) operator: Operator,
    pub(super) wire: Wire,
}

impl Rig {
    pub(super) async fn boot() -> Self {
        let root = tempfile::tempdir().unwrap();
        let node = clay_node::NodeComposition::boot(clay_node::NodeConfig {
            root: root.path().to_owned(),
            bootstrap: Vec::new(),
            schemas: Arc::new(
                big_cabinet::SchemaRepo::open([daytxt_views::registration()]).unwrap(),
            ),
            installs: Vec::new(),
            serve: false,
        })
        .await
        .unwrap();
        let wire = Wire {
            inner: Arc::new(node.operator_transport()),
            traffic: Arc::default(),
            faults: Arc::default(),
        };
        let composition = clay_node::RemoteComposition::open(wire.clone(), wire.clone());
        let operator = composition.operator();
        Self {
            _root: root,
            node,
            _composition: composition,
            operator,
            wire,
        }
    }

    /// A session whose feeds run on the test's own runtime.
    pub(super) fn session(&self) -> Session {
        Session::new(
            self.operator.clone(),
            Arc::new(|task| {
                tokio::spawn(task);
            }),
            Arc::new(|duration| Box::pin(tokio::time::sleep(duration))),
        )
    }

    async fn create_drawer(&self) -> DrawerRef {
        self.operator
            .call(CreateDrawer {
                capability: None,
                command: CommandId::try_from(format!("test-drawer-{}", Uuid7::new())).unwrap(),
                accepts: None,
            })
            .await
            .unwrap()
    }

    /// A host handle that may act at the top level in `drawer`.
    async fn host(&self, drawer: &DrawerRef) -> CapId {
        self.operator
            .call(MintHostCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: HostScope {
                    drawers: [(drawer.drawer, DrawerAccess::Admin)].into(),
                    ..HostScope::default()
                },
            })
            .await
            .unwrap()
            .capability_id
    }

    /// Creates a new owned document in `drawer`.
    pub(super) async fn put(&self, drawer: &DrawerRef, doc: Option<DocId>) -> DocId {
        match doc {
            None => {
                let placement = format!("owned {}", DocId::new(drawer.drawer.node().0));
                let capability = self
                    .operator
                    .call(MintDocCapability {
                        capability: None,
                        subject: None,
                        rights: Rights::USE,
                        scope: DocScope {
                            create: [placement.clone()].into(),
                            ..DocScope::default()
                        },
                    })
                    .await
                    .unwrap()
                    .capability_id;
                self.operator
                    .call(CreateDoc {
                        capability,
                        command: CommandId::try_from(format!("test-doc-{}", Uuid7::new())).unwrap(),
                        placement,
                        datums: Default::default(),
                    })
                    .await
                    .unwrap()
                    .doc_id
            }
            Some(doc) => {
                let capability = self.host(drawer).await;
                self.operator
                    .call(PutDoc {
                        capability,
                        request: AddDoc {
                            drawer: drawer.clone(),
                            doc,
                        },
                    })
                    .await
                    .unwrap()
                    .doc
            }
        }
    }

    /// Shares `doc` from `from` into `to`: gives `to`'s realm device standing in `from` so it can
    /// legitimately sign a `Shared` supply into `to`, then lists `doc` in `to`.
    pub(super) async fn share(&self, from: &DrawerRef, to: &DrawerRef, doc: DocId) -> DocId {
        let to_proxy = self
            .operator
            .call(ListMembers {
                capability: None,
                drawer: to.clone(),
            })
            .await
            .unwrap()
            .members
            .into_iter()
            .next()
            .expect("the founder of `to` is in its member list")
            .proxy;
        let capability = self.host(from).await;
        self.operator
            .call(ChangeMembers {
                capability,
                drawer: from.clone(),
                change: MemberChange::AddMember {
                    who: to_proxy,
                    level: MemberLevel::Edit,
                },
            })
            .await
            .unwrap();
        self.put(to, Some(doc)).await
    }

    pub(super) async fn write(
        &self,
        drawer: &DrawerRef,
        doc: &DocId,
        set: impl IntoIterator<Item = (DatumKey, Value)>,
        remove: impl IntoIterator<Item = DatumKey>,
    ) {
        let capability = self
            .operator
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    read: [(doc.clone(), DatumKinds::All)].into(),
                    write: [(doc.clone(), DatumKinds::All)].into(),
                    ..DocScope::default()
                },
            })
            .await
            .unwrap()
            .capability_id;
        self.operator
            .call(WriteDatums {
                capability,
                command: None,
                drawer: drawer.drawer,
                doc_id: doc.clone(),
                mode: WriteMode::AtCurrent,
                set: set.into_iter().collect(),
                remove: remove.into_iter().collect(),
            })
            .await
            .unwrap();
    }

    async fn delist(&self, drawer: &DrawerRef, doc: &DocId) {
        let capability = self.host(drawer).await;
        self.operator
            .call(ChangeListing {
                capability,
                drawer: drawer.clone(),
                change: ListingChange::Delist { doc: doc.clone() },
            })
            .await
            .unwrap();
    }

    pub(super) async fn stop(self) {
        let Self { node, .. } = self;
        node.stop().await.unwrap();
    }
}

pub(super) fn note(text: &str) -> Value {
    json!({"$type": Note::ID, "value": text})
}

pub(super) fn note_key(slot: &str) -> DatumKey {
    DatumKey::from_text(Note::ID, slot).unwrap()
}

/// The notes of the fixture: X in both drawers with `main` and `draft`, Y in A with `draft` alone,
/// Z in B with `main` alone.
pub(super) struct Fixture {
    pub(super) a: DrawerRef,
    pub(super) b: DrawerRef,
    pub(super) x: DocId,
    pub(super) y: DocId,
    pub(super) z: DocId,
}

impl Fixture {
    /// The rows A's notes query selects, per the matrix: every note slot of the notes A lists.
    fn in_a(x: &DocId, y: &DocId) -> BTreeSet<RowKey> {
        BTreeSet::from([
            (x.clone(), note_key("main")),
            (x.clone(), note_key("draft")),
            (y.clone(), note_key("draft")),
        ])
    }

    fn in_b(x: &DocId, z: &DocId) -> BTreeSet<RowKey> {
        BTreeSet::from([
            (x.clone(), note_key("main")),
            (x.clone(), note_key("draft")),
            (z.clone(), note_key("main")),
        ])
    }
}

pub(super) async fn fixture(rig: &Rig) -> Fixture {
    let (a, b) = (rig.create_drawer().await, rig.create_drawer().await);
    let x = rig.put(&a, None).await;
    let y = rig.put(&a, None).await;
    let z = rig.put(&b, None).await;
    rig.write(
        &a,
        &x,
        [
            (note_key("main"), note("x main\nand the rest of it")),
            (note_key("draft"), note("x draft\nand the rest of it")),
        ],
        [],
    )
    .await;
    rig.write(
        &a,
        &y,
        [(note_key("draft"), note("y draft\nand the rest of it"))],
        [],
    )
    .await;
    rig.write(
        &b,
        &z,
        [(note_key("main"), note("z main\nand the rest of it"))],
        [],
    )
    .await;
    assert_eq!(rig.share(&a, &b, x.clone()).await, x);
    Fixture { a, b, x, y, z }
}

/// The notes query with `test` in place of its filter and `tags` and `keys` in place of its
/// selection.
fn query(test: Value, tags: Value, keys: Value) -> Query {
    let mut value = serde_json::to_value(Query::notes()).unwrap();
    value["steps"][1]["test"] = test;
    value["steps"][2]["tags"] = tags;
    value["steps"][2]["keys"] = keys;
    serde_json::from_value(value).unwrap()
}

/// What `answer` refused with. These assertions take nothing but a refusal.
fn refusal<T>(answer: Result<T, BrowseError>) -> BrowseError {
    match answer {
        Ok(_) => panic!("the shell answered where it should have refused"),
        Err(error) => error,
    }
}

fn keys(board: &BoardRows) -> BTreeSet<RowKey> {
    board.rows().map(|(key, _)| key.clone()).collect()
}

/// Follows `board` until it holds exactly `expected`. The node settles a write into its index
/// after the write answers, so a board opened at that instant can still be waiting for the row.
async fn follow_to(board: &mut BoardRows, expected: &BTreeSet<RowKey>) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while &keys(board) != expected {
            board.follow().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the board holds {:?}, not {expected:?}", keys(board)));
}

/// A board of `query` in `visit`, and the keys it holds at once.
async fn board_of(visit: &Visit, query: &Query) -> BoardRows {
    let board = visit.notes(query).await.unwrap();
    assert_eq!(board.generation(), visit.generation());
    board
}

/// The version a board holds for `key`, once it is past `before`.
async fn edited_past(board: &mut BoardRows, key: &RowKey, before: u64) -> clay_cabinet::DatumRow {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            board.follow().await.unwrap();
            let row = board.row(key).expect("the row is still held");
            if row.version.clock > before {
                return row.clone();
            }
        }
    })
    .await
    .expect("the edit lands")
}

#[tokio::test]
async fn the_matrix_of_adrs_rows_holds_in_both_drawers() {
    let rig = Rig::boot().await;
    let Fixture { a, b, x, y, z } = fixture(&rig).await;
    let in_a = Fixture::in_a(&x, &y);
    let has_main = json!({"$type": "org.example.daytxt.hasKey", "key": "org.example.note/main"});
    let every_note = json!([Note::ID]);

    for (query, expected) in [
        (Query::notes(), in_a.clone()),
        // The filter decides which documents pass and the last step decides which of their
        // datums come back: Y carries no main and drops out, and both of X's notes remain.
        (
            query(has_main.clone(), every_note, json!([])),
            BTreeSet::from([
                (x.clone(), note_key("main")),
                (x.clone(), note_key("draft")),
            ]),
        ),
        (
            query(has_main, json!([]), json!([note_key("main")])),
            BTreeSet::from([(x.clone(), note_key("main"))]),
        ),
    ] {
        // Z is listed in B alone, and no query bound to A answers for it.
        let session = rig.session();
        let visit = session.visit(&a).await.unwrap();
        let mut board = board_of(&visit, &query).await;
        follow_to(&mut board, &expected).await;
        assert_eq!(board.coverage(), Coverage::Replayed);
        assert!(!keys(&board).contains(&(z.clone(), note_key("main"))));
        drop(board);
        drop(visit);
    }

    let session = rig.session();
    let visit = session.visit(&b).await.unwrap();
    let mut board = board_of(&visit, &Query::notes()).await;
    follow_to(&mut board, &Fixture::in_b(&x, &z)).await;
    rig.stop().await;
}

#[tokio::test]
async fn an_edit_versions_a_row_and_a_move_out_retracts_every_row_of_its_document() {
    let rig = Rig::boot().await;
    let Fixture { a, b, x, y, z } = fixture(&rig).await;
    let in_a = Fixture::in_a(&x, &y);

    let session = rig.session();
    let visit = session.visit(&a).await.unwrap();
    let mut board = board_of(&visit, &Query::notes()).await;
    follow_to(&mut board, &in_a).await;
    let before = board.row(&(x.clone(), note_key("main"))).unwrap().clone();

    rig.write(&a, &x, [(note_key("main"), note("x main, edited"))], [])
        .await;
    let edited = edited_past(
        &mut board,
        &(x.clone(), note_key("main")),
        before.version.clock,
    )
    .await;
    assert_ne!(edited.doc_heads, before.doc_heads);

    // Removing Y's one note removes its row.
    rig.write(&a, &y, [], [note_key("draft")]).await;
    let without_y: BTreeSet<RowKey> = in_a
        .difference(&BTreeSet::from([(y.clone(), note_key("draft"))]))
        .cloned()
        .collect();
    follow_to(&mut board, &without_y).await;

    // Delisting X from A takes both of its rows, though B still lists it and still reads it.
    rig.delist(&a, &x).await;
    follow_to(&mut board, &BTreeSet::new()).await;

    let other = rig.session();
    let visit_b = other.visit(&b).await.unwrap();
    let mut in_b = board_of(&visit_b, &Query::notes()).await;
    follow_to(&mut in_b, &Fixture::in_b(&x, &z)).await;
    assert_eq!(
        in_b.row(&(x.clone(), note_key("main"))).unwrap(),
        &edited,
        "the edit X made through A is what B reads"
    );
    rig.stop().await;
}

#[tokio::test]
async fn a_two_drawer_board_costs_frontier_pages_and_no_value_read() {
    let rig = Rig::boot().await;
    let Fixture { a, b, x, y, z } = fixture(&rig).await;

    // What one board costs the node, per drawer: the pages that answered and the events they
    // carried. Events are not rows. The node keeps no state between polls, so each time a
    // predicate fact touches a matching document, its listing moving or a row of a tag the query
    // names changing, it delivers that document's selected rows again, and the feed folds those
    // into one row each.
    for (drawer, expected, pages, events) in [
        (&a, Fixture::in_a(&x, &y), 1, 6),
        (&b, Fixture::in_b(&x, &z), 1, 6),
    ] {
        // What the board and its visit asked of the node, from nothing to the finished board.
        let started = rig.wire.read();
        let session = rig.session();
        let visit = session.visit(drawer).await.unwrap();
        let mut board = board_of(&visit, &Query::notes()).await;
        follow_to(&mut board, &expected).await;
        drop(board);
        drop(visit);
        let traffic = rig.wire.read();

        // No value was read to decide a match, and the board's rows all came from the pages counted
        // here.
        let asked = &traffic.methods[started.methods.len()..];
        assert_eq!(
            (
                traffic.pages - started.pages,
                traffic.events - started.events
            ),
            (pages, events),
            "{asked:?}"
        );
        assert!(
            asked.iter().all(|method| method.ends_with("pollDatums")
                || method.ends_with("listDrawers")
                || method.ends_with("mintDocCapability")),
            "{asked:?}"
        );
    }
    rig.stop().await;
}

#[tokio::test]
async fn a_page_delivered_after_the_session_moved_on_changes_nothing() {
    let rig = Rig::boot().await;
    let Fixture { a, b, x, y, .. } = fixture(&rig).await;
    let in_a = Fixture::in_a(&x, &y);

    let session = rig.session();
    let a1 = session.visit(&a).await.unwrap();
    let mut board = board_of(&a1, &Query::notes()).await;
    follow_to(&mut board, &in_a).await;
    let before = board.row(&(x.clone(), note_key("main"))).unwrap().clone();

    // A read of the old board is outstanding while the session moves on. Nothing has been
    // written since the replay, so its feed has no page to answer it with, unless the node
    // settles one late: that page is applied, as it should be while the visit is current, and
    // the read is started again.
    let mut moved = Box::pin(session.visit(&b));
    let mut attempts = 0;
    let (b1, pending) = loop {
        assert!(attempts < 8, "the old visit's feed never went quiet");
        attempts += 1;
        // The read borrows the board only for this round, so that the page it awaits can be
        // carried out of the round the move completes in.
        let (visit, page) = {
            let started = Box::pin(board.follow());
            match futures::future::select(started, moved.as_mut()).await {
                Either::Left((Ok(()), _)) => (None, None),
                Either::Left((Err(error), _)) => panic!("the board's own read failed: {error}"),
                Either::Right((visit, page)) => (Some(visit.unwrap()), Some(page)),
            }
        };
        if let (Some(visit), Some(page)) = (visit, page) {
            break (visit, page);
        }
    };
    assert!(!a1.is_current());

    // The session comes back to A: a second open of the same drawer is a new visit.
    let a2 = session.visit(&a).await.unwrap();
    let mut current = board_of(&a2, &Query::notes()).await;
    follow_to(&mut current, &in_a).await;

    // An edit lands, and the old visit's feed delivers its page to the read that was outstanding
    // when the session left it. The board shows nothing of it, at any version.
    rig.write(&a, &x, [(note_key("main"), note("x main, edited"))], [])
        .await;
    assert_eq!(pending.await, Err(BrowseError::Superseded));
    assert_eq!(keys(&board), in_a, "nothing of it was applied");
    assert_eq!(
        board.row(&(x.clone(), note_key("main"))).unwrap(),
        &before,
        "the row the old board holds is the one it held before"
    );
    let edited = edited_past(
        &mut current,
        &(x.clone(), note_key("main")),
        before.version.clock,
    )
    .await;

    // A board the session has left is not read again, and a lease asked for after the move is
    // refused before it reaches the node.
    assert_eq!(board.follow().await, Err(BrowseError::Superseded));
    assert_eq!(
        refusal(a1.notes(&Query::notes()).await),
        BrowseError::Superseded
    );
    assert_eq!(current.row(&(x, note_key("main"))).unwrap(), &edited);
    drop((a1, a2, b1));
    rig.stop().await;
}

/// Two drawers opened in quick succession, the first of them answered last. Whichever order the
/// node answers in, what the session is on is the drawer that was opened last.
#[tokio::test]
async fn a_slow_open_cannot_take_the_place_of_the_drawer_opened_after_it() {
    let rig = Rig::boot().await;
    let Fixture { a, b, x, z, .. } = fixture(&rig).await;
    let session = rig.session();
    let (release, held) = oneshot::channel();
    rig.wire.fault(|faults| faults.hold_listing = Some(held));

    let slow = session.visit(&a);
    let quick = async {
        let visit = session.visit(&b).await;
        release.send(()).unwrap();
        visit
    };
    let (slow, quick) = futures::future::join(slow, quick).await;
    assert_eq!(refusal(slow), BrowseError::Superseded);
    let quick = quick.unwrap();
    assert!(quick.is_current());
    let mut board = board_of(&quick, &Query::notes()).await;
    follow_to(&mut board, &Fixture::in_b(&x, &z)).await;
    rig.stop().await;
}

/// Reach that goes while a board is open ends the board as a refusal, not as an empty drawer, and
/// a drawer the operator no longer stands in is not opened at all.
#[tokio::test]
async fn lost_access_is_a_refusal_and_never_an_empty_board() {
    let rig = Rig::boot().await;
    let Fixture { a, x, y, .. } = fixture(&rig).await;
    let in_a = Fixture::in_a(&x, &y);
    let session = rig.session();
    let visit = session.visit(&a).await.unwrap();
    let mut board = board_of(&visit, &Query::notes()).await;
    follow_to(&mut board, &in_a).await;

    // The feed's poll is already in flight. The write wakes it, and the poll after it is refused.
    rig.wire
        .fault(|faults| faults.forget_handles_of = Some("pollDatums"));
    rig.write(&a, &y, [(note_key("draft"), note("y, edited"))], [])
        .await;
    let ended = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Err(error) = board.follow().await {
                return error;
            }
        }
    })
    .await
    .expect("the refusal reaches the board");
    assert_eq!(ended, BrowseError::Denied);
    assert_eq!(
        refusal(visit.notes(&Query::notes()).await),
        BrowseError::Denied
    );

    rig.wire.fault(|faults| faults.lapse_drawers = true);
    assert_eq!(refusal(session.visit(&a).await), BrowseError::Lapsed);
    rig.stop().await;
}

#[tokio::test]
async fn a_drawer_is_opened_as_it_is_and_a_query_cannot_reach_another() {
    let rig = Rig::boot().await;
    let Fixture { a, b, .. } = fixture(&rig).await;
    let session = rig.session();

    let stranger = DrawerRef {
        drawer: DrawerId::new(GroupKey([9; 32])),
        descriptor: DocId::new([9; 32]),
    };
    assert_eq!(
        refusal(session.visit(&stranger).await),
        BrowseError::UnknownDrawer
    );
    // The same drawer's node with another descriptor is another drawer.
    assert_eq!(
        refusal(
            session
                .visit(&DrawerRef {
                    drawer: a.drawer,
                    descriptor: b.descriptor.clone(),
                })
                .await
        ),
        BrowseError::UnknownDrawer
    );

    let visit = session.visit(&a).await.unwrap();
    let mut named_b = serde_json::to_value(Query::notes()).unwrap();
    named_b["from"] = json!({
        "$type": "org.example.daytxt.drawers",
        "refs": [{"drawer": b.drawer, "descriptor": b.descriptor}],
    });
    assert_eq!(
        refusal(visit.notes(&serde_json::from_value(named_b).unwrap()).await),
        BrowseError::Unsupported(QueryError::OtherDrawer)
    );
    let mut unknown = serde_json::to_value(Query::notes()).unwrap();
    unknown["steps"][1]["test"] = json!({"$type": "org.example.daytxt.not", "term": {"$type": "org.example.daytxt.hasTag", "tag": Note::ID}});
    assert!(matches!(
        refusal(visit.notes(&serde_json::from_value(unknown).unwrap()).await),
        BrowseError::Unsupported(QueryError::Unsupported(_))
    ));
    // Neither was a poll: the node was asked nothing about B.
    let traffic = rig.wire.read();
    assert_eq!(traffic.pages, 0, "{:?}", traffic.methods);
    rig.stop().await;
}

/// The one thing an empty board means is a drawer with nothing in it. A feed that cannot be
/// completed is refused as unavailable, so that it is never shown as an empty drawer.
#[tokio::test]
async fn an_empty_board_is_the_drawers_own_emptiness_and_nothing_else() {
    let rig = Rig::boot().await;
    let Fixture { a, .. } = fixture(&rig).await;
    let spawn = || {
        Arc::new(|task| {
            tokio::spawn(task);
        })
    };
    let empty = rig.create_drawer().await;
    let visit = rig.session().visit(&empty).await.unwrap();
    let mut board = board_of(&visit, &Query::notes()).await;
    assert_eq!(board.coverage(), Coverage::Replayed);
    assert_eq!(board.rows().count(), 0);

    // A visit ends with its boards, though the session is still on it.
    drop(visit);
    assert!(matches!(
        board.follow().await,
        Err(BrowseError::Unavailable(_))
    ));

    // A feed that takes in more than its ceiling before it has caught up is refused, not
    // answered with what it has.
    let small = Session::with_policy(
        rig.operator.clone(),
        spawn(),
        Arc::new(|duration| Box::pin(tokio::time::sleep(duration))),
        1,
        10_000,
        BootstrapCeiling { pages: 1, rows: 1 },
    );
    let visit = small.visit(&a).await.unwrap();
    assert!(matches!(
        visit.notes(&Query::notes()).await,
        Err(BrowseError::Unavailable(_))
    ));
    rig.stop().await;
}
