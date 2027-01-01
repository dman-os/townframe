//! A scoped `PollDatums` is refused unless its caller can read every fact the predicate decides
//! on. A match, a `Leave` or an interest would otherwise answer a question the caller may not ask,
//! even when every row it returns is one the caller may read.

use std::sync::Mutex;

use big_cabinet_core::DatumTag;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;

use super::*;
use crate::authority::Holder;
use crate::doc::access::Creation;
use crate::index::datum_set::RosterEntry;

/// The node's own document policy, over drawers of which the test holds what a caller reaches.
struct DrawerPolicy {
    inner: Arc<LedgerAccess>,
    reached: Mutex<BTreeMap<DocId, BTreeSet<DocId>>>,
}

impl DocAccess for DrawerPolicy {
    fn prove<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        scope: &'a DocScope,
    ) -> AccessFuture<'a, Vec<CapId>> {
        let known = self.reached.lock().unwrap();
        assert!(
            scope
                .drawers
                .keys()
                .all(|drawer| known.contains_key(drawer)),
            "the test policy only knows its own drawers"
        );
        drop(known);
        let inner = Arc::clone(&self.inner);
        let documents = DocScope {
            drawers: BTreeMap::new(),
            ..scope.clone()
        };
        Box::pin(async move {
            if documents.read.is_empty()
                && documents.write.is_empty()
                && documents.create.is_empty()
            {
                return Ok(Vec::new());
            }
            inner.prove(context, holder, &documents).await
        })
    }

    fn check<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        request: AccessRequest<'a>,
    ) -> AccessFuture<'a, bool> {
        self.inner.check(context, holder, request)
    }

    fn creation<'a>(
        &'a self,
        context: &'a RequestContext,
        actor: Option<Uuid7>,
        drawer: DrawerId,
        document: &'a DocId,
    ) -> AccessFuture<'a, Option<Creation>> {
        self.inner.creation(context, actor, drawer, document)
    }

    fn readable_in_drawer<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        drawer_id: &'a DocId,
    ) -> AccessFuture<'a, Option<BTreeSet<DocId>>> {
        let docs = self.reached.lock().unwrap().get(drawer_id).cloned();
        Box::pin(async move { Ok(docs) })
    }

    fn scoped_docs<'a>(
        &'a self,
        _context: &'a RequestContext,
        drawers: &'a BTreeMap<DocId, DrawerAccess>,
        _drawer_steward: bool,
        documents: Option<&'a BTreeSet<DocId>>,
        _needed: DrawerAccess,
    ) -> AccessFuture<'a, BTreeMap<DocId, DrawerAccess>> {
        let listed = self.reached.lock().unwrap();
        let mut reached: BTreeMap<DocId, DrawerAccess> = BTreeMap::new();
        for (drawer, access) in drawers {
            for doc in listed.get(drawer).into_iter().flatten() {
                if documents.is_some_and(|wanted| !wanted.contains(doc)) {
                    continue;
                }
                let held = reached.entry(doc.clone()).or_insert(*access);
                *held = (*held).max(*access);
            }
        }
        Box::pin(async move { Ok(reached) })
    }
}

/// Two drawers over three notes. `with_private` and `without_private` look the same to a caller
/// who only reads notes: one of them also carries a [`TEXT_NOTE`].
struct Fixture {
    node: Node,
    alice: OpenedActor,
    policy: Arc<DrawerPolicy>,
    with_private: DocId,
    without_private: DocId,
    /// Listed in `drawer_b` alone; the others are listed in `drawer_a`.
    other: DocId,
    drawer_a: DocId,
    drawer_b: DocId,
}

impl Fixture {
    async fn boot() -> Self {
        let mut node = Node::boot().await;
        let alice = node.writer("alice").await;
        let mut docs = Vec::new();
        for (command, private) in [("with", true), ("without", false), ("other", false)] {
            let mut datums = vec![(key("main"), note("public"))];
            if private {
                datums.push((private_key(), json!({"$type": TEXT_NOTE, "text": "secret"})));
            }
            docs.push(node.create(&alice, command, datums).await.unwrap().doc_id);
        }
        let [with_private, without_private, other] = docs.try_into().unwrap();
        let (drawer_a, drawer_b) = (DocId::new([10; 32]), DocId::new([11; 32]));
        let listed = BTreeMap::from([
            (
                drawer_a.clone(),
                BTreeSet::from([with_private.clone(), without_private.clone()]),
            ),
            (drawer_b.clone(), BTreeSet::from([other.clone()])),
        ]);

        node.crash_docs().await;
        let policy = Arc::new(DrawerPolicy {
            inner: Arc::clone(&node.access),
            reached: Mutex::new(listed.clone()),
        });
        node.start_with(Arc::<DrawerPolicy>::clone(&policy), None)
            .await
            .unwrap();
        let fixture = Self {
            node,
            alice,
            policy,
            with_private,
            without_private,
            other,
            drawer_a,
            drawer_b,
        };
        for (drawer, docs) in &listed {
            for doc in docs {
                fixture.set_listing(drawer, doc, true).await;
            }
        }

        // The index settles after `create` returns. A refusal below has to be one that a settled
        // private row cannot change, so every row is waited for here.
        let owner = fixture
            .documents([
                (&fixture.with_private, DatumKinds::All),
                (&fixture.without_private, DatumKinds::All),
            ])
            .await;
        for doc in [&fixture.with_private, &fixture.without_private] {
            let (seen, _, _) = Poller::doc(fixture.node.client(), owner, doc.clone())
                .next_datum()
                .await;
            assert_eq!(&seen, doc);
        }
        fixture
    }

    /// States in `drawer`'s roster that `doc` is listed, or that it was removed.
    async fn set_listing(&self, drawer: &DocId, doc: &DocId, listed: bool) {
        self.node
            .datum_set
            .state_entry(
                DrawerId::new(GroupKey(drawer.to_bytes32().unwrap())),
                doc,
                RosterEntry {
                    listed,
                    removed: !listed,
                },
            )
            .await;
    }

    /// Stops sharing `doc` with the caller through `drawer`, whatever the drawer lists.
    fn stop_sharing(&self, drawer: &DocId, doc: &DocId) {
        let mut reached = self.policy.reached.lock().unwrap();
        assert!(reached.get_mut(drawer).unwrap().remove(doc));
    }

    async fn scoped(&self, scope: DocScope) -> CapId {
        self.node.capability(&self.alice, scope).await.unwrap()
    }

    /// A handle on named documents, each at the kinds given.
    async fn documents<const N: usize>(&self, read: [(&DocId, DatumKinds); N]) -> CapId {
        self.scoped(DocScope {
            read: read.map(|(doc, kinds)| (doc.clone(), kinds)).into(),
            ..DocScope::default()
        })
        .await
    }

    /// A handle on drawers, each readable at the kinds given.
    async fn drawers<const N: usize>(&self, read: [(&DocId, DatumKinds); N]) -> CapId {
        self.scoped(DocScope {
            drawers: read
                .map(|(drawer, kinds)| (drawer.clone(), reach(kinds)))
                .into(),
            ..DocScope::default()
        })
        .await
    }

    /// A poll for the matching documents' notes, which every handle in these tests may read.
    fn poll(&self, capability: CapId, predicate: Predicate) -> Poller {
        Poller::new(
            self.node.client(),
            PollDatums {
                capability,
                predicate,
                datums: DatumSelection::Of {
                    tags: BTreeSet::from([note_tag()]),
                    keys: BTreeSet::new(),
                },
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
    }

    /// Refused as a method denial, with no page and no interest taken on the hive.
    async fn assert_denied(&self, capability: CapId, predicate: Predicate) {
        let hive = self.node.hive();
        let interests = hive.hive.interests(hive.who).borrow().clone();
        let result = self.poll(capability, predicate.clone()).page(0).await;
        assert!(
            matches!(result, Err(ClientError::Method(DocsError::Denied))),
            "{predicate:?}: {result:?}"
        );
        assert_eq!(*hive.hive.interests(hive.who).borrow(), interests);
    }
}

fn note_tag() -> DatumTag {
    DatumTag::new(NOTE).unwrap()
}

fn private_tag() -> DatumTag {
    DatumTag::new(TEXT_NOTE).unwrap()
}

fn private_key() -> DatumKey {
    format!("{TEXT_NOTE}/main").parse().unwrap()
}

fn only(tag: DatumTag) -> DatumKinds {
    DatumKinds::Only(BTreeSet::from([tag]))
}

fn reach(read: DatumKinds) -> DrawerReach {
    DrawerReach {
        access: DrawerAccess::Read,
        read,
        write: DatumKinds::Only(BTreeSet::new()),
    }
}

fn and<const N: usize>(clauses: [Predicate; N]) -> Predicate {
    Predicate::And {
        clauses: clauses.into(),
    }
}

fn or<const N: usize>(clauses: [Predicate; N]) -> Predicate {
    Predicate::Or {
        clauses: clauses.into(),
    }
}

fn not(inner: Predicate) -> Predicate {
    Predicate::Not {
        inner: Box::new(inner),
    }
}

fn is_doc(doc: &DocId) -> Predicate {
    Predicate::IsDoc {
        doc_id: doc.clone(),
    }
}

fn has_tag(tag: DatumTag) -> Predicate {
    Predicate::HasTag { tag }
}

fn in_drawer(drawer: &DocId, at_least: DrawerAccess) -> Predicate {
    Predicate::InDrawer {
        drawer_id: drawer.clone(),
        transitive: false,
        at_least,
    }
}

fn refers_to_note_in(target: Option<&DocId>) -> Predicate {
    Predicate::HasReferenceTo {
        target_tag: note_tag(),
        target_doc: target.cloned(),
    }
}

/// A caller who reads only a document's notes gets the same refusal whether or not the private
/// datum it asks about exists.
#[tokio::test]
async fn a_named_document_does_not_reveal_kinds_the_caller_cannot_read() {
    let fixture = Fixture::boot().await;
    let notes = fixture
        .documents([
            (&fixture.with_private, only(note_tag())),
            (&fixture.without_private, only(note_tag())),
        ])
        .await;
    for doc in [&fixture.with_private, &fixture.without_private] {
        for test in [
            has_tag(private_tag()),
            Predicate::HasKey { key: private_key() },
            or([has_tag(note_tag()), has_tag(private_tag())]),
            not(has_tag(private_tag())),
            refers_to_note_in(Some(&fixture.other)),
            refers_to_note_in(None),
        ] {
            fixture.assert_denied(notes, and([is_doc(doc), test])).await;
        }
    }

    let mut allowed = fixture.poll(
        notes,
        and([is_doc(&fixture.with_private), has_tag(note_tag())]),
    );
    let (doc, datum_key, datum) = allowed.next_datum().await;
    assert_eq!(
        (doc, datum_key),
        (fixture.with_private.clone(), key("main"))
    );
    assert!(matches!(datum, ObservedDatum::Present { .. }), "{datum:?}");
    drop(allowed);
    fixture.node.stop().await;
}

/// A reference is a fact about both of its ends: any datum of the origin may hold it, and a
/// match says the target is there.
#[tokio::test]
async fn a_reference_needs_both_of_its_ends_readable() {
    let fixture = Fixture::boot().await;
    let (origin, target) = (&fixture.with_private, &fixture.other);
    let edge = |target| and([is_doc(origin), refers_to_note_in(target)]);

    let narrow_origin = fixture
        .documents([(origin, only(note_tag())), (target, DatumKinds::All)])
        .await;
    fixture
        .assert_denied(narrow_origin, edge(Some(target)))
        .await;
    let narrow_target = fixture
        .documents([(origin, DatumKinds::All), (target, only(private_tag()))])
        .await;
    fixture
        .assert_denied(narrow_target, edge(Some(target)))
        .await;
    fixture.assert_denied(narrow_target, edge(None)).await;

    // With both ends readable the question is answered: nothing refers to the note.
    let both = fixture
        .documents([(origin, DatumKinds::All), (target, only(note_tag()))])
        .await;
    let page = fixture
        .poll(both, edge(Some(target)))
        .page(0)
        .await
        .unwrap();
    assert!(page.caught_up);
    assert!(
        !page
            .events
            .iter()
            .any(|event| matches!(event, DatumEvent::Datum { .. })),
        "{:?}",
        page.events
    );
    fixture.node.stop().await;
}

/// A handle on one drawer's notes asks about that drawer and its notes, and nothing else. The
/// poll it may run still replays the listing and reports a document leaving it.
#[tokio::test]
async fn a_drawer_scope_decides_only_on_its_own_drawer_and_kinds() {
    let fixture = Fixture::boot().await;
    let (a, b) = (&fixture.drawer_a, &fixture.drawer_b);
    let read = DrawerAccess::Read;
    let notes = fixture.drawers([(a, only(note_tag()))]).await;
    for refused in [
        and([
            in_drawer(a, read),
            or([has_tag(note_tag()), in_drawer(b, read)]),
        ]),
        and([in_drawer(a, read), not(in_drawer(b, read))]),
        // Standing below read is not a fact this handle reaches.
        and([in_drawer(a, read), not(in_drawer(a, DrawerAccess::Relay))]),
        and([in_drawer(a, read), has_tag(private_tag())]),
        has_tag(private_tag()),
    ] {
        fixture.assert_denied(notes, refused).await;
    }

    let mut poll = fixture.poll(notes, in_drawer(a, read));
    let shared = BTreeSet::from([
        fixture.with_private.clone(),
        fixture.without_private.clone(),
    ]);
    assert_eq!(replayed(&mut poll, shared.len()).await, shared);

    let gone = &fixture.without_private;
    fixture.stop_sharing(a, gone);
    fixture.set_listing(a, gone, false).await;
    wait_for_leave(&mut poll, gone).await;
    drop(poll);
    fixture.node.stop().await;
}

/// The drawer still lists the document, so it still matches; but the caller lost it, and has to be
/// told to let go of what it holds.
#[tokio::test]
async fn a_listed_document_that_the_caller_no_longer_reaches_leaves() {
    let fixture = Fixture::boot().await;
    let a = &fixture.drawer_a;
    let notes = fixture.drawers([(a, only(note_tag()))]).await;
    let mut poll = fixture.poll(notes, in_drawer(a, DrawerAccess::Read));
    replayed(&mut poll, 2).await;

    let lost = &fixture.without_private;
    fixture.stop_sharing(a, lost);
    fixture.set_listing(a, lost, true).await;
    wait_for_leave(&mut poll, lost).await;
    drop(poll);
    fixture.node.stop().await;
}

/// The documents of which `poll` delivers a present datum until it caught up with at least `count`
/// of them.
async fn replayed(poll: &mut Poller, count: usize) -> BTreeSet<DocId> {
    let mut seen = BTreeSet::new();
    let mut caught_up = false;
    while !caught_up || seen.len() < count {
        let page = poll.page(5_000).await.unwrap();
        seen.extend(page.events.into_iter().filter_map(|event| match event {
            DatumEvent::Datum {
                doc_id,
                datum: ObservedDatum::Present { .. },
                ..
            } => Some(doc_id),
            _ => None,
        }));
        caught_up |= page.caught_up;
    }
    seen
}

async fn wait_for_leave(poll: &mut Poller, gone: &DocId) {
    while !poll
        .page(5_000)
        .await
        .unwrap()
        .events
        .iter()
        .any(|event| matches!(event, DatumEvent::Leave { doc_id, .. } if doc_id == gone))
    {}
}

/// Grants do not add up: a kind readable through one of them does not let a predicate decide on
/// it for documents that only another reaches.
#[tokio::test]
async fn a_scope_of_several_grants_needs_the_kind_in_each() {
    let fixture = Fixture::boot().await;
    let (a, b) = (&fixture.drawer_a, &fixture.drawer_b);
    let private_in_a = || and([in_drawer(a, DrawerAccess::Read), has_tag(private_tag())]);

    let drawer_and_document = fixture
        .scoped(DocScope {
            read: BTreeMap::from([(fixture.with_private.clone(), only(note_tag()))]),
            drawers: BTreeMap::from([(a.clone(), DrawerReach::all_kinds(DrawerAccess::Read))]),
            ..DocScope::default()
        })
        .await;
    fixture
        .assert_denied(drawer_and_document, private_in_a())
        .await;

    let split = fixture
        .drawers([(a, only(note_tag())), (b, only(private_tag()))])
        .await;
    fixture
        .assert_denied(
            split,
            and([in_drawer(b, DrawerAccess::Read), private_in_a()]),
        )
        .await;

    // A `Leave` for a document that moved to `drawer_b` would say it had carried the kind.
    let all_and_notes = fixture
        .drawers([(a, DatumKinds::All), (b, only(note_tag()))])
        .await;
    fixture.assert_denied(all_and_notes, private_in_a()).await;
    fixture.node.stop().await;
}
