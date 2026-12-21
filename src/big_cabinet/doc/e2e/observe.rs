//! `PollDatums` doc-scoped reads over the ungated `datum_set` projection: replay current state,
//! then hold for membership and version changes (ADR 009 §6, ADR 025).

use super::*;
use crate::test_poll::Poller;
use big_cabinet_core::doc::DatumEvent;
use big_cabinet_core::doc::PollDatums;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;

#[tokio::test]
async fn doc_poll_replays_then_reports_versions_and_removal() {
    let node = Node::boot().await;
    let alice = node.writer("alice").await;
    let created = node
        .create(&alice, "create", [(key("main"), note("hello"))])
        .await
        .unwrap();
    let document = created.doc_id.clone();
    let capability = node
        .capability(
            &alice,
            DocScope {
                read: DocScope::read_all([document.clone()]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let mut poll = Poller::doc(node.client(), capability, document.clone());
    let (doc_id, datum_key, datum) = poll.next_datum().await;
    assert_eq!(doc_id, document);
    assert_eq!(datum_key, key("main"));
    let ObservedDatum::Present { version, .. } = &datum else {
        panic!("expected a present replay entry, got {datum:?}");
    };
    assert!(version.clock > 0);
    let first_clock = version.clock;

    node.write(
        &alice,
        &document,
        WriteMode::AtCurrent,
        [(key("main"), note("changed"))],
        [],
    )
    .await
    .unwrap();
    let mut clock = first_clock;
    while clock <= first_clock {
        let (_, _, datum) = poll.next_datum().await;
        if let ObservedDatum::Present { version, .. } = &datum {
            clock = version.clock;
        }
    }

    node.write(&alice, &document, WriteMode::AtCurrent, [], [key("main")])
        .await
        .unwrap();
    loop {
        let (_, _, datum) = poll.next_datum().await;
        if matches!(datum, ObservedDatum::Removed { .. }) {
            break;
        }
    }
    drop(poll);
    node.stop().await;
}

#[tokio::test]
async fn a_scoped_caller_needs_an_anchor_that_reaches_the_document() {
    let node = Node::boot().await;
    let alice = node.writer("alice").await;
    let mallory = node.writer("mallory").await;
    let created = node
        .create(&alice, "create", [(key("main"), note("secret"))])
        .await
        .unwrap();

    let own = node
        .create(&mallory, "mallory-create", [(key("main"), note("mine"))])
        .await
        .unwrap();
    let capability = node
        .capability(
            &mallory,
            DocScope {
                read: DocScope::read_all([own.doc_id.clone()]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();

    // An `IsDoc` anchor re-authorizes the named document, so a doc the caller cannot read is
    // refused before any page is read.
    let refused = Poller::doc(node.client(), capability, created.doc_id.clone())
        .page(0)
        .await;
    assert!(
        matches!(refused, Err(ClientError::Method(DocsError::Denied))),
        "{refused:?}"
    );

    // A tag predicate names no resource, so a scoped caller cannot use it: it would enumerate
    // documents the capability does not bound.
    let refused = Poller::tag(
        node.client(),
        capability,
        big_cabinet_core::DatumTag::new(NOTE).unwrap(),
    )
    .page(0)
    .await;
    assert!(
        matches!(refused, Err(ClientError::Method(DocsError::Denied))),
        "{refused:?}"
    );

    // The document the caller does read replays its own state and nothing of Alice's.
    let mut own_poll = Poller::doc(node.client(), capability, own.doc_id.clone());
    let (doc_id, _, datum) = own_poll.next_datum().await;
    assert_eq!(doc_id, own.doc_id);
    assert!(matches!(datum, ObservedDatum::Present { .. }), "{datum:?}");
    drop(own_poll);
    node.stop().await;
}

#[tokio::test]
async fn a_sole_doc_poll_is_not_woken_by_writes_to_other_documents() {
    let node = Node::boot().await;
    let alice = node.writer("alice").await;
    let watched = node
        .create(&alice, "watched", [(key("main"), note("one"))])
        .await
        .unwrap()
        .doc_id;
    let other = node
        .create(&alice, "other", [(key("main"), note("elsewhere"))])
        .await
        .unwrap()
        .doc_id;
    // The capability reads both documents, so any leak is the predicate's filtering and not
    // the capability's reach.
    let capability = node
        .capability(
            &alice,
            DocScope {
                read: DocScope::read_all([watched.clone(), other.clone()]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    // `IsDoc` alone would hide a leak, because `matching_docs` rejects the other document
    // anyway. Adding a tag clause makes every note write a predicate fact, which without the
    // `sole_doc` filter marks the other document as moved and answers it with a `leave`.
    let mut poll = Poller::new(
        node.client(),
        PollDatums {
            capability,
            predicate: Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: watched.clone(),
                    },
                    Predicate::HasTag {
                        tag: big_cabinet_core::DatumTag::new(NOTE).unwrap(),
                    },
                ],
            },
            datums: DatumSelection::All,
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    );
    // The replay is the watched document alone. The index settles a write after the call returns, so the
    // first datum is waited for: a replay page taken at once could be empty, and the watched document's
    // first row would then land in the page the unrelated write is expected to leave quiet.
    let (first, _, _) = poll.next_datum().await;
    assert_eq!(first, watched);

    node.write(
        &alice,
        &other,
        WriteMode::AtCurrent,
        [(key("main"), note("changed elsewhere"))],
        [],
    )
    .await
    .unwrap();
    // A held poll over the other document's write returns empty once the hold expires, with
    // the cursor moved past the unrelated entry.
    let quiet = poll.page(500).await.unwrap();
    assert!(quiet.events.is_empty(), "{:?}", quiet.events);

    node.write(
        &alice,
        &watched,
        WriteMode::AtCurrent,
        [(key("main"), note("two"))],
        [],
    )
    .await
    .unwrap();
    let (doc_id, _, datum) = poll.next_datum().await;
    assert_eq!(doc_id, watched);
    assert!(matches!(datum, ObservedDatum::Present { .. }), "{datum:?}");
    drop(poll);
    node.stop().await;
}

/// The intxt waiting loop polls, handles the page and polls again with the `through` it was
/// given, so between two calls nothing is held open. A write that lands in that gap must be
/// delivered by the next call, exactly once.
#[tokio::test]
async fn a_poll_resumes_across_a_gap_between_calls() {
    let node = Node::boot().await;
    let alice = node.writer("alice").await;
    let document = node
        .create(&alice, "create", [(key("main"), note("hello"))])
        .await
        .unwrap()
        .doc_id;
    let capability = node
        .capability(
            &alice,
            DocScope {
                read: DocScope::read_all([document.clone()]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let mut poll = Poller::doc(node.client(), capability, document.clone());
    assert_eq!(poll.cursor(), 0);
    // The poll feed is a projection that catches up with writes asynchronously, so a zero-hold
    // poll right after `create` may answer caught up at cursor 0 before the first row is
    // projected. Hold until the created row has arrived, then until the feed is caught up.
    let mut seen_main = false;
    loop {
        let page = poll.page(5_000).await.unwrap();
        seen_main |= page.events.iter().any(|event| {
            matches!(event, DatumEvent::Datum { datum_key, .. } if datum_key == &key("main"))
        });
        if seen_main && page.caught_up {
            break;
        }
    }
    let through = poll.cursor();
    assert!(through > 0);

    // No poll is in flight: the write lands in the gap between two calls.
    node.write(
        &alice,
        &document,
        WriteMode::AtCurrent,
        [(key("second"), note("written in the gap"))],
        [],
    )
    .await
    .unwrap();

    // Resuming from `through` delivers the new row. The hold only bounds the wait if the
    // projection were slow; the page returns as soon as the row exists.
    let resumed = poll.page(5_000).await.unwrap();
    assert!(resumed.through > through, "{resumed:?}");
    let [
        DatumEvent::Datum {
            doc_id,
            datum_key,
            datum: ObservedDatum::Present { .. },
            ..
        },
    ] = resumed.events.as_slice()
    else {
        panic!("expected exactly the gap write, got {:?}", resumed.events);
    };
    assert_eq!(doc_id, &document);
    assert_eq!(datum_key, &key("second"));

    // Resuming from the new `through` redelivers nothing.
    let quiet = poll.page(300).await.unwrap();
    assert!(quiet.events.is_empty(), "{:?}", quiet.events);
    drop(poll);
    node.stop().await;
}

#[tokio::test]
async fn predicate_reach_is_checked_before_polling() {
    use crate::authority::Holder;
    use big_cabinet_core::DatumTag;
    use big_cabinet_core::doc::DatumKinds;
    use big_cabinet_core::doc::DrawerReach;
    use big_cabinet_core::drawer::DrawerAccess;
    use std::sync::Mutex;

    struct DrawerPolicy {
        inner: Arc<LedgerAccess>,
        listed: Mutex<BTreeMap<DocId, BTreeSet<DocId>>>,
    }

    impl DocAccess for DrawerPolicy {
        fn prove<'a>(
            &'a self,
            context: &'a RequestContext,
            holder: Holder,
            scope: &'a DocScope,
        ) -> AccessFuture<'a, Vec<CapId>> {
            let inner = Arc::clone(&self.inner);
            let known: BTreeSet<DocId> = self.listed.lock().unwrap().keys().cloned().collect();
            let all_known = scope.drawers.keys().all(|drawer| known.contains(drawer));
            let mut stripped = scope.clone();
            stripped.drawers.clear();
            Box::pin(async move {
                assert!(all_known, "test policy only knows drawer_a and drawer_b");
                if stripped.read.is_empty()
                    && stripped.write.is_empty()
                    && stripped.create.is_empty()
                {
                    return Ok(Vec::new());
                }
                inner.prove(context, holder, &stripped).await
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

        fn place<'a>(
            &'a self,
            context: &'a RequestContext,
            actor: Option<Uuid7>,
            document: &'a DocId,
            placement: &'a str,
        ) -> AccessFuture<'a, ()> {
            self.inner.place(context, actor, document, placement)
        }

        fn readable_in_drawer<'a>(
            &'a self,
            _context: &'a RequestContext,
            _holder: Holder,
            drawer_id: &'a DocId,
        ) -> AccessFuture<'a, Option<BTreeSet<DocId>>> {
            let docs = self.listed.lock().unwrap().get(drawer_id).cloned();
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
            let listed = self.listed.lock().unwrap().clone();
            Box::pin(async move {
                let mut reached = BTreeMap::new();
                for (drawer, access) in drawers {
                    let Some(members) = listed.get(drawer) else {
                        continue;
                    };
                    for doc in members {
                        if documents.is_some_and(|wanted| !wanted.contains(doc)) {
                            continue;
                        }
                        reached
                            .entry(doc.clone())
                            .and_modify(|held: &mut DrawerAccess| {
                                if *access > *held {
                                    *held = *access;
                                }
                            })
                            .or_insert(*access);
                    }
                }
                Ok(reached)
            })
        }
    }

    async fn set_listing(store: &DatumSetStore, drawer: &DocId, doc: &DocId, state: &str) {
        let sql = store.sql();
        crate::keyline_drawers::listing::sqlite::put_entry(
            sql,
            drawer.as_bytes().to_vec(),
            doc.as_bytes().to_vec(),
            doc.to_string(),
            "owned".to_owned(),
            state.to_owned(),
            vec![0; 32],
            None,
        )
        .await
        .unwrap();
        let mut tx = sql.begin_write().await.unwrap();
        store.listing_moved(&mut tx, [doc.clone()]).await.unwrap();
        tx.commit().await.unwrap();
        store.listing_committed();
    }

    let mut node = Node::boot().await;
    {
        use crate::keyline_drawers::listing::sqlite as listing;
        node.datum_set
            .sql()
            .apply_migrations(listing::MIGRATION_TABLE, listing::MIGRATIONS)
            .await
            .unwrap();
    }
    let alice = node.writer("alice").await;
    let note_tag = DatumTag::new(NOTE).unwrap();
    let private_tag = DatumTag::new(TEXT_NOTE).unwrap();
    let private_key: DatumKey = format!("{TEXT_NOTE}/main").parse().unwrap();
    let note_only = DatumKinds::Only(BTreeSet::from([note_tag.clone()]));
    let private_only = DatumKinds::Only(BTreeSet::from([private_tag.clone()]));

    let with_private = node
        .create(
            &alice,
            "with-private",
            [
                (key("main"), note("public")),
                (
                    private_key.clone(),
                    json!({"$type": TEXT_NOTE, "text": "secret"}),
                ),
            ],
        )
        .await
        .unwrap()
        .doc_id;
    let without_private = node
        .create(&alice, "without-private", [(key("main"), note("public"))])
        .await
        .unwrap()
        .doc_id;
    let other_doc = node
        .create(&alice, "other-doc", [(key("main"), note("other"))])
        .await
        .unwrap()
        .doc_id;

    let drawer_a = DocId::new([10; 32]);
    let drawer_b = DocId::new([11; 32]);
    node.crash_docs().await;
    let policy = Arc::new(DrawerPolicy {
        inner: Arc::clone(&node.access),
        listed: Mutex::new(BTreeMap::from([
            (
                drawer_a.clone(),
                BTreeSet::from([with_private.clone(), without_private.clone()]),
            ),
            (drawer_b.clone(), BTreeSet::from([other_doc.clone()])),
        ])),
    });
    node.start_with(Arc::<DrawerPolicy>::clone(&policy), None)
        .await
        .unwrap();

    set_listing(&node.datum_set, &drawer_a, &with_private, "listed").await;
    set_listing(&node.datum_set, &drawer_a, &without_private, "listed").await;
    set_listing(&node.datum_set, &drawer_b, &other_doc, "listed").await;

    // Wait for both documents' note rows to settle so any leak is evaluated against live state.
    let owner_cap = node
        .capability(
            &alice,
            DocScope {
                read: DocScope::read_all([with_private.clone(), without_private.clone()]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    for doc_id in [&with_private, &without_private] {
        let mut p = Poller::doc(node.client(), owner_cap, doc_id.clone());
        let (seen, _, _) = p.next_datum().await;
        assert_eq!(&seen, doc_id);
        drop(p);
    }

    let select_notes = DatumSelection::Of {
        tags: BTreeSet::from([note_tag.clone()]),
        keys: BTreeSet::new(),
    };
    let hive = &node.hive().hive;
    let by = node.hive().who;

    // 1. Named-document scope holding only NOTE: every predicate inspecting TEXT_NOTE or an
    // unauthorized/unbounded reference edge must return identical Denied regardless of whether the
    // private datum exists, and acquire no hive interest.
    let doc_cap = node
        .capability(
            &alice,
            DocScope {
                read: BTreeMap::from([
                    (with_private.clone(), note_only.clone()),
                    (without_private.clone(), note_only.clone()),
                ]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    for doc_id in [&with_private, &without_private] {
        for predicate in [
            Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: doc_id.clone(),
                    },
                    Predicate::HasTag {
                        tag: private_tag.clone(),
                    },
                ],
            },
            Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: doc_id.clone(),
                    },
                    Predicate::HasKey {
                        key: private_key.clone(),
                    },
                ],
            },
            Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: doc_id.clone(),
                    },
                    Predicate::Or {
                        clauses: vec![
                            Predicate::HasTag {
                                tag: note_tag.clone(),
                            },
                            Predicate::HasTag {
                                tag: private_tag.clone(),
                            },
                        ],
                    },
                ],
            },
            Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: doc_id.clone(),
                    },
                    Predicate::Not {
                        inner: Box::new(Predicate::HasTag {
                            tag: private_tag.clone(),
                        }),
                    },
                ],
            },
            Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: doc_id.clone(),
                    },
                    Predicate::HasReferenceTo {
                        target_tag: note_tag.clone(),
                        target_doc: Some(other_doc.clone()),
                    },
                ],
            },
            Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: doc_id.clone(),
                    },
                    Predicate::HasReferenceTo {
                        target_tag: note_tag.clone(),
                        target_doc: None,
                    },
                ],
            },
        ] {
            let before_interests = hive.interests(by).borrow().clone();
            let result = Poller::new(
                node.client(),
                PollDatums {
                    capability: doc_cap,
                    predicate: predicate.clone(),
                    datums: select_notes.clone(),
                    after: 0,
                    limit: 0,
                    hold_ms: 0,
                },
            )
            .page(0)
            .await;
            assert!(
                matches!(result, Err(ClientError::Method(DocsError::Denied))),
                "doc {doc_id} predicate {predicate:?}: got {result:?}"
            );
            assert_eq!(*hive.interests(by).borrow(), before_interests);
        }
    }

    // Origin narrowed to NOTE cannot evaluate HasReferenceTo even when target doc is authorized.
    let origin_narrow_cap = node
        .capability(
            &alice,
            DocScope {
                read: BTreeMap::from([
                    (with_private.clone(), note_only.clone()),
                    (other_doc.clone(), DatumKinds::All),
                ]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let refused = Poller::new(
        node.client(),
        PollDatums {
            capability: origin_narrow_cap,
            predicate: Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: with_private.clone(),
                    },
                    Predicate::HasReferenceTo {
                        target_tag: note_tag.clone(),
                        target_doc: Some(other_doc.clone()),
                    },
                ],
            },
            datums: select_notes.clone(),
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    )
    .page(0)
    .await;
    assert!(
        matches!(refused, Err(ClientError::Method(DocsError::Denied))),
        "narrow origin HasReferenceTo: {refused:?}"
    );

    // Full origin cannot evaluate HasReferenceTo when target doc lacks target_tag or is unbounded.
    let target_narrow_cap = node
        .capability(
            &alice,
            DocScope {
                read: BTreeMap::from([
                    (with_private.clone(), DatumKinds::All),
                    (other_doc.clone(), private_only.clone()),
                ]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    for target_doc in [Some(other_doc.clone()), None] {
        let refused = Poller::new(
            node.client(),
            PollDatums {
                capability: target_narrow_cap,
                predicate: Predicate::And {
                    clauses: vec![
                        Predicate::IsDoc {
                            doc_id: with_private.clone(),
                        },
                        Predicate::HasReferenceTo {
                            target_tag: note_tag.clone(),
                            target_doc: target_doc.clone(),
                        },
                    ],
                },
                datums: select_notes.clone(),
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
        .page(0)
        .await;
        assert!(
            matches!(refused, Err(ClientError::Method(DocsError::Denied))),
            "target {target_doc:?} HasReferenceTo: {refused:?}"
        );
    }

    // 2. Drawer-scoped caller holding only drawer_a at NOTE: reject forbidden nested drawer,
    // nested BelowRead, forbidden tag, and unanchored tag.
    let drawer_a_cap = node
        .capability(
            &alice,
            DocScope {
                drawers: BTreeMap::from([(
                    drawer_a.clone(),
                    DrawerReach {
                        access: DrawerAccess::Read,
                        read: note_only.clone(),
                        write: DatumKinds::Only(BTreeSet::new()),
                    },
                )]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    for predicate in [
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: drawer_a.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                Predicate::Or {
                    clauses: vec![
                        Predicate::HasTag {
                            tag: note_tag.clone(),
                        },
                        Predicate::InDrawer {
                            drawer_id: drawer_b.clone(),
                            transitive: false,
                            at_least: DrawerAccess::Read,
                        },
                    ],
                },
            ],
        },
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: drawer_a.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                Predicate::Not {
                    inner: Box::new(Predicate::InDrawer {
                        drawer_id: drawer_b.clone(),
                        transitive: false,
                        at_least: DrawerAccess::Read,
                    }),
                },
            ],
        },
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: drawer_a.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                Predicate::Not {
                    inner: Box::new(Predicate::InDrawer {
                        drawer_id: drawer_a.clone(),
                        transitive: false,
                        at_least: DrawerAccess::Relay,
                    }),
                },
            ],
        },
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: drawer_a.clone(),
                    transitive: false,
                    at_least: DrawerAccess::Read,
                },
                Predicate::HasTag {
                    tag: private_tag.clone(),
                },
            ],
        },
        Predicate::HasTag {
            tag: private_tag.clone(),
        },
    ] {
        let refused = Poller::new(
            node.client(),
            PollDatums {
                capability: drawer_a_cap,
                predicate: predicate.clone(),
                datums: select_notes.clone(),
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
        .page(0)
        .await;
        assert!(
            matches!(refused, Err(ClientError::Method(DocsError::Denied))),
            "drawer_a predicate {predicate:?}: got {refused:?}"
        );
    }

    // 3. Heterogeneous scope: drawer_a at All + direct narrow doc entry, or drawer_a at NOTE +
    // drawer_b at TEXT_NOTE, cannot prove TEXT_NOTE across the admitted domain.
    let heterogeneous_doc_cap = node
        .capability(
            &alice,
            DocScope {
                read: BTreeMap::from([(with_private.clone(), note_only.clone())]),
                drawers: BTreeMap::from([(
                    drawer_a.clone(),
                    DrawerReach::all_kinds(DrawerAccess::Read),
                )]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let heterogeneous_drawer_cap = node
        .capability(
            &alice,
            DocScope {
                drawers: BTreeMap::from([
                    (
                        drawer_a.clone(),
                        DrawerReach {
                            access: DrawerAccess::Read,
                            read: note_only.clone(),
                            write: DatumKinds::Only(BTreeSet::new()),
                        },
                    ),
                    (
                        drawer_b.clone(),
                        DrawerReach {
                            access: DrawerAccess::Read,
                            read: private_only.clone(),
                            write: DatumKinds::Only(BTreeSet::new()),
                        },
                    ),
                ]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let mixed_all_drawer_cap = node
        .capability(
            &alice,
            DocScope {
                drawers: BTreeMap::from([
                    (
                        drawer_a.clone(),
                        DrawerReach::all_kinds(DrawerAccess::Read),
                    ),
                    (
                        drawer_b.clone(),
                        DrawerReach {
                            access: DrawerAccess::Read,
                            read: note_only.clone(),
                            write: DatumKinds::Only(BTreeSet::new()),
                        },
                    ),
                ]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    for (label, cap, predicate) in [
        (
            "heterogeneous doc+drawer",
            heterogeneous_doc_cap,
            Predicate::And {
                clauses: vec![
                    Predicate::InDrawer {
                        drawer_id: drawer_a.clone(),
                        transitive: false,
                        at_least: DrawerAccess::Read,
                    },
                    Predicate::HasTag {
                        tag: private_tag.clone(),
                    },
                ],
            },
        ),
        (
            "heterogeneous two drawers",
            heterogeneous_drawer_cap,
            Predicate::And {
                clauses: vec![
                    Predicate::InDrawer {
                        drawer_id: drawer_a.clone(),
                        transitive: false,
                        at_least: DrawerAccess::Read,
                    },
                    Predicate::InDrawer {
                        drawer_id: drawer_b.clone(),
                        transitive: false,
                        at_least: DrawerAccess::Read,
                    },
                    Predicate::HasTag {
                        tag: private_tag.clone(),
                    },
                ],
            },
        ),
        (
            "drawer_a All with drawer_b NOTE only (Leave oracle)",
            mixed_all_drawer_cap,
            Predicate::And {
                clauses: vec![
                    Predicate::InDrawer {
                        drawer_id: drawer_a.clone(),
                        transitive: false,
                        at_least: DrawerAccess::Read,
                    },
                    Predicate::HasTag {
                        tag: private_tag.clone(),
                    },
                ],
            },
        ),
    ] {
        let refused = Poller::new(
            node.client(),
            PollDatums {
                capability: cap,
                predicate,
                datums: select_notes.clone(),
                after: 0,
                limit: 0,
                hold_ms: 0,
            },
        )
        .page(0)
        .await;
        assert!(
            matches!(refused, Err(ClientError::Method(DocsError::Denied))),
            "{label}: got {refused:?}"
        );
    }

    // 4. Positive controls: permitted HasTag, authorized two-end HasReferenceTo, and scoped
    // InDrawer replay + Leave on delisting.
    let mut allowed_doc_poll = Poller::new(
        node.client(),
        PollDatums {
            capability: doc_cap,
            predicate: Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: with_private.clone(),
                    },
                    Predicate::HasTag {
                        tag: note_tag.clone(),
                    },
                ],
            },
            datums: select_notes.clone(),
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    );
    let (seen, seen_key, seen_datum) = allowed_doc_poll.next_datum().await;
    assert_eq!(seen, with_private);
    assert_eq!(seen_key, key("main"));
    assert!(matches!(seen_datum, ObservedDatum::Present { .. }));
    drop(allowed_doc_poll);

    let both_ends_cap = node
        .capability(
            &alice,
            DocScope {
                read: BTreeMap::from([
                    (with_private.clone(), DatumKinds::All),
                    (other_doc.clone(), note_only.clone()),
                ]),
                ..DocScope::default()
            },
        )
        .await
        .unwrap();
    let ref_page = Poller::new(
        node.client(),
        PollDatums {
            capability: both_ends_cap,
            predicate: Predicate::And {
                clauses: vec![
                    Predicate::IsDoc {
                        doc_id: with_private.clone(),
                    },
                    Predicate::HasReferenceTo {
                        target_tag: note_tag.clone(),
                        target_doc: Some(other_doc.clone()),
                    },
                ],
            },
            datums: select_notes.clone(),
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    )
    .page(0)
    .await
    .unwrap();
    assert!(ref_page.caught_up);
    assert!(
        ref_page
            .events
            .iter()
            .all(|event| !matches!(event, DatumEvent::Datum { .. })),
        "unexpected matching datum for non-existent reference edge: {:?}",
        ref_page.events
    );

    let mut drawer_poll = Poller::new(
        node.client(),
        PollDatums {
            capability: drawer_a_cap,
            predicate: Predicate::InDrawer {
                drawer_id: drawer_a.clone(),
                transitive: false,
                at_least: DrawerAccess::Read,
            },
            datums: select_notes,
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    );
    let mut replayed = BTreeSet::new();
    let mut after_replay = false;
    while !after_replay || replayed.len() < 2 {
        let page = drawer_poll.page(5_000).await.unwrap();
        for event in page.events {
            if let DatumEvent::Datum {
                doc_id,
                datum: ObservedDatum::Present { .. },
                ..
            } = event
            {
                replayed.insert(doc_id);
            }
        }
        after_replay |= page.caught_up;
    }
    assert_eq!(
        replayed,
        BTreeSet::from([with_private.clone(), without_private.clone()])
    );

    // Delisting from drawer_a emits Leave for the scoped drawer poll.
    policy
        .listed
        .lock()
        .unwrap()
        .get_mut(&drawer_a)
        .unwrap()
        .remove(&without_private);
    set_listing(&node.datum_set, &drawer_a, &without_private, "delisted").await;
    let mut left = false;
    while !left {
        let page = drawer_poll.page(5_000).await.unwrap();
        left = page.events.iter().any(|event| {
            matches!(event, DatumEvent::Leave { doc_id, .. } if doc_id == &without_private)
        });
    }
    drop(drawer_poll);
    node.stop().await;
}
