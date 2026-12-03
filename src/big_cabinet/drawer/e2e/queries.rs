//! Drawer-scoped datum queries, reference queries, observation, and discovery of synced-in drawers.

use super::*;

/// The document's current heads, read as `actor` without verifying any datum.
async fn heads(node: &Node, actor: &OpenedActor, doc_id: &DocId) -> Vec<ChangeHash> {
    let capability = node
        .mint_doc(
            actor,
            DocScope {
                read: DocScope::read_all([doc_id.clone()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    node.docs()
        .call(
            RequestContext::root(),
            ReadDatums {
                capability,
                doc_id: doc_id.clone(),
                at: At::Current,
                datums: Some(BTreeSet::new()),
                optimistic: false,
            },
        )
        .await
        .unwrap()
        .heads
}

/// Wait until the `datum_set` index carries the note of `doc_id` at the document's current
/// heads: not merely some row for the document, but the row for the state the test wrote.
async fn wait_for_datum_set(node: &Node, actor: &OpenedActor, doc_id: &DocId) {
    let heads = heads(node, actor, doc_id).await;
    let note_key = note("").0;
    node.wait_indexed(NOTE, |route, membership| {
        route.doc_id == *doc_id
            && route.datum_key == note_key
            && matches!(membership, DatumMembership::Present { doc_heads, .. } if *doc_heads == heads)
    })
    .await;
}

/// Wait until the reference index records exactly `targets` out of the note of `doc_id`, each at
/// the `/link` position: a stale edge set, or one still being rewritten, does not match. The edges
/// settle in the same datum-set transaction as the entries, so its settle counter wakes the check.
async fn wait_for_datum_ref(node: &Node, doc_id: &DocId, targets: &[&DocId]) {
    let note_key = note("").0;
    let expected: BTreeSet<(String, DatumRoute)> = targets
        .iter()
        .map(|target| {
            (
                "/link".to_owned(),
                DatumRoute {
                    doc_id: (*target).clone(),
                    datum_key: note_key.clone(),
                },
            )
        })
        .collect();
    let mut settled = node.datum_set.subscribe_settled();
    loop {
        let edges: BTreeSet<(String, DatumRoute)> = node
            .datum_ref
            .query(DatumRefQuery::OriginDoc(doc_id.clone()))
            .await
            .unwrap()
            .into_iter()
            .map(|edge| (edge.path, edge.target))
            .collect();
        if edges == expected {
            return;
        }
        settled.changed().await.unwrap();
    }
}

/// Consume a poll until a present row of `expected` arrives, which is how a move-in shows.
/// Events about other documents (the opening replay, or a concurrent change) are skipped.
async fn next_enter(poll: &mut crate::test_poll::Poller, expected: &DocId) {
    loop {
        match poll
            .next()
            .await
            .unwrap()
            .expect("the poll ended before the expected enter")
        {
            DatumEvent::Datum {
                doc_id,
                datum: ObservedDatum::Present { .. },
                ..
            } if doc_id == *expected => return,
            _ => {}
        }
    }
}

/// Consume a poll until `expected` leaves the predicate.
async fn next_leave(poll: &mut crate::test_poll::Poller, expected: &DocId) {
    loop {
        match poll
            .next()
            .await
            .unwrap()
            .expect("the poll ended before the expected leave")
        {
            DatumEvent::Leave { doc_id, .. } if doc_id == *expected => return,
            _ => {}
        }
    }
}

/// Alice's containment layout the scoped-query tests read through. `parent` holds `doc_direct`
/// and `doc_relay_entry` (entered at `Relay`), and links `child_read` (holding
/// `doc_in_child_read`) at `Read` and `child_relay` (holding `doc_in_child_relay`) at `Relay`;
/// `other` holds `doc_relay_entry` and `doc_outside`. Bob holds `Read` on `parent` and on
/// `other`, so he reads `doc_outside` and `doc_relay_entry` through `other` but NOT through
/// `parent`; Carol holds only `Relay` on `parent`.
struct Containment {
    node: Node,
    alice: OpenedActor,
    bob: OpenedActor,
    carol: OpenedActor,
    parent: DrawerId,
    other: DrawerId,
    doc_direct: DocId,
    doc_relay_entry: DocId,
    doc_in_child_read: DocId,
    doc_outside: DocId,
    note_key: DatumKey,
    note_tag: DatumTag,
}

impl Containment {
    /// Build the layout and wait until both indexes carry every doc's note at its current heads.
    async fn boot() -> Self {
        let node = Node::boot().await;
        let alice = node.creator("alice").await;
        let bob = node.actor("bob").await;
        let carol = node.actor("carol").await;

        let parent = node.collection(&alice, "parent").await;
        let child_read = node.collection(&alice, "child-read").await;
        let child_relay = node.collection(&alice, "child-relay").await;
        let other = node.collection(&alice, "other").await;

        let doc_direct = node.create_doc(&alice, &parent, "direct").await.unwrap();
        let doc_relay_entry = node
            .create_doc(&alice, &other, "relay-entry")
            .await
            .unwrap();
        let doc_in_child_read = node
            .create_doc(&alice, &child_read, "in-child-read")
            .await
            .unwrap();
        let doc_in_child_relay = node
            .create_doc(&alice, &child_relay, "in-child-relay")
            .await
            .unwrap();
        let doc_outside = node.create_doc(&alice, &other, "outside").await.unwrap();

        // Link `doc_direct -> doc_in_child_read` and `doc_outside -> doc_direct` so `datum_ref`
        // records both an in-drawer edge and an incoming edge from outside `parent`.
        let link = async |origin: &DocId, text: &str, target: &DocId| {
            let (note_key, linking) = note_linking(text, target);
            node.docs()
                .call(
                    RequestContext::root(),
                    WriteDatums {
                        capability: node
                            .mint_doc(
                                &alice,
                                DocScope {
                                    write: std::collections::BTreeMap::from([(
                                        origin.clone(),
                                        big_cabinet_core::doc::DatumKinds::All,
                                    )]),
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap(),
                        command: None,
                        doc_id: origin.clone(),
                        mode: WriteMode::AtCurrent,
                        set: BTreeMap::from([(note_key, linking)]),
                        remove: BTreeSet::new(),
                    },
                )
                .await
                .unwrap();
        };
        link(&doc_direct, "points to child", &doc_in_child_read).await;
        link(&doc_outside, "outside points to direct", &doc_direct).await;

        for doc in [
            &doc_direct,
            &doc_relay_entry,
            &doc_in_child_read,
            &doc_in_child_relay,
            &doc_outside,
        ] {
            wait_for_datum_set(&node, &alice, doc).await;
        }
        wait_for_datum_ref(&node, &doc_direct, &[&doc_in_child_read]).await;
        wait_for_datum_ref(&node, &doc_outside, &[&doc_direct]).await;

        node.add_doc(
            &alice,
            "add-relay-doc",
            &parent,
            &doc_relay_entry,
            Access::Relay,
        )
        .await
        .unwrap();
        for (child, access, name) in [
            (&child_read, Access::Read, "link-child-read"),
            (&child_relay, Access::Relay, "link-child-relay"),
        ] {
            node.drawers()
                .call(
                    RequestContext::root(),
                    AddChild {
                        capability: node
                            .drawer_capability(&alice, &[&parent, child])
                            .await
                            .unwrap(),
                        command: command(name),
                        parent_id: parent.clone(),
                        child_id: child.clone(),
                        access,
                    },
                )
                .await
                .unwrap();
        }

        node.grant(&alice, &parent, &bob, Access::Read).await;
        node.grant(&alice, &other, &bob, Access::Read).await;
        node.grant(&alice, &parent, &carol, Access::Relay).await;

        Self {
            node,
            alice,
            bob,
            carol,
            parent,
            other,
            doc_direct,
            doc_relay_entry,
            doc_in_child_read,
            doc_outside,
            note_key: note("").0,
            note_tag: DatumTag::new(NOTE).unwrap(),
        }
    }

    async fn capability(&self, actor: &OpenedActor, scope: DocScope) -> CapId {
        self.node.mint_doc(actor, scope).await.unwrap()
    }

    /// A doc-scope capability over `parent` alone at `access`.
    async fn parent_capability(&self, actor: &OpenedActor, access: Access) -> CapId {
        self.capability(
            actor,
            DocScope {
                drawers: [(
                    self.parent.clone(),
                    big_cabinet_core::doc::DrawerReach::all_kinds(access),
                )]
                .into(),
                ..Default::default()
            },
        )
        .await
    }

    /// Bob's doc-scope capability over both drawers he was granted.
    async fn bob_both_drawers(&self) -> CapId {
        self.capability(
            &self.bob,
            DocScope {
                drawers: [
                    (
                        self.parent.clone(),
                        big_cabinet_core::doc::DrawerReach::all_kinds(Access::Read),
                    ),
                    (
                        self.other.clone(),
                        big_cabinet_core::doc::DrawerReach::all_kinds(Access::Read),
                    ),
                ]
                .into(),
                ..Default::default()
            },
        )
        .await
    }

    /// The `/link` edge from the note of `origin` to the note of `target`.
    fn note_edge(&self, origin: &DocId, target: &DocId) -> QueriedDatumRef {
        QueriedDatumRef {
            origin_doc_id: origin.clone(),
            origin_datum_key: self.note_key.clone(),
            path: "/link".to_owned(),
            target_doc_id: target.clone(),
            target_datum_key: self.note_key.clone(),
            ref_heads: Vec::new(),
        }
    }

    fn backlinks_to(&self, doc_id: &DocId) -> DatumRefSelector {
        DatumRefSelector::Target {
            doc_id: doc_id.clone(),
            datum_key: None,
        }
    }
}

#[tokio::test]
async fn relay_holder_lists_drawer_docs_but_is_denied_drawer_scoped_datum_queries() {
    let fx = Containment::boot().await;

    // Carol holds only `Relay` on `parent`: she can `ListDocs`, but `PollDatums` and
    // `QueryDatumRefs` on `parent` are refused (`Denied`). The `InDrawer` anchor itself is
    // below the `Read` a datum delivery needs, so the predicate cannot even be admitted.
    assert_eq!(
        fx.node
            .list_docs(&fx.carol, &fx.parent, 0, None)
            .await
            .unwrap()
            .len(),
        4
    );
    let carol_query = crate::test_poll::query(
        fx.node.docs(),
        fx.parent_capability(&fx.carol, Access::Relay).await,
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: fx.parent.clone(),
                    transitive: true,
                    at_least: Access::Read,
                },
                Predicate::HasTag {
                    tag: fx.note_tag.clone(),
                },
            ],
        },
        DatumSelection::Of {
            tags: [fx.note_tag.clone()].into(),
            keys: BTreeSet::new(),
        },
    )
    .await;
    assert_eq!(
        carol_query.unwrap_err(),
        ClientError::Method(DocsError::Denied)
    );

    fx.node.stop().await;
}

#[tokio::test]
async fn drawer_scoped_datum_queries_obey_containment_and_attenuation() {
    let fx = Containment::boot().await;

    // Bob's drawer-scoped query on `parent` returns ONLY `doc_direct` and `doc_in_child_read`:
    // `doc_relay_entry` and `doc_in_child_relay` are attenuated to `Relay` in `parent`, and
    // `doc_outside` is not in `parent` even though Bob can read it via `other`.
    let note_selection = DatumSelection::Of {
        tags: [fx.note_tag.clone()].into(),
        keys: BTreeSet::new(),
    };
    let bob_in_parent: BTreeSet<DocId> = crate::test_poll::query(
        fx.node.docs(),
        fx.parent_capability(&fx.bob, Access::Read).await,
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: fx.parent.clone(),
                    transitive: true,
                    at_least: Access::Read,
                },
                Predicate::HasTag {
                    tag: fx.note_tag.clone(),
                },
            ],
        },
        note_selection.clone(),
    )
    .await
    .unwrap()
    .into_keys()
    .collect();
    assert_eq!(
        bob_in_parent,
        BTreeSet::from([fx.doc_direct.clone(), fx.doc_in_child_read.clone()])
    );

    // An unanchored tag predicate has no resource to authorize it, so a scoped caller may not make
    // one: it would enumerate every document carrying the tag on the node.
    let bob_unscoped = crate::test_poll::query(
        fx.node.docs(),
        fx.bob_both_drawers().await,
        Predicate::HasTag {
            tag: fx.note_tag.clone(),
        },
        note_selection.clone(),
    )
    .await;
    assert_eq!(
        bob_unscoped.unwrap_err(),
        ClientError::Method(DocsError::Denied)
    );

    // Through `other`, Bob reaches `doc_outside` and `doc_relay_entry`: the attenuation of
    // `doc_relay_entry` in `parent` does not weaken its separate route through `other`.
    let bob_in_other: BTreeSet<DocId> = crate::test_poll::query(
        fx.node.docs(),
        fx.bob_both_drawers().await,
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: fx.other.clone(),
                    transitive: true,
                    at_least: Access::Read,
                },
                Predicate::HasTag {
                    tag: fx.note_tag.clone(),
                },
            ],
        },
        note_selection.clone(),
    )
    .await
    .unwrap()
    .into_keys()
    .collect();
    assert_eq!(
        bob_in_other,
        BTreeSet::from([fx.doc_outside.clone(), fx.doc_relay_entry.clone()])
    );

    // Opening replay is a poll from zero, so it delivers the same documents the current-state
    // query folded out for the same anchored predicate.
    let mut poll = crate::test_poll::Poller::new(
        fx.node.docs(),
        PollDatums {
            capability: fx.parent_capability(&fx.bob, Access::Read).await,
            predicate: Predicate::And {
                clauses: vec![
                    Predicate::InDrawer {
                        drawer_id: fx.parent.clone(),
                        transitive: true,
                        at_least: Access::Read,
                    },
                    Predicate::HasTag {
                        tag: fx.note_tag.clone(),
                    },
                ],
            },
            datums: note_selection,
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    );
    let mut observed = BTreeSet::new();
    loop {
        let page = poll.page(0).await.unwrap();
        for event in page.events {
            if let DatumEvent::Datum { doc_id, datum, .. } = event {
                assert!(matches!(datum, ObservedDatum::Present { .. }));
                observed.insert(doc_id);
            }
        }
        if page.caught_up {
            break;
        }
    }
    assert_eq!(observed, bob_in_parent);

    fx.node.stop().await;
}

#[tokio::test]
async fn anchored_queries_are_narrowed_to_the_capability_scope() {
    let fx = Containment::boot().await;

    // A capability over `parent` alone narrows a key query to the docs `parent` reaches at
    // `Read`, and hides the backlink from `doc_outside`.
    let parent_only = fx.parent_capability(&fx.bob, Access::Read).await;
    let narrowed_records = crate::test_poll::query(
        fx.node.docs(),
        parent_only,
        Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: fx.parent.clone(),
                    transitive: true,
                    at_least: Access::Read,
                },
                Predicate::HasKey {
                    key: fx.note_key.clone(),
                },
            ],
        },
        DatumSelection::Of {
            tags: BTreeSet::new(),
            keys: [fx.note_key.clone()].into(),
        },
    )
    .await
    .unwrap();
    // The query returns the matching set; result order is not part of the contract.
    let expected_docs = BTreeSet::from([fx.doc_direct.clone(), fx.doc_in_child_read.clone()]);
    assert_eq!(
        narrowed_records.into_keys().collect::<BTreeSet<_>>(),
        expected_docs
    );
    assert!(
        fx.node
            .docs()
            .call(
                RequestContext::root(),
                QueryDatumRefs {
                    capability: parent_only,
                    drawer_id: None,
                    selector: fx.backlinks_to(&fx.doc_direct),
                },
            )
            .await
            .unwrap()
            .refs
            .is_empty()
    );

    // A capability reading only `doc_outside` sees that doc's outgoing edge, but may not ask
    // for the backlinks of `doc_direct`, a doc it cannot read.
    let origin_only = fx
        .capability(
            &fx.bob,
            DocScope {
                read: DocScope::read_all([fx.doc_outside.clone()]),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(
        fx.node
            .docs()
            .call(
                RequestContext::root(),
                QueryDatumRefs {
                    capability: origin_only,
                    drawer_id: None,
                    selector: DatumRefSelector::Origin {
                        doc_id: fx.doc_outside.clone(),
                        datum_key: None,
                    },
                },
            )
            .await
            .unwrap()
            .refs,
        vec![fx.note_edge(&fx.doc_outside, &fx.doc_direct)],
    );
    assert_eq!(
        fx.node
            .docs()
            .call(
                RequestContext::root(),
                QueryDatumRefs {
                    capability: origin_only,
                    drawer_id: None,
                    selector: fx.backlinks_to(&fx.doc_direct),
                },
            )
            .await
            .unwrap_err(),
        ClientError::Method(DocsError::Denied),
    );

    fx.node.stop().await;
}

#[tokio::test]
async fn reference_queries_do_not_leak_backlinks_from_unreachable_origins() {
    let fx = Containment::boot().await;

    // Drawer-scoped `QueryDatumRefs` on `parent` for incoming edges to `doc_direct` omits the edge
    // from `doc_outside` (because `doc_outside` is not in `parent`), while unscoped
    // `QueryDatumRefs` for Bob includes it (because Bob can read `doc_outside`), and unscoped for
    // an actor who cannot read `other` omits it (no backlink leak from unreadable origin docs).
    let dave = fx.node.actor("dave").await;
    fx.node
        .grant(&fx.alice, &fx.parent, &dave, Access::Read)
        .await;

    let scoped_backlinks = fx
        .node
        .docs()
        .call(
            RequestContext::root(),
            QueryDatumRefs {
                capability: fx.parent_capability(&fx.bob, Access::Read).await,
                drawer_id: Some(fx.parent.clone()),
                selector: fx.backlinks_to(&fx.doc_direct),
            },
        )
        .await
        .unwrap();
    assert!(scoped_backlinks.refs.is_empty());

    let dave_unscoped_backlinks = fx
        .node
        .docs()
        .call(
            RequestContext::root(),
            QueryDatumRefs {
                capability: fx.parent_capability(&dave, Access::Read).await,
                drawer_id: None,
                selector: fx.backlinks_to(&fx.doc_direct),
            },
        )
        .await
        .unwrap();
    assert!(dave_unscoped_backlinks.refs.is_empty());

    let bob_unscoped_backlinks = fx
        .node
        .docs()
        .call(
            RequestContext::root(),
            QueryDatumRefs {
                capability: fx.bob_both_drawers().await,
                drawer_id: None,
                selector: fx.backlinks_to(&fx.doc_direct),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        bob_unscoped_backlinks.refs,
        vec![fx.note_edge(&fx.doc_outside, &fx.doc_direct)]
    );

    // Outgoing edges stay visible inside the drawer: `doc_direct -> doc_in_child_read` is
    // `parent`-internal.
    let scoped_outgoing = fx
        .node
        .docs()
        .call(
            RequestContext::root(),
            QueryDatumRefs {
                capability: fx.parent_capability(&dave, Access::Read).await,
                drawer_id: Some(fx.parent.clone()),
                selector: DatumRefSelector::Origin {
                    doc_id: fx.doc_direct.clone(),
                    datum_key: Some(fx.note_key.clone()),
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(
        scoped_outgoing.refs,
        vec![fx.note_edge(&fx.doc_direct, &fx.doc_in_child_read)]
    );

    fx.node.stop().await;
}

#[tokio::test]
async fn non_transitive_poll_includes_self_doc_children_but_not_child_drawer_docs() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let bob = node.actor("bob").await;
    let parent = node.collection(&alice, "poll-parent").await;
    let child = node.collection(&alice, "poll-child").await;
    let home = node.collection(&alice, "poll-home").await;
    let direct = node.create_doc(&alice, &parent, "direct").await.unwrap();
    let in_child = node.create_doc(&alice, &child, "in-child").await.unwrap();
    let self_doc = node.create_doc(&alice, &home, "self-doc").await.unwrap();
    for doc in [&direct, &in_child, &self_doc] {
        wait_for_datum_set(&node, &alice, doc).await;
    }
    node.drawers()
        .call(
            RequestContext::root(),
            CreateDrawer {
                capability: node.drawer_capability(&alice, &[&home]).await.unwrap(),
                command: command("declare self-doc"),
                layout: CreateLayout::SelfDoc {
                    doc_id: self_doc.clone(),
                },
            },
        )
        .await
        .unwrap();
    node.grant(&alice, &parent, &bob, Access::Read).await;
    for (doc_id, key) in [
        (&parent, doc_entry_key(&direct)),
        (&child, doc_entry_key(&in_child)),
        (&home, doc_entry_key(&self_doc)),
        (&self_doc, drawer_key()),
    ] {
        let expected_heads = heads(&node, &alice, doc_id).await;
        node.wait_indexed(key.tag().as_str(), |route, membership| {
            route.doc_id == *doc_id
                && route.datum_key == key
                && matches!(membership, DatumMembership::Present { doc_heads, .. } if *doc_heads == expected_heads)
        })
        .await;
    }

    // The ADR 026 §9 worker shape, with the harness note tag standing for its datum tags.
    let note_tag = DatumTag::new(NOTE).unwrap();
    let mut poll = crate::test_poll::Poller::new(
        node.docs(),
        PollDatums {
            capability: node
                .mint_doc(
                    &bob,
                    DocScope {
                        drawers: [(
                            parent.clone(),
                            big_cabinet_core::doc::DrawerReach::all_kinds(Access::Read),
                        )]
                        .into(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            predicate: Predicate::And {
                clauses: vec![
                    Predicate::InDrawer {
                        drawer_id: parent.clone(),
                        transitive: false,
                        at_least: Access::Read,
                    },
                    Predicate::HasTag {
                        tag: note_tag.clone(),
                    },
                ],
            },
            datums: DatumSelection::Of {
                tags: [note_tag].into(),
                keys: BTreeSet::new(),
            },
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    );
    let mut entered = BTreeSet::new();
    loop {
        let page = poll.page(0).await.unwrap();
        for event in page.events {
            if let DatumEvent::Datum { doc_id, .. } = event {
                entered.insert(doc_id);
            }
        }
        if page.caught_up {
            break;
        }
    }
    assert_eq!(entered, BTreeSet::from([direct.clone()]));

    // Linking a single-group child does not move its docs into a non-transitive poll:
    // neither an enter on link nor a spurious leave on unlink.
    node.drawers()
        .call(
            RequestContext::root(),
            AddChild {
                capability: node
                    .drawer_capability(&alice, &[&parent, &child])
                    .await
                    .unwrap(),
                command: command("link child"),
                parent_id: parent.clone(),
                child_id: child.clone(),
                access: Access::Read,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        poll.next().await.unwrap(),
        None,
        "grouped child link: parent {parent}, child {child}, direct {direct}, in-child {in_child}, self-doc {self_doc}",
    );
    // Linking a self-doc child moves exactly its doc in, and unlinking moves it out.
    node.drawers()
        .call(
            RequestContext::root(),
            AddChild {
                capability: node
                    .drawer_capability(&alice, &[&parent, &self_doc])
                    .await
                    .unwrap(),
                command: command("link self-doc"),
                parent_id: parent.clone(),
                child_id: self_doc.clone(),
                access: Access::Read,
            },
        )
        .await
        .unwrap();
    next_enter(&mut poll, &self_doc).await;
    node.drawers()
        .call(
            RequestContext::root(),
            RemoveChild {
                capability: node.drawer_capability(&alice, &[&parent]).await.unwrap(),
                command: command("unlink child"),
                parent_id: parent.clone(),
                child_id: child.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        poll.next().await.unwrap(),
        None,
        "grouped child unlink: parent {parent}, child {child}, direct {direct}, in-child {in_child}, self-doc {self_doc}",
    );
    node.drawers()
        .call(
            RequestContext::root(),
            RemoveChild {
                capability: node.drawer_capability(&alice, &[&parent]).await.unwrap(),
                command: command("unlink self-doc"),
                parent_id: parent.clone(),
                child_id: self_doc.clone(),
            },
        )
        .await
        .unwrap();
    next_leave(&mut poll, &self_doc).await;
    node.stop().await;
}

#[tokio::test]
async fn drawer_scoped_observation_replays_and_emits_live_membership_and_grant_changes() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let bob = node.actor("bob").await;

    let drawer = node.collection(&alice, "observed-drawer").await;
    let child = node.collection(&alice, "observed-child").await;
    let other = node.collection(&alice, "other-drawer").await;

    let doc_initial = node.create_doc(&alice, &drawer, "initial").await.unwrap();
    let doc_added_later = node
        .create_doc(&alice, &other, "added-later")
        .await
        .unwrap();
    let doc_in_child = node.create_doc(&alice, &child, "in-child").await.unwrap();
    for doc in [&doc_initial, &doc_added_later, &doc_in_child] {
        wait_for_datum_set(&node, &alice, doc).await;
    }

    node.grant(&alice, &drawer, &bob, Access::Read).await;
    let doc_scope = DocScope {
        drawers: [(
            drawer.clone(),
            big_cabinet_core::doc::DrawerReach::all_kinds(Access::Read),
        )]
        .into(),
        ..Default::default()
    };
    let note_tag = big_cabinet_core::DatumTag::new(NOTE).unwrap();
    let observation = PollDatums {
        capability: node.mint_doc(&bob, doc_scope.clone()).await.unwrap(),
        predicate: Predicate::And {
            clauses: vec![
                Predicate::InDrawer {
                    drawer_id: drawer.clone(),
                    transitive: true,
                    at_least: Access::Read,
                },
                Predicate::HasTag {
                    tag: note_tag.clone(),
                },
            ],
        },
        datums: DatumSelection::Of {
            tags: [note_tag].into(),
            keys: BTreeSet::new(),
        },
        after: 0,
        limit: 0,
        hold_ms: 0,
    };
    let mut poll = crate::test_poll::Poller::new(node.docs(), observation.clone());

    // 1. Opening replay delivers `doc_initial` and reaches `caughtUp`.
    let first_page = poll.page(0).await.unwrap();
    assert!(first_page.caught_up);
    let mut entered = BTreeSet::new();
    for event in first_page.events {
        if let DatumEvent::Datum { doc_id, datum, .. } = event {
            assert!(
                matches!(datum, ObservedDatum::Present { .. }),
                "the row for {doc_id:?} is not present"
            );
            entered.insert(doc_id);
        }
    }
    assert_eq!(entered, BTreeSet::from([doc_initial.clone()]));

    // 2. Adding an already-settled doc (`doc_added_later`) to `drawer` at `Read` enters it even
    //    though `doc_added_later` itself was not edited.
    node.add_doc(&alice, "add-later", &drawer, &doc_added_later, Access::Read)
        .await
        .unwrap();
    next_enter(&mut poll, &doc_added_later).await;

    // 3. Narrowing `doc_added_later` to `Relay` in `drawer` makes the `Read` predicate stop
    //    matching it, so the poll reports a `Leave`.
    node.add_doc(
        &alice,
        "narrow-later-to-relay",
        &drawer,
        &doc_added_later,
        Access::Relay,
    )
    .await
    .unwrap();
    next_leave(&mut poll, &doc_added_later).await;

    // 4. Widening `doc_added_later` back to `Read` re-enters it.
    node.add_doc(
        &alice,
        "widen-later-to-read",
        &drawer,
        &doc_added_later,
        Access::Read,
    )
    .await
    .unwrap();
    next_enter(&mut poll, &doc_added_later).await;

    // 5. Removing `doc_added_later` from `drawer` leaves it.
    node.remove_doc(&alice, "remove-later", &drawer, &doc_added_later)
        .await
        .unwrap();
    next_leave(&mut poll, &doc_added_later).await;

    // 6. Linking `child` at `Read` enters `doc_in_child`; unlinking `child` leaves it.
    node.drawers()
        .call(
            RequestContext::root(),
            AddChild {
                capability: node
                    .drawer_capability(&alice, &[&drawer, &child])
                    .await
                    .unwrap(),
                command: command("link-child"),
                parent_id: drawer.clone(),
                child_id: child.clone(),
                access: Access::Read,
            },
        )
        .await
        .unwrap();
    next_enter(&mut poll, &doc_in_child).await;
    node.drawers()
        .call(
            RequestContext::root(),
            RemoveChild {
                capability: node.drawer_capability(&alice, &[&drawer]).await.unwrap(),
                command: command("unlink-child"),
                parent_id: drawer.clone(),
                child_id: child.clone(),
            },
        )
        .await
        .unwrap();
    next_leave(&mut poll, &doc_in_child).await;

    // 7. Revoking `bob`'s drawer grant makes every later poll answer `Denied` without moving the
    //    cursor, and re-granting does not revive the withdrawn capability.
    node.drawers()
        .call(
            RequestContext::root(),
            RevokeDrawer {
                capability: node.drawer_capability(&alice, &[&drawer]).await.unwrap(),
                drawer_id: drawer.clone(),
                subject_id: bob.actor.actor_id,
            },
        )
        .await
        .unwrap();
    let cursor = poll.cursor();
    assert_eq!(
        poll.next().await,
        Err(ClientError::Method(DocsError::Denied))
    );
    assert_eq!(
        poll.cursor(),
        cursor,
        "a denied poll must not move the cursor"
    );
    assert_eq!(
        node.mint_doc(&bob, doc_scope.clone()).await.unwrap_err(),
        DocsError::Denied
    );
    node.grant(&alice, &drawer, &bob, Access::Read).await;
    let refused = crate::test_poll::Poller::new(node.docs(), observation.clone())
        .page(0)
        .await;
    assert!(
        matches!(refused, Err(ClientError::Method(DocsError::Denied))),
        "regrant must not revive the withdrawn capability"
    );
    let mut poll = crate::test_poll::Poller::new(
        node.docs(),
        PollDatums {
            capability: node.mint_doc(&bob, doc_scope).await.unwrap(),
            ..observation
        },
    );
    next_enter(&mut poll, &doc_initial).await;
    node.stop().await;
}

/// Pages from `poll` until a hold of 200 ms passes with nothing new, returning every event.
/// A write's rows land on the frontier asynchronously, so one page can miss the tail.
async fn drain(poll: &mut crate::test_poll::Poller) -> Vec<DatumEvent> {
    let mut events = Vec::new();
    loop {
        let page = poll.page(200).await.unwrap();
        if page.events.is_empty() {
            return events;
        }
        events.extend(page.events);
    }
}

/// ADR 025 section 7: a poll delivers plain rows, so a roster write costs the changed entries,
/// not the whole roster.
#[tokio::test]
async fn roster_write_polled_on_the_drawer_doc_delivers_only_the_changed_entry_rows() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let drawer = node.collection(&alice, "roster-rows").await;
    let mut docs = Vec::new();
    for name in ["a", "b", "c"] {
        let doc = node.create_doc(&alice, &drawer, name).await.unwrap();
        wait_for_datum_set(&node, &alice, &doc).await;
        docs.push(doc);
    }
    let mut poll = crate::test_poll::Poller::doc(
        node.docs(),
        node.mint_doc(
            &alice,
            DocScope {
                read: DocScope::read_all([drawer.clone()]),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        drawer.clone(),
    );
    let replay = drain(&mut poll).await;
    let roster_rows = replay.len();
    assert!(
        replay
            .iter()
            .all(|event| matches!(event, DatumEvent::Datum { doc_id, .. } if *doc_id == drawer)),
        "an `IsDoc(drawer)` poll only ever carries the drawer doc's rows: {replay:?}"
    );

    let added = node.create_doc(&alice, &drawer, "d").await.unwrap();
    let entry_slot = added.to_string();
    // The entry row reaches the frontier asynchronously, and `drain` stops at the first 200 ms of
    // silence: under load it returned before the row landed and saw an empty delta. Waiting for
    // the row makes the drain's quiet window only about the rows that follow it.
    node.wait_indexed(DrawerDocEntry::ID, |route, membership| {
        route.doc_id == drawer
            && std::str::from_utf8(route.datum_key.slot_bytes()).unwrap() == entry_slot
            && matches!(membership, DatumMembership::Present { .. })
    })
    .await;
    let delta = drain(&mut poll).await;
    let named: Vec<_> = delta
        .iter()
        .map(|event| match event {
            DatumEvent::Datum {
                doc_id, datum_key, ..
            } if *doc_id == drawer => datum_key.clone(),
            other => panic!("unexpected event {other:?}"),
        })
        .collect();
    assert!(
        named.iter().any(|key| {
            key.tag().as_str() == DrawerDocEntry::ID
                && std::str::from_utf8(key.slot_bytes()).unwrap() == entry_slot
        }),
        "the new doc's entry row is delivered: {named:?}"
    );
    assert!(
        delta.len() < roster_rows,
        "a roster write delivered {} rows, the whole roster is {roster_rows}",
        delta.len()
    );
    assert_eq!(
        delta.len(),
        named.iter().collect::<BTreeSet<_>>().len(),
        "no row is delivered twice"
    );
    node.stop().await;
}

/// ADR 025 section 7: move-ins deliver the doc's older selected rows at the move-in revision,
/// move-outs deliver `Leave`, and an unrelated write to a doc that already matches delivers only
/// the changed row.
#[tokio::test]
async fn move_in_delivers_older_rows_move_out_leaves_and_resume_does_not_redeliver() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let drawer = node.collection(&alice, "moves").await;
    let other = node.collection(&alice, "moves-source").await;
    let moving = node.create_doc(&alice, &other, "moving").await.unwrap();
    wait_for_datum_set(&node, &alice, &moving).await;
    // A second row, so a move-in has more than the note to deliver.
    let (note_key, _) = note("");
    let extra_key: DatumKey = format!("{NOTE}/extra").parse().unwrap();
    node.docs()
        .call(
            RequestContext::root(),
            WriteDatums {
                capability: node
                    .mint_doc(
                        &alice,
                        DocScope {
                            write: std::collections::BTreeMap::from([(
                                moving.clone(),
                                big_cabinet_core::doc::DatumKinds::All,
                            )]),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap(),
                command: None,
                doc_id: moving.clone(),
                mode: WriteMode::AtCurrent,
                set: BTreeMap::from([(extra_key.clone(), note("extra").1)]),
                remove: BTreeSet::new(),
            },
        )
        .await
        .unwrap();
    node.wait_indexed(NOTE, |route, membership| {
        route.doc_id == moving
            && route.datum_key == extra_key
            && matches!(membership, DatumMembership::Present { .. })
    })
    .await;
    let own_rows = crate::test_poll::query(
        node.docs(),
        node.mint_doc(
            &alice,
            DocScope {
                read: DocScope::read_all([moving.clone()]),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
        Predicate::IsDoc {
            doc_id: moving.clone(),
        },
        DatumSelection::All,
    )
    .await
    .unwrap()
    .remove(&moving)
    .unwrap();
    assert_eq!(
        own_rows.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([note_key.clone(), extra_key.clone()])
    );

    let mut poll = crate::test_poll::Poller::new(
        node.docs(),
        PollDatums {
            capability: node
                .mint_doc(
                    &alice,
                    DocScope {
                        drawers: [(
                            drawer.clone(),
                            big_cabinet_core::doc::DrawerReach::all_kinds(Access::Read),
                        )]
                        .into(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            predicate: Predicate::InDrawer {
                drawer_id: drawer.clone(),
                transitive: false,
                at_least: Access::Read,
            },
            datums: DatumSelection::All,
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    );
    assert!(drain(&mut poll).await.is_empty());
    let cursor = poll.cursor();

    // 1. The doc joins after `cursor`: both its rows, older than the join, arrive at the
    //    revision of the roster write that moved it in.
    node.add_doc(&alice, "move-in", &drawer, &moving, Access::Read)
        .await
        .unwrap();
    let moved_in = drain(&mut poll).await;
    let mut delivered = BTreeMap::new();
    let mut revisions = BTreeSet::new();
    for event in &moved_in {
        let DatumEvent::Datum {
            revision,
            doc_id,
            datum_key,
            datum,
        } = event
        else {
            panic!("a move-in delivers only rows: {event:?}");
        };
        assert_eq!(*doc_id, moving);
        revisions.insert(*revision);
        delivered.insert(datum_key.clone(), datum.clone());
    }
    assert_eq!(moved_in.len(), own_rows.len(), "{moved_in:?}");
    assert_eq!(delivered, own_rows);
    assert_eq!(revisions.len(), 1, "one move-in revision: {revisions:?}");
    assert!(revisions.into_iter().all(|revision| revision > cursor));

    // 2. An unrelated write to the doc that now matches delivers the changed row alone.
    node.write_note(&alice, &moving, "edited").await.unwrap();
    let edited = drain(&mut poll).await;
    assert!(
        matches!(
            edited.as_slice(),
            [DatumEvent::Datum { doc_id, datum_key, .. }]
                if *doc_id == moving && *datum_key == note_key
        ),
        "a resumed poll re-delivered unchanged rows: {edited:?}"
    );

    // 3. Removing the doc from the drawer is a move-out.
    node.remove_doc(&alice, "move-out", &drawer, &moving)
        .await
        .unwrap();
    let left = drain(&mut poll).await;
    assert!(
        matches!(left.as_slice(), [DatumEvent::Leave { doc_id, .. }] if *doc_id == moving),
        "{left:?}"
    );
    node.stop().await;
}

#[tokio::test]
async fn synced_in_drawer_docs_are_discovered_and_projected_without_polluting_known_list() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let bob = node.actor("bob").await;

    // Create a parent drawer, a child drawer, and a doc inside the child drawer, then wipe the
    // local SQLite drawer projection rows for `parent` and `child` to simulate those drawer docs
    // and their member doc having arrived via BigRepo sync without local `CreateDrawer` calls.
    let parent = node.collection(&alice, "synced-parent").await;
    let child = node.collection(&alice, "synced-child").await;
    let doc = node
        .create_doc(&alice, &child, "synced-payload")
        .await
        .unwrap();
    node.drawers()
        .call(
            RequestContext::root(),
            AddChild {
                capability: node
                    .drawer_capability(&alice, &[&parent, &child])
                    .await
                    .unwrap(),
                command: command("link-synced-child"),
                parent_id: parent.clone(),
                child_id: child.clone(),
                access: Access::Read,
            },
        )
        .await
        .unwrap();

    let transaction = node.sql.begin_write().await.unwrap();
    for id in [&parent, &child] {
        // Only the descriptor rows go: the doc and child rows are the datum-set worker's
        // projection of the roster datums, which a drawer doc arriving by sync gets whether or not
        // the drawer was ever remembered, so they are what a synced-in drawer already has.
        transaction
            .execute(
                "DELETE FROM big_cabinet_drawers WHERE drawer_id = :id",
                (id.to_string(),),
            )
            .await
            .unwrap();
    }
    transaction.commit().await.unwrap();

    // Grant Bob Read on `parent`. Neither `parent` nor `child` is in `big_cabinet_drawers`.
    node.grant(&alice, &parent, &bob, Access::Read).await;

    // 1. Reading `doc` as Bob triggers discovery of `parent` and its child `child` from the
    //    synced-in drawer docs and authorizes the read through `parent -> child -> doc`.
    assert_eq!(
        node.read_note(&bob, &doc).await.unwrap(),
        json!({"$type": "org.example.note", "value": "synced-payload"})
    );

    // 2. `ListDrawers` and `ListDocs` see the newly projected drawers and their transitive docs.
    let listed = node
        .drawers()
        .call(
            RequestContext::root(),
            ListDrawers {
                capability: node.drawer_capability(&bob, &[&parent]).await.unwrap(),
            },
        )
        .await
        .unwrap();
    let listed_ids: BTreeSet<DocId> = listed.drawers.iter().map(|d| d.drawer_id.clone()).collect();
    assert!(listed_ids.contains(&parent));
    assert!(listed_ids.contains(&child));

    let docs = node
        .drawers()
        .call(
            RequestContext::root(),
            ListDocs {
                capability: node.drawer_capability(&bob, &[&parent]).await.unwrap(),
                drawer_id: parent.clone(),
                offset: 0,
                limit: Some(20),
            },
        )
        .await
        .unwrap();
    assert_eq!(docs.docs.len(), 1);
    assert_eq!(docs.docs[0].doc_id, doc);
    assert_eq!(docs.docs[0].access, Access::Read);

    // 3. Discovering and projecting synced-in drawers never auto-populates `known_drawers_id`; only an
    //    explicit `RememberDrawer` adds a drawer to `ListKnownDrawers`.
    let known_before = node
        .drawers()
        .call(
            RequestContext::root(),
            ListKnownDrawers {
                capability: node
                    .drawer_capability(&node.drawers_actor, &[&node.local().known_drawers_id])
                    .await
                    .unwrap(),
            },
        )
        .await
        .unwrap();
    assert!(known_before.drawers.is_empty());

    node.drawers()
        .call(
            RequestContext::root(),
            RememberDrawer {
                capability: node
                    .drawer_capability(&node.drawers_actor, &[&node.local().known_drawers_id])
                    .await
                    .unwrap(),
                drawer_id: parent.clone(),
                mirror: true,
            },
        )
        .await
        .unwrap();
    let known_after = node
        .drawers()
        .call(
            RequestContext::root(),
            ListKnownDrawers {
                capability: node
                    .drawer_capability(&node.drawers_actor, &[&node.local().known_drawers_id])
                    .await
                    .unwrap(),
            },
        )
        .await
        .unwrap();
    assert_eq!(known_after.drawers.len(), 1);
    assert_eq!(known_after.drawers[0].drawer_id, parent);

    node.stop().await;
}

/// A scope reaching `parent` at `access`, reading `read` kinds and writing `write` kinds.
fn parent_reach(
    fx: &Containment,
    access: Access,
    read: big_cabinet_core::doc::DatumKinds,
    write: big_cabinet_core::doc::DatumKinds,
) -> DocScope {
    DocScope {
        drawers: BTreeMap::from([(
            fx.parent.clone(),
            big_cabinet_core::doc::DrawerReach {
                access,
                read,
                write,
            },
        )]),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_drawer_reach_admits_only_its_datum_kinds_for_reads_and_writes() {
    use big_cabinet_core::doc::DatumKinds;
    let fx = Containment::boot().await;
    let (secret_key, secret_value) = secret("hidden");
    let note_only = DatumKinds::Only(BTreeSet::from([fx.note_tag.clone()]));
    let secret_only = DatumKinds::Only(BTreeSet::from([secret_key.tag().clone()]));
    let none = DatumKinds::Only(BTreeSet::new());
    let write_as_alice = async |doc: &DocId, capability: CapId, key: DatumKey, value: Value| {
        fx.node
            .docs()
            .call(
                RequestContext::root(),
                WriteDatums {
                    capability,
                    command: None,
                    doc_id: doc.clone(),
                    mode: WriteMode::AtCurrent,
                    set: BTreeMap::from([(key, value)]),
                    remove: BTreeSet::new(),
                },
            )
            .await
    };
    // Alice puts a second kind into a document of `parent`, through a handle that holds every
    // kind of it.
    let everything = fx
        .capability(
            &fx.alice,
            parent_reach(&fx, Access::Write, DatumKinds::All, DatumKinds::All),
        )
        .await;
    write_as_alice(&fx.doc_direct, everything, secret_key.clone(), secret_value)
        .await
        .unwrap();

    let read = async |capability: CapId, doc: &DocId, datums: Option<BTreeSet<DatumKey>>| {
        fx.node
            .docs()
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums,
                    optimistic: false,
                },
            )
            .await
    };

    // A read through the drawer returns the kinds the reach names and refuses the others,
    // whether they are named or left to the default selection.
    let reader = fx
        .capability(
            &fx.alice,
            parent_reach(&fx, Access::Read, note_only.clone(), none.clone()),
        )
        .await;
    let seen = read(reader, &fx.doc_direct, None).await.unwrap();
    assert!(seen.datums.contains_key(&fx.note_key));
    assert!(!seen.datums.contains_key(&secret_key));
    assert_eq!(
        read(
            reader,
            &fx.doc_direct,
            Some(BTreeSet::from([secret_key.clone()]))
        )
        .await
        .unwrap_err(),
        ClientError::Method(DocsError::Denied),
    );
    // A reach through a broader handle of the same drawer still sees every kind.
    let everything_read = read(everything, &fx.doc_direct, None).await.unwrap();
    assert!(everything_read.datums.contains_key(&secret_key));
    // The kinds do not extend the reach: a document outside `parent` is refused outright.
    assert_eq!(
        read(reader, &fx.doc_outside, None).await.unwrap_err(),
        ClientError::Method(DocsError::Denied),
    );

    // A write of another kind through the drawer is refused, a write of a named kind is not.
    let writer = fx
        .capability(
            &fx.alice,
            parent_reach(&fx, Access::Write, none.clone(), note_only.clone()),
        )
        .await;
    assert_eq!(
        write_as_alice(
            &fx.doc_direct,
            writer,
            secret_key.clone(),
            secret("changed").1
        )
        .await
        .unwrap_err(),
        ClientError::Method(DocsError::Denied),
    );
    let (note_key, note_value) = note("rewritten");
    write_as_alice(&fx.doc_direct, writer, note_key, note_value)
        .await
        .unwrap();
    // A reach with write kinds and no read kinds reads its write kinds, as a document named
    // only in `write` does.
    let seen = read(writer, &fx.doc_direct, None).await.unwrap();
    assert!(seen.datums.contains_key(&fx.note_key) && !seen.datums.contains_key(&secret_key));

    // A routine-shaped reach reads one kind and writes another: it reads the first, writes the
    // second, and is refused writing the first.
    let split = fx
        .capability(
            &fx.alice,
            parent_reach(&fx, Access::Write, note_only.clone(), secret_only.clone()),
        )
        .await;
    let seen = read(split, &fx.doc_direct, None).await.unwrap();
    assert!(seen.datums.contains_key(&fx.note_key) && !seen.datums.contains_key(&secret_key));
    write_as_alice(&fx.doc_direct, split, secret_key.clone(), secret("split").1)
        .await
        .unwrap();
    let (note_key, note_value) = note("refused");
    assert_eq!(
        write_as_alice(&fx.doc_direct, split, note_key, note_value)
            .await
            .unwrap_err(),
        ClientError::Method(DocsError::Denied),
    );

    // Minting is monotone in kinds: a handle that holds the note kind of `parent` can mint the
    // note kind, and cannot mint every kind, the secret kind, or more drawer access.
    let delegate = fx
        .node
        .docs()
        .call_with(
            RequestContext::root(),
            Authorization::identity(fx.alice.capability).metadata(),
            MintDocCapability {
                capability: None,
                scope: parent_reach(&fx, Access::Write, note_only.clone(), note_only.clone()),
                rights: Rights::USE | Rights::NARROW,
                subject: None,
            },
        )
        .await
        .unwrap();
    let mint_from_delegate = async |access: Access, read: DatumKinds, write: DatumKinds| {
        fx.node
            .docs()
            .call_with(
                RequestContext::root(),
                Authorization {
                    authority: delegate.capability_id,
                    signer: fx.alice.capability,
                }
                .metadata(),
                MintDocCapability {
                    capability: None,
                    scope: parent_reach(&fx, access, read, write),
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
    };
    mint_from_delegate(Access::Read, note_only.clone(), none.clone())
        .await
        .unwrap();
    mint_from_delegate(Access::Write, none.clone(), note_only.clone())
        .await
        .unwrap();
    let denied = ClientError::Method(DocsError::Denied);
    for (access, read, write) in [
        (Access::Write, DatumKinds::All, note_only.clone()),
        (Access::Write, note_only.clone(), DatumKinds::All),
        (Access::Write, secret_only.clone(), none.clone()),
        (Access::Write, none.clone(), secret_only.clone()),
        (
            Access::Write,
            note_only.clone(),
            DatumKinds::Only(BTreeSet::from([
                fx.note_tag.clone(),
                secret_key.tag().clone(),
            ])),
        ),
        (Access::Admin, note_only.clone(), none.clone()),
    ] {
        assert_eq!(
            mint_from_delegate(access, read, write).await.unwrap_err(),
            denied
        );
    }

    fx.node.stop().await;
}

/// A drawer's own document is its public root (ADR 019), and not a member of its own drawer: a
/// reach that reads the drawer reads that document too, and a handle reaching only another
/// drawer does not. Writing it is not reached through the drawer, even with Write.
#[tokio::test]
async fn a_drawer_reach_reads_the_drawers_own_document_but_does_not_write_it() {
    use big_cabinet_core::doc::DatumKinds;
    let fx = Containment::boot().await;
    let read = async |capability: CapId, doc: &DocId| {
        fx.node
            .docs()
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: None,
                    optimistic: false,
                },
            )
            .await
    };
    let reader = fx
        .capability(
            &fx.alice,
            parent_reach(&fx, Access::Read, DatumKinds::All, DatumKinds::All),
        )
        .await;
    read(reader, &fx.parent).await.unwrap();
    let elsewhere = fx
        .capability(
            &fx.alice,
            DocScope {
                drawers: BTreeMap::from([(
                    fx.other.clone(),
                    big_cabinet_core::doc::DrawerReach::all_kinds(Access::Read),
                )]),
                ..Default::default()
            },
        )
        .await;
    assert_eq!(
        read(elsewhere, &fx.parent).await.unwrap_err(),
        ClientError::Method(DocsError::Denied),
    );
    let writer = fx
        .capability(
            &fx.alice,
            parent_reach(&fx, Access::Write, DatumKinds::All, DatumKinds::All),
        )
        .await;
    let (key, value) = note("into the drawer document");
    assert_eq!(
        fx.node
            .docs()
            .call(
                RequestContext::root(),
                WriteDatums {
                    capability: writer,
                    command: None,
                    doc_id: fx.parent.clone(),
                    mode: WriteMode::AtCurrent,
                    set: BTreeMap::from([(key, value)]),
                    remove: BTreeSet::new(),
                },
            )
            .await
            .unwrap_err(),
        ClientError::Method(DocsError::Denied),
    );
    fx.node.stop().await;
}

/// A poll of the docs `drawer` itself lists at Read or above, each with its note: the worker
/// shape (ADR 026 §9) over a non-transitive `InDrawer`.
async fn member_poll(
    node: &Node,
    actor: &OpenedActor,
    drawer: &DrawerId,
) -> crate::test_poll::Poller {
    let note_tag = DatumTag::new(NOTE).unwrap();
    crate::test_poll::Poller::new(
        node.docs(),
        PollDatums {
            capability: node
                .mint_doc(
                    actor,
                    DocScope {
                        drawers: [(
                            drawer.clone(),
                            big_cabinet_core::doc::DrawerReach::all_kinds(Access::Read),
                        )]
                        .into(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            predicate: Predicate::And {
                clauses: vec![
                    Predicate::InDrawer {
                        drawer_id: drawer.clone(),
                        transitive: false,
                        at_least: Access::Read,
                    },
                    Predicate::HasTag {
                        tag: note_tag.clone(),
                    },
                ],
            },
            datums: DatumSelection::Of {
                tags: [note_tag].into(),
                keys: BTreeSet::new(),
            },
            after: 0,
            limit: 0,
            hold_ms: 0,
        },
    )
}

/// Write `set` and `remove` on the roster of `drawer` straight through DocsRepo, the way a roster
/// change arriving from a peer lands: no DrawerService operation, no ledger row, nothing that
/// writes a membership row. Returns once the datum-set worker has settled the write.
async fn write_roster_raw(
    node: &Node,
    drawer: &DrawerId,
    set: BTreeMap<DatumKey, Value>,
    remove: BTreeSet<DatumKey>,
) {
    let receipt = node
        .core()
        .write_roster(&RequestContext::root(), drawer, None, set, remove)
        .await
        .unwrap();
    node.core().settle_roster(&receipt).await.unwrap();
}

/// A poll that pages the revision carrying a roster entry sees its document enter, even though
/// the service that wrote the entry died before it did anything else. The membership row used to
/// be written by that service after the roster datum, so a poll paging the revision in between
/// asked for the row, found none, and answered `leave`: the cursor moved past the revision and
/// nothing ever re-evaluated the document once the row landed. The worker now writes the row in
/// the settle of the very revision the poll pages.
#[tokio::test]
async fn a_poll_paging_a_roster_revision_sees_the_enter_without_the_writing_service() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let parent = node.collection(&alice, "polled").await;
    let home = node.collection(&alice, "home").await;
    let doc = node.create_doc(&alice, &home, "entering").await.unwrap();
    wait_for_datum_set(&node, &alice, &doc).await;

    node.arm_crash(CrashPoint::RosterWritten);
    let crashed = node
        .add_doc(&alice, "crashed add", &parent, &doc, Access::Write)
        .await
        .unwrap_err();
    assert!(
        matches!(&crashed, DrawersError::Storage(message) if message.contains("injected crash")),
        "{crashed:?}"
    );
    assert!(
        node.roster_datums(&parent)
            .await
            .contains_key(&doc_entry_key(&doc)),
        "the roster datum landed"
    );
    let landed = node
        .core()
        .roster_receipt(&RequestContext::root(), &parent)
        .await
        .unwrap();
    node.core().settle_roster(&landed).await.unwrap();

    let mut poll = member_poll(&node, &alice, &parent).await;
    next_enter(&mut poll, &doc).await;
    node.stop().await;
}

#[tokio::test]
async fn a_roster_change_written_outside_the_service_projects_membership_through_the_worker() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let parent = node.collection(&alice, "raw-parent").await;
    let child = node.collection(&alice, "raw-child").await;
    let home = node.collection(&alice, "home").await;
    let doc = node.create_doc(&alice, &home, "raw-doc").await.unwrap();
    wait_for_datum_set(&node, &alice, &doc).await;
    assert!(node.core().state.docs_of(&parent).await.unwrap().is_empty());
    assert!(
        node.core()
            .state
            .children_of(&parent)
            .await
            .unwrap()
            .is_empty()
    );
    let mut changes = node.core().state.subscribe_changes();
    changes.borrow_and_update();

    write_roster_raw(
        &node,
        &parent,
        BTreeMap::from([
            (
                doc_entry_key(&doc),
                serde_json::to_value(DrawerDocEntry::new(Access::Write)).unwrap(),
            ),
            (
                child_entry_key(&child),
                serde_json::to_value(DrawerChildEntry::new(Access::Read)).unwrap(),
            ),
        ]),
        BTreeSet::new(),
    )
    .await;
    assert_eq!(
        node.core().state.docs_of(&parent).await.unwrap(),
        BTreeMap::from([(doc.clone(), Access::Write)])
    );
    assert_eq!(
        node.core().state.children_of(&parent).await.unwrap(),
        BTreeMap::from([(child.clone(), Access::Read)])
    );
    assert!(
        changes.has_changed().unwrap(),
        "the policy and mirror subscribers hear of rows the worker wrote"
    );

    // Narrowing the entry rewrites the row rather than adding one.
    write_roster_raw(
        &node,
        &parent,
        BTreeMap::from([(
            doc_entry_key(&doc),
            serde_json::to_value(DrawerDocEntry::new(Access::Read)).unwrap(),
        )]),
        BTreeSet::new(),
    )
    .await;
    assert_eq!(
        node.core().state.docs_of(&parent).await.unwrap(),
        BTreeMap::from([(doc.clone(), Access::Read)])
    );

    // An access level this build does not know confers nothing, so it has no row.
    write_roster_raw(
        &node,
        &parent,
        BTreeMap::from([(doc_entry_key(&doc), json!({"access": "Superuser"}))]),
        BTreeSet::new(),
    )
    .await;
    assert!(node.core().state.docs_of(&parent).await.unwrap().is_empty());
    node.stop().await;
}

#[tokio::test]
async fn removing_a_doc_entry_projects_the_removal_and_a_poll_sees_the_leave() {
    let node = Node::boot().await;
    let alice = node.creator("alice").await;
    let parent = node.collection(&alice, "leaving").await;
    let home = node.collection(&alice, "home").await;
    let doc = node.create_doc(&alice, &home, "leaving-doc").await.unwrap();
    wait_for_datum_set(&node, &alice, &doc).await;
    node.add_doc(&alice, "enter", &parent, &doc, Access::Write)
        .await
        .unwrap();
    assert_eq!(
        node.core().state.docs_of(&parent).await.unwrap(),
        BTreeMap::from([(doc.clone(), Access::Write)]),
        "the service's receipt waited for the row"
    );
    let mut poll = member_poll(&node, &alice, &parent).await;
    next_enter(&mut poll, &doc).await;

    write_roster_raw(
        &node,
        &parent,
        BTreeMap::new(),
        BTreeSet::from([doc_entry_key(&doc)]),
    )
    .await;
    assert!(node.core().state.docs_of(&parent).await.unwrap().is_empty());
    next_leave(&mut poll, &doc).await;
    node.stop().await;
}
