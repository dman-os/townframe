use super::*;

fn tag(name: &str) -> DatumTag {
    DatumTag::new(name).unwrap()
}

fn key(name: &str) -> DatumKey {
    DatumKey::from_text(name, "main").unwrap()
}

fn doc(byte: u8) -> DocId {
    DocId::new([byte; 32])
}

#[test]
fn the_evaluator_agrees_with_the_conformance_table() {
    let facts = conformance::Fixture::new();
    let universe = facts.universe();
    for (name, predicate, expected) in conformance::cases() {
        let matched: BTreeSet<DocId> = universe
            .iter()
            .filter(|doc_id| predicate.matches(&facts, doc_id))
            .cloned()
            .collect();
        assert_eq!(matched, expected, "case {name}");
    }
}

#[test]
fn predicate_wire_spelling_is_internally_tagged_camel_case() {
    let predicate = Predicate::And {
        clauses: vec![
            Predicate::InDrawer {
                drawer_id: doc(1),
                transitive: false,
                at_least: DrawerAccess::Read,
            },
            Predicate::HasTag {
                tag: tag("org.example.blob"),
            },
        ],
    };
    assert_eq!(
        serde_json::to_value(&predicate).unwrap(),
        serde_json::json!({
            "clause": "and",
            "clauses": [
                {
                    "clause": "inDrawer",
                    "drawerId": doc(1).to_string(),
                    "transitive": false,
                    "atLeast": "Read",
                },
                { "clause": "hasTag", "tag": "org.example.blob" },
            ],
        })
    );
    assert_eq!(
        serde_json::from_value::<Predicate>(serde_json::to_value(&predicate).unwrap()).unwrap(),
        predicate
    );
}

#[test]
fn transitive_defaults_to_the_whole_closure() {
    let value = serde_json::json!({
        "clause": "inDrawer",
        "drawerId": doc(1).to_string(),
        "atLeast": "Write",
    });
    assert_eq!(
        serde_json::from_value::<Predicate>(value).unwrap(),
        Predicate::InDrawer {
            drawer_id: doc(1),
            transitive: true,
            at_least: DrawerAccess::Write,
        }
    );
}

#[test]
fn an_unknown_clause_is_refused_not_ignored() {
    let value = serde_json::json!({
        "clause": "and",
        "clauses": [
            { "clause": "inDrawer", "drawerId": doc(1).to_string(), "atLeast": "Read" },
            { "clause": "fieldMatch", "field": "title", "equals": "x" },
        ],
    });
    let error = serde_json::from_value::<Predicate>(value)
        .unwrap_err()
        .to_string();
    assert!(error.contains("fieldMatch"), "{error}");
}

#[test]
fn anchors_come_from_the_top_level_only() {
    let anchored = Predicate::And {
        clauses: vec![
            Predicate::IsDoc { doc_id: doc(2) },
            Predicate::Not {
                inner: Box::new(Predicate::HasTag {
                    tag: tag("org.example.draft"),
                }),
            },
            Predicate::Or {
                clauses: vec![
                    Predicate::HasTag {
                        tag: tag("org.example.blob"),
                    },
                    Predicate::HasKey {
                        key: key("org.example.note"),
                    },
                ],
            },
        ],
    };
    assert_eq!(
        anchored.anchors().unwrap(),
        vec![Anchor::Doc { doc_id: doc(2) }]
    );

    // The same clauses under an `Or` bound nothing: the tag sibling widens past the drawer.
    let widened = Predicate::Or {
        clauses: vec![
            Predicate::InDrawer {
                drawer_id: doc(1),
                transitive: true,
                at_least: DrawerAccess::Read,
            },
            Predicate::HasTag {
                tag: tag("org.example.blob"),
            },
        ],
    };
    assert!(widened.anchors().unwrap().is_empty());

    // A nested `And` still intersects with its parent, so its drawer anchors the request.
    let nested = Predicate::And {
        clauses: vec![
            Predicate::HasTag {
                tag: tag("org.example.blob"),
            },
            Predicate::And {
                clauses: vec![Predicate::InDrawer {
                    drawer_id: doc(1),
                    transitive: false,
                    at_least: DrawerAccess::Write,
                }],
            },
        ],
    };
    assert_eq!(
        nested.anchors().unwrap(),
        vec![Anchor::Drawer {
            drawer_id: doc(1),
            at_least: DrawerAccess::Write,
        }]
    );
}

#[test]
fn a_drawer_below_read_is_refused() {
    let predicate = Predicate::InDrawer {
        drawer_id: doc(1),
        transitive: true,
        at_least: DrawerAccess::Relay,
    };
    assert_eq!(
        predicate.anchors(),
        Err(PredicateError::BelowRead { drawer_id: doc(1) })
    );
}

#[test]
fn a_negation_needs_an_anchor() {
    let bare = Predicate::Not {
        inner: Box::new(Predicate::HasTag {
            tag: tag("org.example.blob"),
        }),
    };
    assert_eq!(bare.anchors(), Err(PredicateError::UnboundedNegation));

    // Hidden under an `Or` it is still unbounded, and the `Or` anchors nothing.
    let hidden = Predicate::Or {
        clauses: vec![
            bare,
            Predicate::HasKey {
                key: key("org.example.note"),
            },
        ],
    };
    assert_eq!(hidden.anchors(), Err(PredicateError::UnboundedNegation));

    let bounded = Predicate::And {
        clauses: vec![
            Predicate::InDrawer {
                drawer_id: doc(1),
                transitive: true,
                at_least: DrawerAccess::Read,
            },
            Predicate::Not {
                inner: Box::new(Predicate::HasTag {
                    tag: tag("org.example.blob"),
                }),
            },
        ],
    };
    assert_eq!(bounded.anchors().unwrap().len(), 1);
}

#[test]
fn tags_and_edge_use_cover_every_clause() {
    let predicate = Predicate::And {
        clauses: vec![
            Predicate::HasTag {
                tag: tag("org.example.blob"),
            },
            Predicate::HasKey {
                key: key("org.example.jwk"),
            },
            Predicate::Not {
                inner: Box::new(Predicate::HasReferenceTo {
                    target_tag: tag("org.example.cipherBlob"),
                    target_doc: Some(doc(3)),
                }),
            },
            Predicate::IsDoc { doc_id: doc(2) },
        ],
    };
    assert_eq!(
        predicate.tags(),
        BTreeSet::from([
            tag("org.example.blob"),
            tag("org.example.jwk"),
            tag("org.example.cipherBlob"),
        ])
    );
    assert!(predicate.uses_reference_edges());
    assert!(
        !Predicate::HasTag {
            tag: tag("org.example.blob")
        }
        .uses_reference_edges()
    );
}

#[test]
fn selection_names_all_rather_than_defaulting_to_it() {
    let all = DatumSelection::All;
    assert_eq!(
        serde_json::to_value(&all).unwrap(),
        serde_json::json!({ "selection": "all" })
    );
    assert_eq!(all.tags(), None);
    assert!(all.selects(&key("org.example.blob")));

    let of = DatumSelection::Of {
        tags: BTreeSet::from([tag("org.example.blob")]),
        keys: BTreeSet::from([key("org.example.jwk")]),
    };
    assert_eq!(
        serde_json::to_value(&of).unwrap(),
        serde_json::json!({
            "selection": "of",
            "tags": ["org.example.blob"],
            "keys": ["org.example.jwk/main"],
        })
    );
    assert_eq!(
        serde_json::from_value::<DatumSelection>(serde_json::to_value(&of).unwrap()).unwrap(),
        of
    );
    assert_eq!(of.tags(), Some(&BTreeSet::from([tag("org.example.blob")])));
    assert!(of.selects(&key("org.example.blob")));
    assert!(of.selects(&key("org.example.jwk")));
    assert!(!of.selects(&key("org.example.cipherBlob")));
}
