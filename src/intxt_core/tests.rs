use crate::UNIVERSE;
use crate::client::Index;
use crate::client::IntxtError;
use big_cabinet_core::datum::Bundle;
use big_cabinet_core::datum::Stored;
use big_cabinet_core::datum::hydrate_value;
use big_cabinet_core::datum::reconcile_json_atomic;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumsRead;
use serde_json::Value;
use serde_json::json;

fn accepted(value: Value) -> DatumRead {
    DatumRead::Accepted {
        value,
        version: Default::default(),
        authors: vec![],
    }
}

fn records(order: Value) -> DatumsRead {
    let mut read = DatumsRead {
        heads: vec![],
        datums: Default::default(),
    };
    for (key, value) in [
        (
            "org.example.intxt/main",
            json!({"empty": true, "future": 42}),
        ),
        (
            "org.example.intxt.title/main",
            json!({"title":"Port the sync", "description":"Notes *in markdown*", "future": true}),
        ),
        (
            "org.example.intxt.body/main",
            json!({"order":order, "future": "yes"}),
        ),
    ] {
        read.datums.insert(key.parse().unwrap(), accepted(value));
    }
    read
}

#[test]
fn index_roundtrip() {
    let bundle = Bundle::new(&UNIVERSE, Vec::new());
    bundle.validate().unwrap();
    let lexicons = bundle.lexicons().unwrap();
    let defs = big_cabinet_core::reference::defs_lexicon();
    for order in [
        json!([]),
        json!([
            "dtxt:datum:self/org.example.intxt.work.sessionEntry/eb26ecaa",
            "dtxt:datum:self/org.example.intxt.work.worktreeEntry/0193a"
        ]),
    ] {
        let mut read = records(order.clone());
        for (key, datum) in &mut read.datums {
            let id = key.tag().to_string();
            let file = &lexicons.iter().find(|l| l.id == id).unwrap().file;
            let carried = lexicons
                .iter()
                .filter(|l| l.id != id)
                .map(|l| &l.file)
                .chain([&defs])
                .collect::<Vec<_>>();
            let schema = bundle.validate_lexicon(&id, file, &carried).unwrap();
            let DatumRead::Accepted { value, .. } = datum else {
                unreachable!()
            };
            Stored::check(&schema, value.clone()).unwrap();
            let mut doc = automerge::Automerge::new();
            reconcile_json_atomic(
                doc.transaction(),
                &schema,
                &automerge::ROOT,
                "datum".into(),
                value.clone(),
            )
            .unwrap()
            .commit();
            let restored = automerge::Automerge::load(&doc.save()).unwrap();
            let hydrated =
                hydrate_value(&restored, &automerge::ROOT, "datum".into(), &schema).unwrap();
            assert_eq!(hydrated, *value);
            *value = hydrated;
        }
        let index = Index::decode(read).unwrap();
        assert_eq!(index.title.title, "Port the sync");
        assert_eq!(
            index.title.description.as_deref(),
            Some("Notes *in markdown*")
        );
        assert_eq!(serde_json::to_value(index.title).unwrap()["future"], true);
        assert_eq!(
            serde_json::to_value(index.body).unwrap(),
            json!({"order":order,"future":"yes"})
        );
    }
}

#[test]
fn candidate_selection() {
    use crate::client::Candidates;
    use big_cabinet_core::DocId;
    use big_cabinet_core::doc::DatumEvent;
    use big_cabinet_core::doc::ObservedDatum;
    use big_cabinet_core::drawer::views::EntryKind;
    use big_cabinet_core::drawer::views::EntryState;
    use big_cabinet_core::drawer::views::ListedDoc;

    let doc = |n| DocId::new([n; 32]);
    let row = |n, kind, state| ListedDoc {
        doc: doc(n),
        kind,
        state,
    };
    let mut docs = [
        row(1, EntryKind::Owned, EntryState::Listed),
        row(2, EntryKind::Owned, EntryState::Listed),
        row(3, EntryKind::Shared, EntryState::Listed),
        row(4, EntryKind::Owned, EntryState::Delisted),
        row(5, EntryKind::Owned, EntryState::Lapsed { at: 4 }),
    ];
    let event = |n, revision, datum| DatumEvent::Datum {
        revision,
        doc_id: doc(n),
        datum_key: "org.example.intxt/main".parse().unwrap(),
        datum,
    };
    let present = |n| {
        event(
            n,
            1,
            ObservedDatum::Present {
                doc_heads: vec![],
                version: Default::default(),
            },
        )
    };
    for (first, second) in [(1, 2), (2, 1)] {
        docs.reverse();
        let mut candidates = Candidates::default();
        // The sixth row is not listed directly in this root.
        candidates.apply((3..=6).map(present));
        assert_eq!(candidates.select(&docs).unwrap(), None);
        candidates.apply([present(first)]);
        assert_eq!(candidates.select(&docs).unwrap(), Some(doc(first)));
        candidates.apply([present(second)]);
        assert!(matches!(
            candidates.select(&docs),
            Err(IntxtError::Ambiguous)
        ));
        candidates.apply([event(
            first,
            2,
            ObservedDatum::Removed {
                doc_heads: None,
                version: Default::default(),
            },
        )]);
        assert_eq!(candidates.select(&docs).unwrap(), Some(doc(second)));
        candidates.apply([DatumEvent::Leave {
            revision: 3,
            doc_id: doc(second),
        }]);
        assert_eq!(candidates.select(&docs).unwrap(), None);
    }
}

#[test]
fn incomplete_index() {
    for key in [
        "org.example.intxt/main",
        "org.example.intxt.title/main",
        "org.example.intxt.body/main",
    ] {
        for state in [
            None,
            Some(DatumRead::Absent {
                version: Default::default(),
            }),
            Some(DatumRead::Pending {
                version: Default::default(),
                reason: "waiting".into(),
                value: Some(json!({"order":[]})),
            }),
            Some(DatumRead::Rejected {
                reason: "invalid".into(),
            }),
            Some(DatumRead::Undecodable {
                version: Default::default(),
                reason: "invalid".into(),
            }),
        ] {
            let mut read = records(json!([]));
            let key = key.parse().unwrap();
            read.datums.remove(&key);
            if let Some(state) = state {
                read.datums.insert(key, state);
            }
            assert!(matches!(Index::decode(read), Err(IntxtError::Incomplete)));
        }
    }
}
