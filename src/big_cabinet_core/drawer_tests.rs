use serde_json::json;

use super::*;

fn group(byte: u8) -> GroupKey {
    GroupKey([byte; 32])
}

#[test]
fn a_single_group_descriptor_is_an_internally_tagged_member() {
    let root = DocId::new([9; 32]);
    let drawer = Drawer::single_group(group(1), group(2), group(3), root.clone());
    let value = serde_json::to_value(&drawer).unwrap();
    assert_eq!(
        value,
        json!({
            "layout": {
                "$type": SingleGroupLayout::ID,
                "metaGroup": group(1).to_string(),
                "docsGroup": group(2).to_string(),
                "sensitiveGroup": group(3).to_string(),
                "sensitiveRoot": root.to_string(),
            }
        }),
    );
    assert_eq!(serde_json::from_value::<Drawer>(value).unwrap(), drawer);
    let groups = drawer.groups().expect("a grouped drawer states its groups");
    assert_eq!(groups.sensitive_group, group(3));
    assert_eq!(drawer.sensitive_root(), Some(root));
    assert_eq!(Drawer::self_doc().sensitive_root(), None);
    assert_eq!(Drawer::self_doc().groups(), None);
}

#[test]
fn metadata_roots_and_references_carry_no_domain_classification() {
    for root in MetaRoot::ALL {
        assert_eq!(root.to_string().parse::<MetaRoot>().unwrap(), root);
        assert_eq!(serde_json::to_value(root).unwrap(), json!(root.as_str()));
    }
    assert!("both".parse::<MetaRoot>().is_err());
    let entry = DrawerMetaDoc::new(DocId::new([7; 32]));
    let value = serde_json::to_value(&entry).unwrap();
    assert_eq!(value, json!({"docId": entry.doc_id.to_string()}));
    assert_eq!(
        serde_json::from_value::<DrawerMetaDoc>(value).unwrap(),
        entry
    );
    let value = json!({"docId": entry.doc_id.to_string(), "future": {"policy": 3}});
    let carried: DrawerMetaDoc = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(carried).unwrap(), value);
}

#[test]
fn a_successor_pointer_preserves_unknown_fields() {
    let drawer_id = DocId::new([8; 32]);
    let value = json!({
        "drawerId": drawer_id.to_string(),
        "future": {"reason": "replacement", "revision": 2},
    });
    let pointer: DrawerSuccessor = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(pointer.drawer_id, drawer_id);
    assert_eq!(serde_json::to_value(pointer).unwrap(), value);
    assert!(serde_json::from_value::<DrawerSuccessor>(json!({"future": 1})).is_err());
}

#[test]
fn a_self_doc_descriptor_carries_only_its_tag() {
    let drawer = Drawer::self_doc();
    let value = serde_json::to_value(&drawer).unwrap();
    assert_eq!(
        value,
        json!({ "layout": { "$type": SelfDocLayout::ID, "empty": true } })
    );
    assert_eq!(serde_json::from_value::<Drawer>(value).unwrap(), drawer);
    assert_eq!(drawer.layout.known(), Some(LayoutKind::SelfDoc));
    assert!(!LayoutKind::SelfDoc.has_groups());
    assert!(LayoutKind::SingleGroup.has_groups());
}

#[test]
fn the_roster_marker_is_an_empty_object() {
    let value = serde_json::to_value(DrawerRoster::inline()).unwrap();
    assert_eq!(value, json!({ "empty": true }));
    assert_eq!(
        serde_json::from_value::<DrawerRoster>(value).unwrap(),
        DrawerRoster::inline()
    );
    let shard = serde_json::to_value(DrawerRosterShard::link()).unwrap();
    assert_eq!(shard, json!({ "empty": true }));
    assert_eq!(
        serde_json::from_value::<DrawerRosterShard>(shard).unwrap(),
        DrawerRosterShard::link()
    );
}

#[test]
fn an_unknown_layout_is_carried_not_refused() {
    // Carrying is not operating: a layout this build does not know round-trips untouched,
    // and `known()` is where operating code learns it cannot act on it.
    let value = json!({
        "layout": { "$type": "org.example.daybook.drawer.sharded", "shards": ["zShard"] },
        "futureField": 1,
    });
    let drawer: Drawer = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(drawer.layout.known(), None);
    assert_eq!(
        drawer.layout.tag(),
        Some("org.example.daybook.drawer.sharded")
    );
    assert_eq!(serde_json::to_value(&drawer).unwrap(), value);
}

#[test]
fn an_entry_states_inclusion_and_removals_and_carries_what_it_does_not_know() {
    let value = serde_json::to_value(DrawerDocEntry::listed()).unwrap();
    assert_eq!(value, json!({ "empty": true, "removals": {} }));
    let decoded: DrawerDocEntry = serde_json::from_value(value).unwrap();
    assert_eq!(decoded, DrawerDocEntry::listed());
    assert!(decoded.is_listed());
    assert!(!decoded.is_removed());

    // A minimal entry omitting `removals` still decodes with an empty map.
    let minimal: DrawerDocEntry = serde_json::from_value(json!({ "empty": true })).unwrap();
    assert_eq!(minimal, DrawerDocEntry::listed());

    // A removal-only stub omits `empty` so cross-shard removals and masked authors stay valid.
    let at: jiff::Timestamp = "2026-12-31T12:00:00Z".parse().unwrap();
    let stub = DrawerDocEntry::removed("rem-1", at);
    let stub_json = serde_json::to_value(&stub).unwrap();
    assert_eq!(
        stub_json,
        json!({ "removals": { "rem-1": "2026-12-31T12:00:00Z" } })
    );
    assert!(!stub.is_listed());
    assert!(stub.is_removed());
    assert_eq!(
        serde_json::from_value::<DrawerDocEntry>(stub_json).unwrap(),
        stub
    );

    // The access vocabulary stays what grants spell, ordered and closed as Keyhive's is; an
    // unknown spelling is carried and never grants or orders.
    assert!(DrawerAccess::Relay < DrawerAccess::Read);
    assert!(DrawerAccess::Write < DrawerAccess::Admin);
    assert!("read".parse::<DrawerAccess>().is_err());
    assert_eq!(EntryAccess::from(DrawerAccess::Read), EntryAccess::Read);
    assert_eq!(EntryAccess::Unknown("Pull".into()).known(), None);

    // Fields this build does not know survive a round trip beside the known fields.
    let foreign = json!({ "empty": true, "removals": {}, "future": 1 });
    let entry: DrawerChildEntry = serde_json::from_value(foreign.clone()).unwrap();
    assert_eq!(serde_json::to_value(&entry).unwrap(), foreign);
}

#[test]
fn a_group_key_round_trips_through_its_text_form() {
    let key = group(7);
    let text = key.to_string();
    assert!(text.starts_with('z'), "{text}");
    assert_eq!(text.parse::<GroupKey>().unwrap(), key);
    assert!("".parse::<GroupKey>().is_err());
    assert!("z".parse::<GroupKey>().is_err());
    assert!(
        utils_rs::hash::encode_base58_multibase([1u8; 16])
            .parse::<GroupKey>()
            .is_err(),
        "a shorter key is not a group id"
    );
}

#[cfg(feature = "schemars")]
mod declaration {
    use super::*;
    use crate::datum::Bundle;
    use crate::datum::Declaration;
    use crate::datum::Universe;

    fn universe() -> Universe {
        Universe::collect([
            Declaration::of::<Drawer>().unwrap(),
            Declaration::of::<SelfDocLayout>().unwrap(),
            Declaration::of::<SingleGroupLayout>().unwrap(),
            Declaration::of::<DrawerRoster>().unwrap(),
            Declaration::of::<DrawerRosterShard>().unwrap(),
            Declaration::of::<DrawerDocEntry>().unwrap(),
            Declaration::of::<DrawerChildEntry>().unwrap(),
            Declaration::of::<DrawerMetaDoc>().unwrap(),
            Declaration::of::<KnownDrawerEntry>().unwrap(),
            Declaration::of::<DrawerSuccessor>().unwrap(),
        ])
    }

    #[test]
    fn the_drawer_datums_declare_and_publish() {
        let universe = universe();
        let ids: Vec<&str> = universe
            .datums
            .iter()
            .map(|datum| datum.id.as_str())
            .collect();
        assert_eq!(
            ids,
            [
                Drawer::ID,
                SelfDocLayout::ID,
                SingleGroupLayout::ID,
                DrawerRoster::ID,
                DrawerRosterShard::ID,
                DrawerDocEntry::ID,
                DrawerChildEntry::ID,
                DrawerMetaDoc::ID,
                KnownDrawerEntry::ID,
                DrawerSuccessor::ID,
            ]
        );
        let bundle = Bundle::new(&universe, Vec::new());
        let lexicons = bundle.lexicons().unwrap();
        assert_eq!(lexicons.len(), 10);
        let drawer = &lexicons[0].file;
        assert_eq!(drawer["id"], Drawer::ID);
        let layout = &drawer["defs"]["main"]["properties"]["layout"];
        assert_eq!(layout["type"], "union", "{drawer}");
        assert_eq!(layout.get("closed"), None, "{drawer}");
        assert_eq!(
            layout["refs"],
            json!([SelfDocLayout::ID, SingleGroupLayout::ID]),
            "{drawer}"
        );
        // An entry publishes inclusion and its removals map, and no access level.
        for entry_id in [DrawerDocEntry::ID, DrawerChildEntry::ID] {
            let entry_lex = lexicons.iter().find(|lex| lex.id == entry_id).unwrap();
            let main = &entry_lex.file["defs"]["main"];
            assert_eq!(main["type"], "object", "{}", entry_lex.file);
            assert_eq!(
                main["properties"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .collect::<Vec<_>>(),
                vec!["empty", "removals"],
                "{}",
                entry_lex.file
            );
        }
        let meta = lexicons
            .iter()
            .find(|lex| lex.id == DrawerMetaDoc::ID)
            .unwrap();
        assert_eq!(
            meta.file["defs"]["main"]["properties"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            vec!["docId"]
        );
        // Admission is what the service does with these at boot: each datum's lexicon is
        // checked against its declaration with the others carried, members included.
        for (index, lexicon) in lexicons.iter().enumerate() {
            let carried: Vec<&serde_json::Value> = lexicons
                .iter()
                .enumerate()
                .filter(|(other, _)| *other != index)
                .map(|(_, other)| &other.file)
                .collect();
            bundle
                .validate_lexicon(&lexicon.id, &lexicon.file, &carried)
                .unwrap_or_else(|error| panic!("{}: {error}", lexicon.id));
        }
    }
}
