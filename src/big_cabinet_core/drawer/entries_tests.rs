use serde_json::Value;
use serde_json::json;

use super::*;
use crate::DatumKey;
use crate::datum::DatumMember;
use crate::dmeta::DocId;
use crate::doc::ChangeHash;
use crate::doc::CommandId;
use crate::drawer::GroupKey;
use crate::drawer::node::DrawerId;
use crate::drawer::views::EntryKind;

fn doc(byte: u8) -> DocId {
    DocId::new([byte; 32])
}

fn drawer(byte: u8) -> DrawerId {
    DrawerId::new(GroupKey([byte; 32]))
}

fn member(byte: u8) -> MemberId {
    MemberId(GroupKey([byte; 32]))
}

fn command() -> CommandId {
    CommandId::try_from("cmd-1".to_string()).unwrap()
}

fn share_id() -> ShareId {
    ShareId::try_from("share-1".to_string()).unwrap()
}

/// Decode `wire`, then re-encode it and require the exact same JSON value back.
fn round_trip<T>(wire: Value) -> T
where
    T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let value: T = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&value).unwrap(), wire);
    value
}

fn entry_wire() -> Value {
    json!({
        "item": {"$type": DocItem::ID, "doc": doc(4)},
        "youCan": "edit",
        "origin": "owned",
        "addedBy": member(7),
    })
}

#[test]
fn add_entry_round_trips_with_an_explicit_grant() {
    let wire = json!({
        "command": command(),
        "drawer": drawer(1),
        "item": {"$type": DocItem::ID, "doc": doc(4)},
        "share": {"$type": ShareGrant::ID, "level": "edit", "through": drawer(2)},
    });
    let request: AddEntry = round_trip(wire);
    assert_eq!(request.item, Item::doc(doc(4)));
    assert_eq!(request.share, Share::grant(Level::Edit, drawer(2)));

    let none = json!({
        "command": command(),
        "drawer": drawer(1),
        "item": {"$type": DrawerItem::ID, "drawer": drawer(3)},
        "share": {"$type": NoShare::ID, "empty": true},
    });
    let request: AddEntry = round_trip(none);
    assert_eq!(request.item, Item::drawer(drawer(3)));
    assert_eq!(request.share, Share::none());
}

#[test]
fn remove_entry_round_trips() {
    let request: RemoveEntry = round_trip(json!({
        "command": command(),
        "drawer": drawer(1),
        "item": {"$type": DocItem::ID, "doc": doc(4)},
    }));
    assert_eq!(request.item, Item::doc(doc(4)));
}

#[test]
fn list_entries_round_trips() {
    let request: ListEntries = round_trip(json!({
        "drawer": drawer(1), "after": 7, "limit": 50, "holdMs": 2000,
    }));
    assert_eq!(
        (request.after, request.limit, request.hold_ms),
        (7, 50, 2000)
    );
}

#[test]
fn create_doc_round_trips_with_initial_datums() {
    let key = DatumKey::from_text("org.example.daybook.note", "main").unwrap();
    let request: CreateDoc = round_trip(json!({
        "command": command(),
        "drawer": drawer(1),
        "datums": {key.to_string(): {"content": "hi"}},
    }));
    assert_eq!(request.datums.len(), 1);
}

#[test]
fn share_doc_round_trips() {
    let request: ShareDoc = round_trip(json!({
        "command": command(),
        "doc": doc(4),
        "with": member(7),
        "level": "read",
        "through": drawer(2),
    }));
    assert_eq!(request.with, member(7));
    assert_eq!(request.level, Level::Read);
}

#[test]
fn unshare_round_trips() {
    let request: Unshare = round_trip(json!({"command": command(), "share": share_id()}));
    assert_eq!(request.share, share_id());
}

#[test]
fn results_round_trip_with_their_camel_case_shape() {
    let added: Added = round_trip(json!({"entry": entry_wire(), "share": share_id()}));
    assert_eq!(added.entry.you_can, Can::Edit);
    assert_eq!(added.entry.origin, EntryKind::Owned);
    assert_eq!(added.entry.added_by, Some(member(7)));

    // An add that granted nothing carries no share id, and an entry with no mapped adder omits it.
    let mut entry = entry_wire();
    entry.as_object_mut().unwrap().remove("addedBy");
    let added: Added = round_trip(json!({"entry": entry}));
    assert_eq!(added.share, None);
    assert_eq!(added.entry.added_by, None);

    let removed: Removed = round_trip(json!({"drawerStillHas": "none"}));
    assert_eq!(removed.drawer_still_has, Can::None);

    let created: Created = round_trip(json!({"doc": doc(4), "heads": [ChangeHash([1; 32])]}));
    assert_eq!(created.heads, vec![ChangeHash([1; 32])]);

    let shared: Shared = round_trip(json!({"share": share_id()}));
    assert_eq!(shared.share, share_id());
}

#[test]
fn entry_page_round_trips_put_and_gone_changes() {
    let page: EntryPage = round_trip(json!({
        "changes": [
            {"$type": PutChange::ID, "entry": entry_wire()},
            {"$type": GoneChange::ID, "item": {"$type": DrawerItem::ID, "drawer": drawer(3)}},
        ],
        "through": 9,
        "caughtUp": true,
        "complete": false,
    }));
    assert_eq!(page.changes.len(), 2);
    assert!(matches!(page.changes[0], Change::Put(_)));
    assert!(matches!(page.changes[1], Change::Gone(_)));
    assert_eq!(page.through, 9);
    assert!(page.caught_up && !page.complete);
}

#[test]
fn the_members_publish_under_the_entries_authority() {
    assert_eq!(DocItem::ID, "org.example.daybook.drawer.entries.docItem");
    assert_eq!(
        DrawerItem::ID,
        "org.example.daybook.drawer.entries.drawerItem"
    );
    assert_eq!(NoShare::ID, "org.example.daybook.drawer.entries.noShare");
    assert_eq!(
        ShareGrant::ID,
        "org.example.daybook.drawer.entries.shareGrant"
    );
    assert_eq!(
        PutChange::ID,
        "org.example.daybook.drawer.entries.putChange"
    );
    assert_eq!(
        GoneChange::ID,
        "org.example.daybook.drawer.entries.goneChange"
    );
}

#[test]
fn item_carries_unknown_members_and_extra_fields_on_known_ones() {
    let unknown = json!({"$type": "org.example.daybook.futureItem", "future": 1});
    let item: Item = round_trip(unknown);
    assert!(matches!(item, Item::Unknown(_)));

    let known = json!({"$type": DocItem::ID, "doc": doc(4), "future": 1});
    let item: Item = round_trip(known);
    assert!(matches!(item, Item::Doc(_)));

    // The known vocabulary is NSID members; an unknown member-shaped tag is carried too.
    let future: Item = round_trip(json!({
        "$type": "org.example.daybook.drawer.entries.folder", "name": "photos",
    }));
    assert!(matches!(future, Item::Unknown(_)));
}

#[test]
fn share_carries_unknown_members_and_extra_fields_on_known_ones() {
    let unknown = json!({"$type": "org.example.daybook.futureShare", "future": 1});
    let share: Share = round_trip(unknown);
    assert!(matches!(share, Share::Unknown(_)));

    let known = json!({
        "$type": ShareGrant::ID, "level": "read", "through": drawer(2), "future": 1,
    });
    let share: Share = round_trip(known);
    assert!(matches!(share, Share::Grant(_)));

    // The known vocabulary is NSID members; an unknown member-shaped tag is carried too.
    let future: Share = round_trip(json!({
        "$type": "org.example.daybook.drawer.entries.futureGrant", "level": "edit",
    }));
    assert!(matches!(future, Share::Unknown(_)));
}

#[test]
fn change_carries_unknown_members_and_extra_fields_on_known_ones() {
    let unknown = json!({"$type": "org.example.daybook.futureChange", "future": 1});
    let change: Change = round_trip(unknown);
    assert!(matches!(change, Change::Unknown(_)));

    let known = json!({"$type": PutChange::ID, "entry": entry_wire(), "future": 1});
    let change: Change = round_trip(known);
    assert!(matches!(change, Change::Put(_)));

    // The known vocabulary is NSID members; an unknown member-shaped tag is carried too.
    let future: Change = round_trip(json!({
        "$type": "org.example.daybook.drawer.entries.moved", "to": drawer(2),
    }));
    assert!(matches!(future, Change::Unknown(_)));
}

#[test]
fn share_is_required_on_add_entry_and_no_capability_rides_in_the_body() {
    let without_share = json!({
        "command": command(),
        "drawer": drawer(1),
        "item": {"$type": DocItem::ID, "doc": doc(4)},
    });
    assert!(serde_json::from_value::<AddEntry>(without_share.clone()).is_err());

    // The grant travels in the envelope; a capability body field is refused, not silently read.
    let mut with_capability = without_share;
    with_capability["share"] = json!({"$type": NoShare::ID, "empty": true});
    with_capability["capability"] = json!("some-cap");
    assert!(serde_json::from_value::<AddEntry>(with_capability).is_err());
}

#[test]
fn closed_vocabularies_round_trip_and_refuse_an_unknown_string() {
    for (level, spelling) in [(Level::Read, "read"), (Level::Edit, "edit")] {
        assert_eq!(serde_json::to_value(level).unwrap(), json!(spelling));
        assert_eq!(
            serde_json::from_value::<Level>(json!(spelling)).unwrap(),
            level
        );
    }
    assert!(serde_json::from_value::<Level>(json!("admin")).is_err());

    for (can, spelling) in [
        (Can::None, "none"),
        (Can::Read, "read"),
        (Can::Edit, "edit"),
    ] {
        assert_eq!(serde_json::to_value(can).unwrap(), json!(spelling));
        assert_eq!(serde_json::from_value::<Can>(json!(spelling)).unwrap(), can);
    }
    assert!(serde_json::from_value::<Can>(json!("write")).is_err());

    for (action, spelling) in [(DenyAction::Curate, "curate"), (DenyAction::Share, "share")] {
        assert_eq!(serde_json::to_value(action).unwrap(), json!(spelling));
        assert_eq!(
            serde_json::from_value::<DenyAction>(json!(spelling)).unwrap(),
            action
        );
    }
    assert!(serde_json::from_value::<DenyAction>(json!("admin")).is_err());
}

#[test]
fn member_id_round_trips_through_the_group_key_text_form() {
    let id = member(7);
    let text = GroupKey([7; 32]).to_string();
    assert_eq!(serde_json::to_value(id).unwrap(), json!(text));
    assert_eq!(serde_json::from_value::<MemberId>(json!(text)).unwrap(), id);
    assert_eq!(id.to_string(), text);
    assert_eq!(text.parse::<MemberId>().unwrap(), id);
}

#[test]
fn share_id_enforces_its_byte_bound() {
    assert_eq!(share_id().as_str(), "share-1");
    assert_eq!(serde_json::to_value(share_id()).unwrap(), json!("share-1"));
    assert!(ShareId::try_from("s".repeat(ShareId::MAX_BYTES)).is_ok());
    assert!(ShareId::try_from(String::new()).is_err());
    assert!(ShareId::try_from("s".repeat(ShareId::MAX_BYTES + 1)).is_err());
    assert!(serde_json::from_value::<ShareId>(json!("")).is_err());
    assert!(serde_json::from_value::<ShareId>(json!("s".repeat(ShareId::MAX_BYTES + 1))).is_err());
}

#[test]
fn list_entries_defaults_absent_cursor_limit_and_hold_to_zero() {
    let request: ListEntries = serde_json::from_value(json!({"drawer": drawer(1)})).unwrap();
    assert_eq!((request.after, request.limit, request.hold_ms), (0, 0, 0));
}

#[test]
fn entry_errors_round_trip_with_their_payloads() {
    round_trip::<EntryError>(json!("NotFound"));
    round_trip::<EntryError>(json!({"Denied": {"action": "curate"}}));
    round_trip::<EntryError>(json!("Unavailable"));
    round_trip::<EntryError>(json!({"SharedButNotAdded": {"share": share_id()}}));
    round_trip::<EntryError>(json!({"CommandReused": {"command": command()}}));
    round_trip::<EntryError>(json!({"CommandInFlight": {"command": command()}}));
    round_trip::<EntryError>(json!("Invalid"));
}
