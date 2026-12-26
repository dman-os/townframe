use super::*;

fn main(panel: &str) -> Entry {
    Entry::Main(panel.into())
}

fn row(panel: &str, row: &str) -> Entry {
    Entry::Details {
        panel: panel.into(),
        row: Some(row.into()),
        registration: clay_mdk::Stamp {
            lamport: 1,
            writer: clay_mdk::WriterId::from_encoded(b"owner"),
        },
    }
}

#[test]
fn an_empty_stack_shows_home_and_has_nowhere_to_go_back() {
    let mut navigation = Navigation::default();
    assert_eq!(navigation.frame(), Frame::default());
    assert!(!navigation.can_back());
    assert!(!navigation.can_forward());
    assert!(!navigation.back());
    assert!(!navigation.forward());
}

#[test]
fn can_forward_follows_the_entries_back_left() {
    let mut navigation = Navigation::default();
    navigation.push(main("a"));
    navigation.push(main("b"));
    assert!(navigation.can_back() && !navigation.can_forward());
    navigation.back();
    assert!(navigation.can_back() && navigation.can_forward());
    navigation.back();
    assert!(!navigation.can_back() && navigation.can_forward());
    navigation.forward();
    navigation.forward();
    assert!(!navigation.can_forward());
    // A push discards what back left, and a dismissed sheet is never a forward entry.
    navigation.back();
    navigation.push(Entry::Sheet("picker".into()));
    navigation.back();
    assert!(!navigation.can_forward());
}

#[test]
fn back_and_forward_walk_the_pushed_entries() {
    let mut navigation = Navigation::default();
    navigation.push(main("settings"));
    navigation.push(row("settings", "counter"));
    assert_eq!(navigation.opened("settings"), Some("counter"));
    assert_eq!(navigation.opened("files"), None);
    assert!(navigation.back());
    assert_eq!(navigation.frame().main, Some("settings"));
    assert_eq!(navigation.frame().details, None);
    assert!(navigation.back());
    assert_eq!(navigation.frame(), Frame::default());
    assert!(!navigation.can_back());
    assert!(navigation.forward());
    assert!(navigation.forward());
    assert_eq!(navigation.opened("settings"), Some("counter"));
    assert!(!navigation.forward());
}

#[test]
fn a_push_discards_the_forward_entries() {
    let mut navigation = Navigation::default();
    navigation.push(main("a"));
    navigation.push(main("b"));
    navigation.back();
    navigation.push(main("c"));
    assert!(!navigation.forward());
    navigation.back();
    assert_eq!(navigation.frame().main, Some("a"));
}

#[test]
fn opening_another_row_of_the_open_list_replaces_the_row() {
    let mut navigation = Navigation::default();
    navigation.push(main("settings"));
    navigation.push(row("settings", "a"));
    navigation.push(row("settings", "b"));
    assert_eq!(navigation.opened("settings"), Some("b"));
    // One back leaves the details, not the previous row.
    navigation.back();
    assert_eq!(navigation.frame().details, None);
    assert_eq!(navigation.frame().main, Some("settings"));
}

/// A list row previews: it replaces the row beside it. A link in the open row is followed: it
/// stacks, and back returns to the page it was on, at every depth.
#[test]
fn a_link_in_the_open_row_stacks_and_a_row_of_the_list_replaces() {
    let mut navigation = Navigation::default();
    navigation.push(main("drawers"));
    navigation.push(row("drawers", "a"));
    navigation.follow(row("drawers", "x"));
    assert_eq!(navigation.opened("drawers"), Some("x"));
    // Previewing Y from the list replaces X, and leaves A under it.
    navigation.push(row("drawers", "y"));
    navigation.back();
    assert_eq!(navigation.opened("drawers"), Some("a"));
    // Back left Y as a forward entry; following a link from A discards it.
    navigation.follow(row("drawers", "z"));
    assert!(!navigation.can_forward());
    navigation.back();
    navigation.back();
    assert_eq!(navigation.frame().main, Some("drawers"));
    assert_eq!(navigation.frame().details, None);
}

/// The context over a page is not a place: back dismisses it before it leaves the page, a link
/// followed from it takes its place, and forward never revives it.
#[test]
fn a_link_followed_from_a_sheet_dismisses_the_sheet() {
    let mut navigation = Navigation::default();
    navigation.push(main("drawers"));
    navigation.push(row("drawers", "x"));
    navigation.push(Entry::Sheet("context".into()));
    navigation.back();
    assert_eq!(navigation.opened("drawers"), Some("x"));
    assert!(!navigation.can_forward());

    navigation.push(Entry::Sheet("context".into()));
    navigation.follow(row("drawers", "x-pinned"));
    assert_eq!(navigation.frame().overlay, None);
    navigation.back();
    assert_eq!(navigation.opened("drawers"), Some("x"));
    assert_eq!(navigation.frame().overlay, None);
    // A link to the page it is on is not another step back.
    navigation.follow(row("drawers", "x"));
    navigation.back();
    assert_eq!(navigation.opened("drawers"), None);
}

#[test]
fn a_new_winner_for_the_same_key_cannot_inherit_an_open_or_forward_row() {
    let mut navigation = Navigation::default();
    navigation.push(Entry::Address("#/tool/demo".into()));
    navigation.push(row("settings", "private"));
    navigation.follow(row("settings", "forward"));
    navigation.back();
    assert_eq!(navigation.opened("settings"), Some("private"));
    // A different registration still supplies the same key.
    let rival = clay_mdk::Stamp {
        lamport: 1,
        writer: clay_mdk::WriterId::from_encoded(b"rival"),
    };
    navigation.retain_panels(|key, stamp| key == "settings" && stamp.is_none_or(|s| s == &rival));
    assert_eq!(navigation.opened("settings"), None);
    assert!(!navigation.can_forward());
    assert_eq!(navigation.frame().address, Some("#/tool/demo"));
}

#[test]
fn an_address_is_an_independent_main_destination_not_a_panel() {
    let mut navigation = Navigation::default();
    navigation.push(main("settings"));
    navigation.push(row("settings", "private"));
    navigation.push(Entry::Address("#/tool/demo".into()));
    assert_eq!(
        navigation.frame(),
        Frame {
            address: Some("#/tool/demo"),
            ..Frame::default()
        }
    );
    navigation.push(main("files"));
    assert_eq!(navigation.frame().address, None);
    navigation.back();
    navigation.back();
    assert_eq!(navigation.opened("settings"), Some("private"));
    navigation.retain_panels(|_, _| false);
    assert_eq!(navigation.frame(), Frame::default());
    assert!(navigation.forward());
    assert_eq!(navigation.frame().address, Some("#/tool/demo"));
    assert!(!navigation.forward());
}

#[test]
fn a_new_main_panel_clears_the_details_of_the_old_one() {
    let mut navigation = Navigation::default();
    navigation.push(main("settings"));
    navigation.push(row("settings", "a"));
    navigation.push(main("files"));
    assert_eq!(navigation.frame().main, Some("files"));
    assert_eq!(navigation.frame().details, None);
    navigation.back();
    assert_eq!(navigation.opened("settings"), Some("a"));
}

#[test]
fn back_dismisses_a_sheet_and_forward_does_not_bring_it_back() {
    let mut navigation = Navigation::default();
    navigation.push(main("editor"));
    navigation.push(Entry::Sheet("picker".into()));
    assert_eq!(navigation.frame().overlay, Some(Overlay::Sheet("picker")));
    assert!(navigation.can_back());
    assert!(navigation.back());
    assert_eq!(navigation.frame().overlay, None);
    assert_eq!(navigation.frame().main, Some("editor"));
    assert!(!navigation.forward());
}

#[test]
fn closing_a_sheet_is_a_back_that_only_a_sheet_answers() {
    let mut navigation = Navigation::default();
    navigation.push(main("editor"));
    assert!(!navigation.close_sheet());
    assert_eq!(navigation.frame().main, Some("editor"));
    navigation.push(Entry::Sheet("picker".into()));
    assert!(navigation.close_sheet());
    assert_eq!(navigation.frame().overlay, None);
    navigation.push(Entry::Sidebar);
    assert!(!navigation.close_sheet());
    assert_eq!(navigation.frame().overlay, Some(Overlay::Sidebar));
}

#[test]
fn leaving_for_another_panel_dismisses_the_overlay() {
    let mut navigation = Navigation::default();
    navigation.push(Entry::Sidebar);
    navigation.push(main("settings"));
    assert_eq!(navigation.frame().overlay, None);
    navigation.back();
    // Back from the panel returns to home, not to the drawer.
    assert_eq!(navigation.frame(), Frame::default());
    assert!(!navigation.can_back());
    navigation.push(Entry::Sheet("a".into()));
    navigation.push(Entry::Sheet("b".into()));
    assert_eq!(navigation.frame().overlay, Some(Overlay::Sheet("b")));
    navigation.back();
    assert_eq!(navigation.frame().overlay, None);
}

#[test]
fn a_vanished_panel_takes_its_entries_and_sheets_with_it() {
    let mut navigation = Navigation::default();
    navigation.push(main("settings"));
    navigation.push(row("settings", "a"));
    navigation.push(Entry::Sheet("picker".into()));
    navigation.retain_panels(|panel, _| panel != "picker");
    assert_eq!(navigation.frame().overlay, None);
    assert_eq!(navigation.opened("settings"), Some("a"));
    navigation.back();
    navigation.retain_panels(|panel, _| panel != "settings");
    // The forward entry named the vanished panel too.
    assert!(!navigation.forward());
    assert_eq!(navigation.frame(), Frame::default());
}
