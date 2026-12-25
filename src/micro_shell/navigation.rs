//! The navigation stack (ADR 032 §3): a pure model with no panels, no Dioxus and no calls, so
//! its semantics are tested as plain data. Entries name what is shown, never a rendered
//! surface; the shell validates a name against its panels before it pushes.
//!
//! With nothing pushed the shell shows home. A fresh browser deep link instead starts the
//! stack at its address. Going home is an ordinary push, so back returns to where you were.
//!
//! The model is a browser's history: `entries` plus how many of them are active. Back and
//! forward move that count; pushing discards the forward entries. Two things differ from a
//! browser, both because they are not places to return to:
//! * an **overlay** (a sheet, the compact sidebar drawer) sits only on top of the stack, and
//!   anything that leaves it (back, a push, another overlay) discards it for good, so forward
//!   never resurrects a dismissed sheet;
//! * opening another row of the list whose row is already open *replaces* that row's entry
//!   instead of stacking a second one, so back leaves the list rather than stepping through
//!   every row you glanced at. A row opened from *inside* the open one ([`Navigation::follow`])
//!   does stack, because back has to return to the page the link was on.

/// What one stack entry shows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Entry {
    /// A panel in the main position.
    Main(String),
    /// A public fragment. Only the trusted frame resolves it, never a guest.
    Address(String),
    /// A panel in the details position over the main one: one `row` of a list panel, or (with
    /// no `row`) a panel that only fills the details socket.
    Details {
        panel: String,
        row: Option<String>,
        registration: clay_mdk::Stamp,
    },
    /// A sheet: the [`Socket::Sheet`](micro_shell_manifest::Socket::Sheet) panel `.0`.
    Sheet(String),
    /// The sidebar drawer of a compact host.
    Sidebar,
}

impl Entry {
    fn is_overlay(&self) -> bool {
        matches!(self, Self::Sheet(_) | Self::Sidebar)
    }

    fn panel(&self) -> Option<&str> {
        match self {
            Self::Main(panel) | Self::Sheet(panel) | Self::Details { panel, .. } => Some(panel),
            Self::Sidebar | Self::Address(_) => None,
        }
    }
}

/// What is on top of everything else.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Overlay<'a> {
    Sheet(&'a str),
    Sidebar,
}

/// What the active entries add up to: the arrangement the frame draws.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Frame<'a> {
    /// With neither a panel nor an address selected the frame shows home.
    pub main: Option<&'a str>,
    /// The canonical URL of a public visit, or untrusted fragment awaiting resolution.
    pub address: Option<&'a str>,
    /// The panel in the details position and, for a list, the row it shows.
    pub details: Option<(&'a str, Option<&'a str>, &'a clay_mdk::Stamp)>,
    pub overlay: Option<Overlay<'a>>,
}

/// A position can be reused (preview, new branch) or shift (panel withdrawn). Its visit ID
/// cannot: a browser traversal must never reopen the wrong private row.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Visit {
    id: u64,
    entry: Entry,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Navigation {
    entries: Vec<Visit>,
    /// How many of `entries` are active: the rest are forward entries.
    active: usize,
    last_id: u64,
    /// A fresh deep link occupies the first browser slot instead of implicit home.
    base: usize,
}

impl Navigation {
    fn append(&mut self, entry: Entry) {
        self.last_id += 1;
        self.entries.push(Visit {
            id: self.last_id,
            entry,
        });
        self.active = self.entries.len();
    }

    pub(super) fn start_at(&mut self, address: String) {
        self.push(Entry::Address(address));
        self.base = self.active;
    }

    pub(super) fn current(&self) -> u64 {
        self.entries[..self.active]
            .last()
            .map_or(0, |visit| visit.id)
    }

    pub(super) fn position(&self, id: u64) -> Option<usize> {
        if id == 0 {
            return (self.base == 0).then_some(0);
        }
        self.entries
            .binary_search_by_key(&id, |v| v.id)
            .ok()
            .map(|i| i + 1)
    }

    pub(super) fn traverse(&mut self, position: usize) {
        if self.entries.last().is_some_and(|v| v.entry.is_overlay())
            && position < self.entries.len()
        {
            self.entries.pop();
        }
        self.active = position;
    }

    /// The host can see only public addresses, even when several pushes reached us at once.
    pub(super) fn visits(&self) -> impl Iterator<Item = (u64, Option<&str>)> {
        let mut address = None;
        self.entries[..self.active].iter().map(move |visit| {
            match &visit.entry {
                Entry::Address(fragment) => address = Some(fragment.as_str()),
                Entry::Main(_) => address = None,
                _ => {}
            }
            (visit.id, address)
        })
    }

    /// Leave where the stack is for somewhere new: the forward entries go, and so does an overlay
    /// (see the module docs).
    fn depart(&mut self) {
        self.entries.truncate(self.active);
        if self.entries.last().is_some_and(|v| v.entry.is_overlay()) {
            self.entries.pop();
        }
        self.active = self.entries.len();
    }

    /// Show `entry` over what is shown, as a link in it does: back returns to that, even when both
    /// are rows of one list. Following a link to what is already shown moves nothing.
    pub fn follow(&mut self, entry: Entry) {
        self.depart();
        if self.entries.last().map(|v| &v.entry) != Some(&entry) {
            self.append(entry);
        }
    }

    /// Show `entry`, replacing the open row when it is another row of the same list.
    pub fn push(&mut self, entry: Entry) {
        self.depart();
        if let (
            Some(Entry::Details {
                panel,
                row: Some(_),
                ..
            }),
            Entry::Details {
                panel: next,
                row: Some(_),
                ..
            },
        ) = (self.entries.last().map(|v| &v.entry), &entry)
            && panel == next
        {
            self.entries.pop();
        }
        self.append(entry);
    }

    /// Whether back has somewhere to go: this is what enables the rack's back button.
    pub fn can_back(&self) -> bool {
        self.active > self.base
    }

    /// Whether forward has an entry back left: this is what enables the rack's forward button.
    pub fn can_forward(&self) -> bool {
        self.active < self.entries.len()
    }

    /// Step back, or dismiss the overlay on top. `false` when there is nothing to go back to.
    pub fn back(&mut self) -> bool {
        if !self.can_back() {
            return false;
        }
        self.traverse(self.active - 1);
        true
    }

    /// Step forward over an entry back left. `false` when there is none.
    pub fn forward(&mut self) -> bool {
        if self.active == self.entries.len() {
            return false;
        }
        self.active += 1;
        true
    }

    /// Dismiss the overlay on top, if it is a sheet. `false` when none is.
    pub fn close_sheet(&mut self) -> bool {
        if matches!(self.active_entries().next_back(), Some(Entry::Sheet(_))) {
            return self.back();
        }
        false
    }

    /// Drop every entry that names a panel `exists` rejects (a sheet goes with its panel), then
    /// keep the active/forward split where it was for the entries that remain.
    pub fn retain_panels(&mut self, exists: impl Fn(&str, Option<&clay_mdk::Stamp>) -> bool) {
        let mut position = 0;
        let mut active = 0;
        self.entries.retain(|visit| {
            // A private row belongs to the exact registration that opened it,
            // never to a later winner of the same collection key.
            let keep = match &visit.entry {
                Entry::Details {
                    panel,
                    registration,
                    ..
                } => exists(panel, Some(registration)),
                entry => entry.panel().is_none_or(|key| exists(key, None)),
            };
            if position < self.active && keep {
                active += 1;
            }
            position += 1;
            keep
        });
        self.active = active;
    }

    fn active_entries(&self) -> impl DoubleEndedIterator<Item = &Entry> {
        self.entries[..self.active].iter().map(|v| &v.entry)
    }

    /// The arrangement the active entries add up to.
    pub fn frame(&self) -> Frame<'_> {
        let mut frame = Frame::default();
        for entry in self.active_entries() {
            match entry {
                Entry::Main(panel) => {
                    frame = Frame {
                        main: Some(panel),
                        ..Frame::default()
                    };
                }
                Entry::Address(address) => {
                    frame = Frame {
                        address: Some(address),
                        ..Frame::default()
                    };
                }
                Entry::Details {
                    panel,
                    row,
                    registration,
                } => frame.details = Some((panel, row.as_deref(), registration)),
                Entry::Sheet(panel) => frame.overlay = Some(Overlay::Sheet(panel)),
                Entry::Sidebar => frame.overlay = Some(Overlay::Sidebar),
            }
        }
        frame
    }

    /// The row `panel` has open in the details position, if it has one.
    pub fn opened(&self, panel: &str) -> Option<&str> {
        match self.frame().details {
            Some((open, row, _)) if open == panel => row,
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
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
        navigation
            .retain_panels(|key, stamp| key == "settings" && stamp.is_none_or(|s| s == &rival));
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
}
