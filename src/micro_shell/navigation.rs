//! The navigation stack (ADR 032 §3): a pure model with no panels, no Dioxus and no calls, so
//! its semantics are tested as plain data. Entries name what is shown, never a rendered
//! surface; the shell validates a name against its panels before it pushes.
//!
//! The base of every stack is implicit: with nothing pushed the shell shows the home panel, so
//! going home is an ordinary push of its panel and back from it returns to where you were.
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
    /// A panel in the details position over the main one: one `row` of a list panel, or (with
    /// no `row`) a panel that only fills the details socket.
    Details { panel: String, row: Option<String> },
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
            Self::Sidebar => None,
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
    /// The panel in the main position; `None` is the home panel.
    pub main: Option<&'a str>,
    /// The panel in the details position and, for a list, the row it shows.
    pub details: Option<(&'a str, Option<&'a str>)>,
    pub overlay: Option<Overlay<'a>>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Navigation {
    entries: Vec<Entry>,
    /// How many of `entries` are active: the rest are forward entries.
    active: usize,
}

impl Navigation {
    /// Leave where the stack is for somewhere new: the forward entries go, and so does an overlay
    /// (see the module docs).
    fn depart(&mut self) {
        self.entries.truncate(self.active);
        if self.entries.last().is_some_and(Entry::is_overlay) {
            self.entries.pop();
        }
        self.active = self.entries.len();
    }

    /// Show `entry` over what is shown, as a link in it does: back returns to that, even when both
    /// are rows of one list. Following a link to what is already shown moves nothing.
    pub fn follow(&mut self, entry: Entry) {
        self.depart();
        if self.entries.last() != Some(&entry) {
            self.entries.push(entry);
        }
        self.active = self.entries.len();
    }

    /// Show `entry`, replacing the open row when it is another row of the same list.
    pub fn push(&mut self, entry: Entry) {
        self.depart();
        match (self.entries.last_mut(), &entry) {
            (
                Some(Entry::Details { panel, row }),
                Entry::Details {
                    panel: next,
                    row: next_row,
                },
            ) if panel == next && row.is_some() && next_row.is_some() => {
                row.clone_from(next_row);
            }
            _ => self.entries.push(entry),
        }
        self.active = self.entries.len();
    }

    /// Whether back has somewhere to go: this is what enables the rack's back button.
    pub fn can_back(&self) -> bool {
        self.active > 0
    }

    /// Whether forward has an entry back left: this is what enables the rack's forward button.
    pub fn can_forward(&self) -> bool {
        self.active < self.entries.len()
    }

    /// Step back, or dismiss the overlay on top. `false` when there is nothing to go back to.
    pub fn back(&mut self) -> bool {
        if self.active == 0 {
            return false;
        }
        if self.entries[self.active - 1].is_overlay() {
            self.entries.truncate(self.active - 1);
            self.active -= 1;
        } else {
            self.active -= 1;
        }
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
        if matches!(self.active_entries().last(), Some(Entry::Sheet(_))) {
            return self.back();
        }
        false
    }

    /// Drop every entry that names a panel `exists` rejects (a sheet goes with its panel), then
    /// keep the active/forward split where it was for the entries that remain.
    pub fn retain_panels(&mut self, exists: impl Fn(&str) -> bool) {
        let mut position = 0;
        let mut active = 0;
        self.entries.retain(|entry| {
            let keep = entry.panel().is_none_or(&exists);
            if position < self.active && keep {
                active += 1;
            }
            position += 1;
            keep
        });
        self.active = active;
    }

    fn active_entries(&self) -> &[Entry] {
        &self.entries[..self.active]
    }

    /// The arrangement the active entries add up to.
    pub fn frame(&self) -> Frame<'_> {
        let mut frame = Frame::default();
        for entry in self.active_entries() {
            match entry {
                Entry::Main(panel) => {
                    frame.main = Some(panel);
                    frame.details = None;
                }
                Entry::Details { panel, row } => frame.details = Some((panel, row.as_deref())),
                Entry::Sheet(panel) => frame.overlay = Some(Overlay::Sheet(panel)),
                Entry::Sidebar => frame.overlay = Some(Overlay::Sidebar),
            }
        }
        frame
    }

    /// The row `panel` has open in the details position, if it has one.
    pub fn opened(&self, panel: &str) -> Option<&str> {
        match self.frame().details {
            Some((open, row)) if open == panel => row,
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
        navigation.retain_panels(|panel| panel != "picker");
        assert_eq!(navigation.frame().overlay, None);
        assert_eq!(navigation.opened("settings"), Some("a"));
        navigation.back();
        navigation.retain_panels(|panel| panel != "settings");
        // The forward entry named the vanished panel too.
        assert!(!navigation.forward());
        assert_eq!(navigation.frame(), Frame::default());
    }
}
