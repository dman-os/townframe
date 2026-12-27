//! The browser mirrors one local navigation stack (ADR 092 §6). Only a document-local
//! visit number and an optional public fragment cross the host boundary.
use std::cell::RefCell;
use std::rc::Rc;
use std::rc::Weak;

use dioxus::prelude::try_consume_context;
use tokio::sync::watch;

use crate::Shell;
use crate::State;
use crate::navigation::Entry;
use crate::navigation::Navigation;

/// Host writes. `None` removes the fragment without changing the path or search.
#[derive(Debug, PartialEq)]
pub enum Command {
    Push(u64, Option<String>),
    Replace(u64, Option<String>),
    Go(i32),
}

/// The browser has no delete operation. Keep the physical slots, including any dismissed
/// overlays and withdrawn panels, so that a shell traversal can step over them in one go.
#[derive(Default)]
struct Driver {
    slots: Vec<u64>,
    cursor: usize,
    /// `go` is asynchronous. Its popstate acknowledges a shell move, not a new navigation.
    pending: Option<u64>,
}

impl Driver {
    fn go(&mut self, to: usize) -> Vec<Command> {
        if to == self.cursor {
            return vec![];
        }
        self.pending = Some(self.slots[to]);
        vec![Command::Go(to as i32 - self.cursor as i32)]
    }

    fn arrive(&mut self, nav: &mut Navigation, id: Option<u64>, hash: &str) -> Vec<Command> {
        if let Some(id) = id {
            let previous = self.cursor;
            let Ok(slot) = self.slots.binary_search(&id) else {
                // A replaced preview discarded its forward branch. The browser may still
                // have the next slot, but it no longer names any local visit.
                return vec![Command::Go(-1)];
            };
            self.cursor = slot;
            if self.pending.take() == Some(id) {
                return self.sync(nav);
            }
            if let Some(position) = nav.position(id) {
                nav.traverse(position);
                return vec![];
            }
            // Forward cannot resurrect an overlay; skip dead slots in the direction of
            // travel, or return to the live page if there is no destination beyond them.
            let live = |&i: &usize| nav.position(self.slots[i]).is_some();
            let next = if slot < previous {
                (0..slot).rev().find(live)
            } else {
                (slot + 1..self.slots.len()).find(live)
            };
            // The browser initiated this traversal. Commit the destination here, before
            // treating the second popstate as an acknowledgement of our corrective go().
            if let Some(to) = next {
                nav.traverse(nav.position(self.slots[to]).expect("a live destination"));
                return self.go(to);
            }
            return self.go(previous);
        }

        // Fresh page or manual hash edit. The browser has already made this slot. Do not
        // parse routes here or ever interpret an address as a panel key or row token.
        self.pending = None;
        let address = hash.starts_with("#/").then(|| hash.to_owned());
        if self.slots.is_empty() {
            if let Some(fragment) = &address {
                nav.start_at(fragment.clone());
            }
        } else {
            let entry = match &address {
                Some(fragment) => Entry::Address(fragment.clone()),
                None => Entry::Main(micro_shell_manifest::ID.into()),
            };
            nav.push(entry);
            self.slots.truncate(self.cursor + 1);
        }
        self.cursor = self.slots.len();
        self.slots.push(nav.current());
        vec![Command::Replace(nav.current(), address)]
    }

    fn sync(&mut self, nav: &Navigation) -> Vec<Command> {
        if self.pending.is_some() || self.slots[self.cursor] == nav.current() {
            return vec![];
        }
        if let Ok(to) = self.slots.binary_search(&nav.current()) {
            return self.go(to);
        }

        // A watch notification can cover several pushes. Find the last shared visit and
        // write each new step, replacing rather than pushing over a preview or overlay.
        let mut parent = 0;
        let mut commands = Vec::new();
        for (id, address) in nav.visits() {
            if let Ok(slot) = self.slots.binary_search(&id) {
                parent = slot;
                continue;
            }
            let replace =
                self.cursor == parent + 1 && nav.position(self.slots[self.cursor]).is_none();
            if !replace && self.cursor != parent {
                return self.go(parent);
            }
            self.slots.truncate(parent + 1);
            self.slots.push(id);
            self.cursor = parent + 1;
            parent = self.cursor;
            let write = if replace {
                Command::Replace
            } else {
                Command::Push
            };
            commands.push(write(id, address.map(str::to_owned)));
        }
        commands
    }
}

/// The context belongs to the host, not the frame (which remounts at breakpoints).
#[derive(Clone)]
pub struct History {
    controls: bool,
    tab: Rc<RefCell<Tab>>,
    apply: Rc<dyn Fn(Command)>,
}

#[derive(Default)]
struct Tab {
    state: Weak<watch::Sender<State>>,
    driver: Driver,
    initial: String,
}

impl History {
    pub fn new(controls: bool, initial: String, apply: impl Fn(Command) + 'static) -> Self {
        Self {
            controls,
            tab: Rc::new(RefCell::new(Tab {
                initial,
                ..Tab::default()
            })),
            apply: Rc::new(apply),
        }
    }

    /// Report the current browser slot. A visit number is meaningful only in the document
    /// that wrote it. On reload the host supplies just the fragment.
    pub fn arrive(&self, id: Option<u64>, hash: String) {
        let bound = self.tab.borrow().state.upgrade();
        let Some(state) = bound else {
            self.tab.borrow_mut().initial = hash;
            return;
        };
        let mut commands = Vec::new();
        state.send_if_modified(|state| {
            let nav = &mut state.navigation;
            let before = nav.current();
            commands = self.tab.borrow_mut().driver.arrive(nav, id, &hash);
            before != nav.current()
        });
        for command in commands {
            (self.apply)(command);
        }
    }

    fn sync(&self, state: &Rc<watch::Sender<State>>) {
        let weak = Rc::downgrade(state);
        if !self.tab.borrow().state.ptr_eq(&weak) {
            let initial = {
                let mut tab = self.tab.borrow_mut();
                tab.state = weak;
                tab.driver = Driver::default();
                std::mem::take(&mut tab.initial)
            };
            self.arrive(None, initial);
            return;
        }
        let commands = self
            .tab
            .borrow_mut()
            .driver
            .sync(&state.borrow().navigation);
        for command in commands {
            (self.apply)(command);
        }
    }
}

pub(super) fn browser_controls() -> bool {
    try_consume_context::<History>().is_some_and(|history| history.controls)
}

/// Frame already observes the shell watch. Read its current value here, not a second
/// subscription or a snapshot captured while `history.go` was still outstanding.
pub(super) fn use_history(shell: &Shell) {
    if let Some(history) = try_consume_context::<History>() {
        history.sync(&shell.state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOOL: &str = "#/tool/org.example.demo";

    fn row(token: &str) -> Entry {
        Entry::Details {
            panel: "private.panel".into(),
            row: Some(token.into()),
            registration: clay_mdk::Stamp {
                lamport: 1,
                writer: clay_mdk::WriterId::from_encoded(b"owner"),
            },
        }
    }

    #[test]
    fn a_remounted_frame_keeps_private_visits_but_a_fresh_tab_uses_only_the_hash() {
        let writes = Rc::new(RefCell::new(Vec::new()));
        let record = Rc::clone(&writes);
        let tab = History::new(true, String::new(), move |cmd| {
            record.borrow_mut().push(cmd)
        });
        tab.arrive(None, TOOL.into()); // Before the frame is ready.
        let state = Rc::new(watch::channel(State::default()).0);
        tab.sync(&state);
        state.send_modify(|s| s.navigation.push(row("token")));
        tab.sync(&state);
        tab.clone().sync(&state);
        assert_eq!(
            *writes.borrow(),
            [
                Command::Replace(1, Some(TOOL.into())),
                Command::Push(2, Some(TOOL.into()))
            ]
        );
        tab.arrive(Some(1), TOOL.into());
        assert_eq!(state.borrow().navigation.frame().details, None);
        tab.arrive(Some(2), TOOL.into());
        assert_eq!(
            state.borrow().navigation.opened("private.panel"),
            Some("token")
        );
        assert_eq!(writes.borrow().len(), 2);

        let reloaded = Rc::new(watch::channel(State::default()).0);
        History::new(true, TOOL.into(), |_| {}).sync(&reloaded);
        assert_eq!(reloaded.borrow().navigation.frame().address, Some(TOOL));
        assert_eq!(reloaded.borrow().navigation.frame().details, None);
    }

    #[test]
    fn private_previews_replace_links_push_and_traversal_never_echoes() {
        let mut nav = Navigation::default();
        let mut driver = Driver::default();
        assert_eq!(
            driver.arrive(&mut nav, None, ""),
            vec![Command::Replace(0, None)]
        );
        nav.push(Entry::Main("private.panel".into()));
        nav.push(row("token-a"));
        assert_eq!(
            driver.sync(&nav),
            vec![Command::Push(1, None), Command::Push(2, None)]
        );
        nav.push(row("token-b"));
        assert_eq!(driver.sync(&nav), vec![Command::Replace(3, None)]);
        nav.follow(row("token-c"));
        assert_eq!(driver.sync(&nav), vec![Command::Push(4, None)]);
        assert!(driver.arrive(&mut nav, Some(3), "").is_empty());
        assert_eq!(nav.opened("private.panel"), Some("token-b"));
        assert!(driver.sync(&nav).is_empty());
        assert!(driver.arrive(&mut nav, Some(4), "").is_empty());
        assert_eq!(nav.opened("private.panel"), Some("token-c"));
        nav.back();
        assert_eq!(driver.sync(&nav), vec![Command::Go(-1)]);
        assert!(driver.arrive(&mut nav, Some(3), "").is_empty());
        nav.forward();
        assert_eq!(driver.sync(&nav), vec![Command::Go(1)]);
        assert!(driver.arrive(&mut nav, Some(4), "").is_empty());
    }

    #[test]
    fn fresh_load_and_manual_fragments_go_only_to_the_address_resolver() {
        let mut nav = Navigation::default();
        let mut driver = Driver::default();
        assert_eq!(
            driver.arrive(&mut nav, None, TOOL),
            vec![Command::Replace(1, Some(TOOL.into()))]
        );
        assert_eq!(nav.frame().address, Some(TOOL));
        assert!(!nav.can_back());
        let bad = "#/view/not%ZZcanonical";
        assert_eq!(
            driver.arrive(&mut nav, None, bad),
            vec![Command::Replace(2, Some(bad.into()))]
        );
        assert_eq!(nav.frame().address, Some(bad));
        assert!(driver.arrive(&mut nav, Some(2), bad).is_empty());
        assert!(driver.arrive(&mut nav, Some(1), TOOL).is_empty());
        assert_eq!(nav.frame().address, Some(TOOL));
        assert_eq!(
            driver.arrive(&mut nav, None, "#private.panel/token"),
            vec![Command::Replace(3, None)]
        );
        assert_eq!(nav.frame().address, None);
        assert_eq!(nav.frame().details, None);
        assert!(!nav.can_forward());
    }

    #[test]
    fn back_skips_a_withdrawn_panel_without_reopening_it_or_the_wrong_visit() {
        let mut nav = Navigation::default();
        let mut driver = Driver::default();
        driver.arrive(&mut nav, None, "");
        nav.push(Entry::Address(TOOL.into()));
        nav.push(Entry::Main("gone".into()));
        nav.push(Entry::Main("editor".into()));
        driver.sync(&nav);
        nav.retain_panels(|panel, _| panel != "gone");
        assert_eq!(driver.arrive(&mut nav, Some(2), ""), vec![Command::Go(-1)]);
        assert!(driver.arrive(&mut nav, Some(1), TOOL).is_empty());
        assert_eq!(nav.frame().address, Some(TOOL));
        nav.forward();
        assert_eq!(driver.sync(&nav), vec![Command::Go(2)]);
        assert!(driver.arrive(&mut nav, Some(3), "").is_empty());
        assert_eq!(nav.frame().main, Some("editor"));
    }

    #[test]
    fn a_shell_push_during_asynchronous_back_branches_at_the_arrival() {
        let mut nav = Navigation::default();
        let mut driver = Driver::default();
        driver.arrive(&mut nav, None, "");
        nav.push(Entry::Address(TOOL.into()));
        nav.push(Entry::Main("editor".into()));
        driver.sync(&nav);
        nav.back();
        assert_eq!(driver.sync(&nav), vec![Command::Go(-1)]);
        nav.push(Entry::Main("settings".into()));
        assert!(driver.sync(&nav).is_empty());
        assert_eq!(
            driver.arrive(&mut nav, Some(1), TOOL),
            vec![Command::Push(3, None)]
        );
        assert_eq!(nav.frame().main, Some("settings"));
        assert!(!nav.can_forward());
    }

    #[test]
    fn back_dismisses_overlays_and_a_destination_replaces_an_open_overlay() {
        let mut nav = Navigation::default();
        let mut driver = Driver::default();
        driver.arrive(&mut nav, None, "");
        nav.push(Entry::Address(TOOL.into()));
        assert_eq!(driver.sync(&nav), vec![Command::Push(1, Some(TOOL.into()))]);
        nav.push(Entry::Sheet("private.sheet".into()));
        assert_eq!(driver.sync(&nav), vec![Command::Push(2, Some(TOOL.into()))]);
        assert!(driver.arrive(&mut nav, Some(1), TOOL).is_empty());
        assert_eq!(nav.frame().overlay, None);
        assert_eq!(nav.frame().address, Some(TOOL));
        assert!(!nav.can_forward());
        assert_eq!(
            driver.arrive(&mut nav, Some(2), TOOL),
            vec![Command::Go(-1)]
        );
        assert!(driver.arrive(&mut nav, Some(1), TOOL).is_empty());
        nav.push(Entry::Sidebar);
        assert_eq!(driver.sync(&nav), vec![Command::Push(3, Some(TOOL.into()))]);
        nav.push(Entry::Main("editor".into()));
        assert_eq!(driver.sync(&nav), vec![Command::Replace(4, None)]);
        assert!(driver.arrive(&mut nav, Some(1), TOOL).is_empty());
        assert_eq!(nav.frame().address, Some(TOOL));
    }
}
