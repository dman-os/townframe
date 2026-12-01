//! The naive oracle of the Keyhive boundary: a monitor that watches every command the machine
//! issues and every answer the driver gives, and keeps the dumbest possible model of the world
//! (sets and maps, no cleverness) to check each law against. It shares no code with the machine.
//! A failure names the law in its message, which the planted-bug tests rely on.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::*;

/// The operation whose transaction is open.
struct Tx {
    ticket: Option<Ticket>,
    /// The session whose contact card the operation takes.
    card: Option<SessionId>,
    /// The document the operation founds.
    founds: Option<DocId>,
    events: Vec<(EventId, Option<SessionId>)>,
    prekeys: usize,
}

pub(super) struct Oracle {
    floor: usize,
    level: usize,
    trapped: bool,
    /// The exclusive lock is held, from `AcquireLock` to `ReleaseLock`.
    exclusive: bool,
    tx_open: bool,
    tx: Option<Tx>,
    /// Keyhive's memory holds changes the database does not: from a run's answer to the commit
    /// or the reopen.
    dirty: bool,
    /// The operation's run ended well, so a commit may be issued.
    ran_ok: bool,
    loaded: BTreeSet<DocId>,
    hydrating: BTreeSet<DocId>,
    /// Preparations holding the shared lock, with their document.
    enc: BTreeMap<u64, DocId>,
    /// Keyhive calls out (encrypt, decrypt, apply) with their document: they hold the shared
    /// lock while out, and nothing else does.
    dec: BTreeMap<u64, DocId>,
    /// Serves out, which hold the shared lock like the calls above.
    serving: BTreeSet<u64>,
    /// The calls the sim asked a serve with, answered once each (law 11).
    serve_asks: BTreeSet<u64>,
    /// Applies out, with their document (law 10).
    applying: BTreeMap<u64, DocId>,
    /// Preparations settled as applied, whose apply has not been issued.
    apply_pending: BTreeSet<u64>,
    token_epoch: BTreeMap<u64, u64>,
    token_events: BTreeMap<u64, Vec<EventId>>,
    landed: BTreeSet<u64>,
    connected: BTreeSet<SessionId>,
    source: BTreeMap<EventId, Option<SessionId>>,
    granted: BTreeMap<SessionId, BTreeSet<EventId>>,
    delivered: BTreeSet<(SessionId, EventId)>,
    /// Sessions that were connected when an event committed and still owe an answer for it.
    owed: BTreeSet<(SessionId, EventId)>,
    committed_tickets: BTreeSet<Ticket>,
    /// Documents whose founding committed and that keyhive still holds loaded (law 13).
    founded: BTreeSet<DocId>,
    /// Sessions whose contact card committed while they were open (law 12).
    cards: BTreeSet<SessionId>,
    /// Documents whose keyhive memory may be behind the rows, because a preparation that carried
    /// CGKA operations was dropped (its commit may have landed all the same): they are evicted
    /// before anything else is asked of them (law 14).
    reload_owed: BTreeSet<DocId>,
}

impl Oracle {
    pub fn new(floor: usize) -> Self {
        Self {
            floor,
            level: floor,
            trapped: false,
            exclusive: false,
            tx_open: false,
            tx: None,
            dirty: false,
            ran_ok: false,
            loaded: BTreeSet::new(),
            hydrating: BTreeSet::new(),
            enc: BTreeMap::new(),
            dec: BTreeMap::new(),
            serving: BTreeSet::new(),
            serve_asks: BTreeSet::new(),
            applying: BTreeMap::new(),
            apply_pending: BTreeSet::new(),
            token_epoch: BTreeMap::new(),
            token_events: BTreeMap::new(),
            landed: BTreeSet::new(),
            connected: BTreeSet::new(),
            source: BTreeMap::new(),
            granted: BTreeMap::new(),
            delivered: BTreeSet::new(),
            owed: BTreeSet::new(),
            committed_tickets: BTreeSet::new(),
            founded: BTreeSet::new(),
            cards: BTreeSet::new(),
            reload_owed: BTreeSet::new(),
        }
    }

    /// Whether the session's contact card committed while it was open.
    pub fn has_card(&self, session: SessionId) -> bool {
        self.cards.contains(&session)
    }

    /// Whether the machine issued a [`Command::Trap`].
    pub fn trapped(&self) -> bool {
        self.trapped
    }

    pub fn level(&self) -> usize {
        self.level
    }

    pub fn set_level(&mut self, level: usize) {
        self.level = level;
    }

    pub fn landed(&mut self, token: u64) {
        self.landed.insert(token);
    }

    pub fn session_opened(&mut self, session: SessionId) {
        self.connected.insert(session);
    }

    pub fn session_closed(&mut self, session: SessionId) {
        self.connected.remove(&session);
        self.cards.remove(&session);
        self.owed.retain(|(s, _)| *s != session);
    }

    // ── commands ────────────────────────────────────────────────────────────────────────────

    /// Check a command the machine issued against the laws, and record what it means.
    pub fn on_command(&mut self, command: &Command) {
        assert!(!self.trapped, "{command:?} was issued after a trap (law 7)");
        // a keyhive call: not during a locked operation (law 3), never on an instance that
        // holds what the database does not (law 2)
        let keyhive_call = |this: &Self, what: &str| {
            assert!(
                !this.exclusive,
                "{what} runs while the lock is exclusive (law 3)"
            );
            assert!(
                !this.dirty,
                "{what} runs on an instance that was not reopened after a failure (law 2)"
            );
        };
        match command {
            Command::Hydrate { doc, .. } => {
                keyhive_call(self, "a hydration");
                assert!(
                    !self.founded.contains(doc),
                    "a founded document is hydrated though keyhive holds it loaded (law 13)"
                );
                assert!(!self.loaded.contains(doc), "a loaded document is hydrated");
                assert!(self.hydrating.insert(*doc), "one hydration per document");
            }
            Command::Encrypt { call, doc, .. } => {
                keyhive_call(self, "an encryption");
                self.reloaded(*doc, "an encryption");
                assert!(
                    !self.applying.values().any(|d| d == doc),
                    "an encryption on document {doc} starts while an apply of it is out (law 10)"
                );
                assert!(
                    self.loaded.contains(doc),
                    "an encryption on document {doc} that was not hydrated (law 5)"
                );
                self.dec.insert(*call, *doc);
            }
            // a decryption and an epoch-key read are the same kind of call
            Command::Decrypt { call, doc, .. } | Command::EpochKey { call, doc, .. } => {
                keyhive_call(self, "a read");
                self.read_started(*call, *doc);
            }
            Command::Serve { call, .. } => {
                keyhive_call(self, "a serve");
                self.serving.insert(*call);
            }
            Command::Served { call, .. } => self.on_served(*call),
            Command::ApplyEncrypt { call, token } => {
                keyhive_call(self, "an apply");
                assert!(
                    self.landed.contains(token),
                    "preparation {token} is applied though its commit did not land (law 1)"
                );
                assert!(
                    self.apply_pending.remove(token),
                    "preparation {token} is applied though it was not settled as applied, or its instance was reopened (law 1)"
                );
                let doc = self.enc.remove(token).expect("a preparation held");
                assert!(
                    self.loaded.contains(&doc),
                    "an apply on document {doc} that is not loaded (law 5)"
                );
                self.dec.insert(*call, doc);
                self.applying.insert(*call, doc);
            }
            Command::DropEncrypt { token } => {
                assert!(
                    self.enc.remove(token).is_some(),
                    "a preparation held (and not lost to a reopen) is dropped"
                );
            }
            Command::Evict { doc } => {
                keyhive_call(self, "an eviction");
                assert!(
                    !self.enc.values().any(|d| d == doc) && !self.dec.values().any(|d| d == doc),
                    "a document with a preparation is evicted"
                );
                self.loaded.remove(doc);
                self.founded.remove(doc);
                self.reload_owed.remove(doc);
            }
            Command::AcquireLock { .. } => {
                assert!(!self.exclusive, "a lock taken twice");
                assert!(
                    self.dec.is_empty() && self.serving.is_empty() && self.hydrating.is_empty(),
                    "the lock is taken exclusively with a keyhive call in flight (law 3)"
                );
                self.exclusive = true;
            }
            Command::Begin { .. } => {
                assert!(
                    self.exclusive,
                    "the transaction begins before the lock is held (law 3)"
                );
                self.tx_open = true;
            }
            Command::Run { refill, .. } => {
                assert!(
                    self.exclusive && self.tx_open,
                    "a run outside the transaction"
                );
                assert!(!self.dirty, "a run on a dirty instance (law 2)");
                assert!(
                    *refill || self.level >= self.floor,
                    "a run with {} prekeys left does not refill (law 6)",
                    self.level
                );
            }
            Command::Commit { .. } => {
                assert!(
                    self.tx_open && self.ran_ok,
                    "a commit of an operation that did not run (law 2)"
                );
            }
            Command::Rollback { .. } => assert!(self.tx_open, "a rollback with no transaction"),
            Command::Reopen { .. } => assert!(self.exclusive, "a reopen outside the lock"),
            Command::ReleaseLock => {
                assert!(self.exclusive, "a release without the lock");
                assert!(
                    !self.tx_open,
                    "the lock is released with the transaction open (law 2)"
                );
                assert!(
                    !self.dirty,
                    "the lock is released on an instance that was not reopened after a failure (law 2)"
                );
                self.exclusive = false;
            }
            Command::Eligible { session, .. } => {
                assert!(
                    self.connected.contains(session),
                    "a query for a closed session"
                );
            }
            Command::Notify { session, events } => self.on_notify(*session, events),
            Command::Reply { ticket, result } => {
                assert_eq!(
                    result.is_ok(),
                    self.committed_tickets.contains(ticket),
                    "operation {ticket} is answered {result:?} but its commit did not agree (law 2)"
                );
            }
            Command::Trap { .. } => self.trapped = true,
            Command::Encrypted {
                outcome: Outcome::Done(sealed),
                ..
            } => {
                assert_eq!(
                    self.token_epoch.get(&sealed.token),
                    Some(&sealed.epoch),
                    "the answer carries the epoch the encryption was made under (law 9)"
                );
            }
            Command::Cancel { .. }
            | Command::Told { .. }
            | Command::Encrypted { .. }
            | Command::Decrypted { .. }
            | Command::EpochKeyed { .. } => {}
        }
    }

    /// A call on `doc` starts only once the document was read again, if a dropped preparation of
    /// it carried CGKA operations (law 14).
    /// A decryption or an epoch-key read of `doc` starts: on a document that is loaded (law 5) and
    /// not owed a reload (law 14).
    fn read_started(&mut self, call: u64, doc: DocId) {
        self.reloaded(doc, "a read");
        assert!(
            self.loaded.contains(&doc),
            "a read on document {doc} that was not hydrated (law 5)"
        );
        self.dec.insert(call, doc);
    }

    fn reloaded(&self, doc: DocId, what: &str) {
        assert!(
            !self.reload_owed.contains(&doc),
            "{what} on document {doc} starts before the document was read again after a dropped preparation of it carried CGKA operations (law 14)"
        );
    }

    /// A serve's answer goes to the call that asked, once (law 11).
    fn on_served(&mut self, call: u64) {
        assert!(
            self.serve_asks.remove(&call),
            "a serve is answered to the call that asked it, once (law 11)"
        );
    }

    /// A notification: to a connected session, of events Keyline granted it, never its own, once.
    fn on_notify(&mut self, session: SessionId, events: &[EventId]) {
        assert!(
            self.connected.contains(&session),
            "session {session} is notified though it is not connected (law 4)"
        );
        let granted = self.granted.get(&session).cloned().unwrap_or_default();
        for event in events {
            assert!(
                granted.contains(event),
                "session {session} is told of event {event}, which Keyline did not grant it (law 4)"
            );
            let source = self.source.get(event).unwrap_or_else(|| {
                panic!("event {event} is told though no commit made it durable (law 1)")
            });
            assert!(
                *source != Some(session),
                "event {event} is sent back to its source, session {session} (law 4)"
            );
            assert!(
                self.delivered.insert((session, *event)),
                "event {event} reaches session {session} twice (law 4)"
            );
            self.owed.remove(&(session, *event));
        }
    }

    // ── answers ─────────────────────────────────────────────────────────────────────────────

    pub fn hydrated(&mut self, doc: DocId, ended: &Ended<()>) {
        self.hydrating.remove(&doc);
        if *ended == Ended::Done(()) {
            self.loaded.insert(doc);
        }
    }

    pub fn encrypted(&mut self, call: u64, ended: &Ended<Prepared>) {
        let doc = self.dec.remove(&call).expect("an encryption in flight");
        if let Ended::Done(prepared) = ended {
            self.enc.insert(call, doc);
            self.token_events.insert(call, prepared.events.clone());
            self.token_epoch.insert(call, prepared.epoch);
        }
    }

    /// The caller settled a preparation. A token not held any more was lost to a reopen, and is
    /// not applied, though its commit landed and its events are durable.
    pub fn settled(&mut self, token: u64, applied: bool) {
        if applied {
            if self.enc.contains_key(&token) {
                self.apply_pending.insert(token);
            } else {
                self.commit_token(token);
            }
        } else if let Some(doc) = self.enc.get(&token).copied()
            && self
                .token_events
                .get(&token)
                .is_some_and(|events| !events.is_empty())
        {
            // dropped with CGKA operations: its commit may have landed (law 14), so its events
            // are told and the document is read again
            if self.loaded.contains(&doc) || self.hydrating.contains(&doc) {
                self.reload_owed.insert(doc);
            }
            self.commit_token(token);
        }
    }

    fn commit_token(&mut self, token: u64) {
        let events = self.token_events.remove(&token).unwrap_or_default();
        self.commit_events(events.into_iter().map(|e| (e, None)).collect());
    }

    pub fn decrypted(&mut self, call: u64, _ended: &Ended<Vec<u8>>) {
        self.dec.remove(&call);
    }

    pub fn epoch_keyed(&mut self, call: u64, _ended: &Ended<Option<Vec<u8>>>) {
        self.dec.remove(&call);
    }

    pub fn serve_asked(&mut self, call: u64) {
        self.serve_asks.insert(call);
    }

    pub fn served(&mut self, call: u64, _ended: &Ended<Served>) {
        self.serving.remove(&call);
    }

    pub fn applied(&mut self, call: u64, token: u64, ended: &Ended<()>) {
        self.dec.remove(&call);
        self.applying.remove(&call);
        // a stale apply is refused, and the change is durable all the same
        if matches!(ended, Ended::Done(()) | Ended::Refused) {
            self.commit_token(token);
        }
    }

    pub fn began(&mut self, _ended: &Ended<()>) {
        self.tx = Some(Tx {
            ticket: None,
            card: None,
            founds: None,
            events: vec![],
            prekeys: self.level,
        });
        self.ran_ok = false;
    }

    pub fn ran(
        &mut self,
        ticket: Option<Ticket>,
        card: Option<SessionId>,
        founds: Option<DocId>,
        refill: bool,
        ended: &Ended<Report>,
    ) {
        match ended {
            Ended::Done(report) => {
                // keyhive's memory holds the operation now, and the database does not yet
                self.dirty = true;
                self.ran_ok = true;
                self.loaded.extend(report.hydrated.iter().copied());
                // the founded document is in keyhive's memory once the run ends
                self.loaded.extend(founds);
                if refill {
                    assert!(
                        report.prekeys >= self.floor,
                        "the sim's driver restores the floor when it is asked to"
                    );
                }
                self.tx = Some(Tx {
                    ticket,
                    card,
                    founds,
                    events: report.events.clone(),
                    prekeys: report.prekeys,
                });
            }
            Ended::Refused => {
                self.dirty = true;
            }
            _ => {}
        }
    }

    pub fn committed(&mut self, ended: &Ended<()>) {
        if *ended == Ended::Done(()) {
            let tx = self.tx.take().expect("a transaction");
            self.tx_open = false;
            self.dirty = false;
            self.level = tx.prekeys;
            if let Some(ticket) = tx.ticket {
                self.committed_tickets.insert(ticket);
            }
            if let Some(session) = tx.card
                && self.connected.contains(&session)
            {
                self.cards.insert(session);
            }
            if let Some(doc) = tx.founds {
                self.founded.insert(doc);
            }
            self.commit_events(tx.events);
        }
    }

    pub fn rolled_back(&mut self, ended: &Ended<()>) {
        if *ended == Ended::Done(()) {
            self.tx = None;
            self.tx_open = false;
        }
    }

    pub fn reopened(&mut self, ended: &Ended<()>) {
        if *ended == Ended::Done(()) {
            self.loaded.clear();
            self.founded.clear();
            self.reload_owed.clear();
            self.dirty = false;
            // the new instance holds none of the preparations: settled ones are not applied
            for token in std::mem::take(&mut self.apply_pending) {
                self.commit_token(token);
            }
            self.enc.clear();
        }
    }

    pub fn eligible(
        &mut self,
        session: SessionId,
        asked: &BTreeSet<EventId>,
        ended: &Ended<BTreeSet<EventId>>,
    ) {
        let Ended::Done(granted) = ended else {
            return;
        };
        if !self.connected.contains(&session) {
            return;
        }
        for event in asked.difference(granted) {
            self.owed.remove(&(session, *event));
        }
        self.granted.insert(session, granted.clone());
    }

    /// Events that became durable: each connected session but the source owes an answer.
    fn commit_events(&mut self, events: Vec<(EventId, Option<SessionId>)>) {
        for (event, source) in events {
            assert!(
                self.source.insert(event, source).is_none(),
                "the sim commits an event once"
            );
            for session in &self.connected {
                if Some(*session) != source {
                    self.owed.insert((*session, event));
                }
            }
        }
    }

    // ── the quiet state ─────────────────────────────────────────────────────────────────────

    pub fn check_quiet(
        &self,
        loaded: &BTreeSet<DocId>,
        tickets: Ticket,
        replies: &BTreeMap<Ticket, Result<(), Refused>>,
    ) {
        assert!(
            !self.exclusive && !self.tx_open && !self.dirty,
            "a drain ends outside a locked operation"
        );
        assert!(
            self.enc.is_empty()
                && self.serving.is_empty()
                && self.serve_asks.is_empty()
                && self.dec.is_empty()
                && self.apply_pending.is_empty()
                && self.hydrating.is_empty()
        );
        assert_eq!(
            replies.len() as u64,
            tickets,
            "every locked operation was answered"
        );
        assert!(
            self.owed.is_empty(),
            "committed events were neither sent nor filtered: {:?} (law 4)",
            self.owed
        );
        assert!(
            self.level >= self.floor,
            "the prekeys are below the floor after a drain, so a refused refill was not retried (law 8)"
        );
        assert_eq!(
            loaded, &self.loaded,
            "the machine's loaded documents are keyhive's"
        );
        assert!(
            self.reload_owed.is_empty(),
            "documents were not read again after a dropped preparation carried CGKA operations: {:?} (law 14)",
            self.reload_owed
        );
    }
}
