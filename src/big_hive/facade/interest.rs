//! Interest: what an individual of the hive wants from its peers, over documents, groups and
//! parts, including ones the hive holds nothing of yet.
//!
//! # Subjects
//!
//! A [`Subject`] is named by keyhive ids, never by the hive's own numbers, so a subject the hive
//! holds nothing of is still nameable and costs no registry row:
//!
//! - [`Subject::Document`]: the document's tree and the keys to read it. Held or not.
//! - [`Subject::Group`]: the group, which an individual wants when it wants what the group
//!   governs. The group's documents reach an individual in its own part, so the hive asks
//!   nothing more of peers for it: what it adds is the **wait**. It is `Missing` until the
//!   individual stands in the group, and `Ready` when its own part is caught up with every
//!   session that serves it.
//! - [`Subject::GroupPart`]: the part of a principal, as a part route besides our own to each
//!   session that may serve it. A peer serves a part only to the principal it belongs to, so it
//!   is the part of an individual of the hive or one that a peer's policy grants.
//!
//! # What an interest is
//!
//! An [`Interest`] is a lease on the Hub's `Interest` machine, held until it drops and for the
//! Hub's grace after ([`hub::Config::interest_grace`](crate::hub::Config)). It routes the subject
//! to the sessions of the individual whose peers stand over it (Hub law 11); a document that is
//! held also stays alive while it is leased. It never reads or writes the subject: a handle
//! does ([`BigHive::get_doc`]), and a handle opened with [`OpenOptions::interested`] holds one,
//! as the individual it names: the identity that asks peers is visible to them, so an interest is
//! opened **as** an individual, and two individuals' interests in one document are two interests
//! (their leases, routes and eligible sessions do not overwrite each other).
//!
//! # What a document's interest fetches
//!
//! A document's interest is an **object route** to each connected peer that stands over the
//! document in our Keyline (`facade/content.rs`, "Routes"): the document's tree object, which
//! the peer serves to whoever stands at Relay or above over the document, **whether or not any
//! indexed part of the peer holds it**. So a document granted to us outside every indexed part
//! arrives through interest alone, and a change the peer makes to it follows for as long as the
//! interest (and the Hub's grace after it) lasts. The route is asked again after a reconnect, is
//! refused by a peer that does not serve it (no standing yet, or it does not hold the document),
//! keeping its cursor, and goes when the lease and its grace do. A document no peer holds yet is
//! routed when a peer's standing over it reaches our Keyline: the node judges the subjects it
//! wants again whenever a frame ingested keyhive events.
//!
//! A document an indexed part already carries is fetched by the part's pull as well; the fetch
//! is one (a tree already held at the advertised heads settles without a pull), and the object
//! route is what remains when the part is not indexed.
//!
//! # When a group is ready
//!
//! A [`Subject::Group`] is `Ready` when the individual stands in the group **and** its own part
//! is caught up, by a sync fact made after the standing. The fact has to be newer because the
//! part usually reached the peer's head long before the grant, and the peer's head moved with it:
//! the first read that finds the individual standing makes the node confirm the part against the
//! peer's head again (`Network::verify`), and the part is not synced until it has. Ready then
//! means the documents the group governs are stored, not that each has been applied.
//!
//! A [`Subject::Document`] is `Ready` when the hive's one machine of it has applied what is
//! stored (the Hub's availability of the document), which for a document fetched by its object
//! route is once the fetch has stored the tree and the Document has caught up with it.
//!
//! Waiting follows the rule that every watch is a wake-up and then a read of state:
//! [`Interest::changed`] resolves when anything the Hub or the network saw may have changed the
//! subject's standing, and [`Interest::availability`] reads it. [`Interest::ready`] is the loop of
//! the two. [`BigHive::interests`] is the set of subjects an individual holds now, as
//! `sync_demand` was of documents.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;

use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::SqliteDb;
use subduction_core::peer::id::PeerId;
use tokio::sync::watch;

use super::BigHive;
use super::Output;
use super::Peer;
use crate::hub::Availability;
use crate::hub::Draining;
use crate::hub::driver::Lease;

/// What a caller can want from peers. See the [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Subject {
    Document(DocumentId),
    Group(GroupId),
    /// The part of this principal.
    GroupPart(Identifier),
}

/// How [`BigHive::get_doc`] holds the document it opens.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenOptions {
    /// Count the hold as interest of this individual: the document is wanted from peers, as it,
    /// for as long as the handle lives and the Hub's grace after. `None`, the default, keeps the
    /// document running and asks nothing of anyone: a projection or an index reading what is
    /// already here.
    ///
    /// A document the hive does not hold is `Missing` whatever this says, and no interest is
    /// taken then: wanting an absent document is [`BigHive::interest`].
    pub interest: Option<IndividualId>,
}

impl OpenOptions {
    /// Hold the document and want it, as `by`.
    pub fn interested(by: IndividualId) -> Self {
        Self { interest: Some(by) }
    }
}

/// The subjects each individual holds interest in, as the individual's watch.
///
/// A lease is on the Hub's name for the subject, which can change while it is held (a document
/// that was absent arrives), so the count is of the pair: two interests in one document taken
/// before and after its arrival are two leases, and the set a caller watches lists it once.
#[derive(Default)]
pub(super) struct Interests {
    held: Mutex<BTreeMap<IndividualId, Held>>,
}

type Key = (Subject, crate::hub::Subject);

struct Held {
    counts: BTreeMap<Key, usize>,
    tx: watch::Sender<Arc<BTreeSet<Subject>>>,
}

impl Held {
    fn new() -> Self {
        Self {
            counts: BTreeMap::new(),
            tx: watch::channel(Arc::default()).0,
        }
    }

    fn publish(&self) {
        self.tx.send_replace(Arc::new(
            self.counts.keys().map(|(subject, _)| *subject).collect(),
        ));
    }
}

impl Interests {
    fn acquire(
        self: &Arc<Self>,
        by: IndividualId,
        subject: Subject,
        hub_subject: crate::hub::Subject,
    ) -> Counted {
        let mut held = self.held.lock().expect("never held across a panic");
        let entry = held.entry(by).or_insert_with(Held::new);
        let count = entry.counts.entry((subject, hub_subject)).or_default();
        *count += 1;
        if *count == 1 {
            entry.publish();
        }
        Counted {
            interests: Arc::clone(self),
            by,
            key: (subject, hub_subject),
        }
    }

    /// The Hub's names for what `by` holds, which the Hub is told who may serve.
    pub(super) fn of(&self, by: IndividualId) -> Vec<crate::hub::Subject> {
        self.held
            .lock()
            .expect("never held across a panic")
            .get(&by)
            .map(|entry| entry.counts.keys().map(|(_, hub)| *hub).collect())
            .unwrap_or_default()
    }

    fn watch(&self, by: IndividualId) -> watch::Receiver<Arc<BTreeSet<Subject>>> {
        self.held
            .lock()
            .expect("never held across a panic")
            .entry(by)
            .or_insert_with(Held::new)
            .tx
            .subscribe()
    }
}

/// One count of a subject in [`Interests`], ended on drop.
struct Counted {
    interests: Arc<Interests>,
    by: IndividualId,
    key: Key,
}

impl Drop for Counted {
    fn drop(&mut self) {
        let mut held = self
            .interests
            .held
            .lock()
            .expect("never held across a panic");
        let entry = held
            .get_mut(&self.by)
            .expect("a counted subject's individual is held");
        let count = entry
            .counts
            .get_mut(&self.key)
            .expect("a counted subject is held");
        *count -= 1;
        if *count == 0 {
            entry.counts.remove(&self.key);
            entry.publish();
        }
    }
}

/// An individual's interest in one subject. Dropping it ends it, after the Hub's grace.
///
/// Like a [`BigDocHandle`](super::BigDocHandle), it must be dropped before the hive shuts down.
pub struct Interest<D: SqliteDb> {
    subject: Subject,
    by: IndividualId,
    hive: Arc<BigHive<D>>,
    hub_subject: crate::hub::Subject,
    moves: watch::Receiver<u64>,
    // (the lease is released before the count falls, so the set never lists a subject whose
    // lease is already gone)
    _lease: Lease<Output, Peer, Peer>,
    _counted: Counted,
}

impl<D: SqliteDb> Interest<D> {
    pub fn subject(&self) -> &Subject {
        &self.subject
    }

    /// Where the subject stands now. See [`Availability`] and the [module docs](self).
    ///
    /// The Hub's name for the subject is asked again each time: a document that was absent when
    /// the interest was taken is named by its keyhive id, and once the hive holds it (it arrived
    /// through any individual, a sibling's connection included) the document's one name answers.
    pub async fn availability(&self) -> Availability {
        let hub_subject = match self.hub_subject {
            crate::hub::Subject::Absent { .. } => self.hive.hub_subject(self.by, self.subject),
            held => held,
        };
        self.hive.hub.availability(hub_subject).await
    }

    /// Resolves when something the subject's standing depends on may have changed since the last
    /// call (or since the interest was taken): read [`availability`](Self::availability) again.
    /// It may resolve for a change of something else, so a caller that is woken for nothing reads
    /// and waits again. `Err` once the hive drains.
    pub async fn changed(&mut self) -> Result<(), Draining> {
        self.moves.changed().await.map_err(|_| Draining)
    }

    /// Wait until the subject is [`Availability::Ready`]. It does not end for a subject that
    /// stays missing, pending or parked: a caller that gives up drops the future or waits with
    /// its own timeout. `Err` once the hive drains.
    pub async fn ready(&mut self) -> Result<(), Draining> {
        loop {
            if self.availability().await == Availability::Ready {
                return Ok(());
            }
            self.changed().await?;
        }
    }
}

impl<D: SqliteDb> BigHive<D> {
    /// Want `subject` as `by`, until the returned [`Interest`] drops and for the Hub's grace after.
    /// Works for a subject the hive holds nothing of. See the [module docs](self).
    pub async fn interest(
        self: &Arc<Self>,
        by: IndividualId,
        subject: Subject,
    ) -> Result<Interest<D>, Draining> {
        let by = self.acting(by);
        let hub_subject = self.hub_subject(by, subject);
        // Counted before leased: the hive's set lists a subject from the moment it is asked for,
        // and a caller that watches it never finds the lease without the entry
        let counted = self.interests.acquire(by, subject, hub_subject);
        let moves = self.hub.moves();
        let lease = self.hub.lease(hub_subject).await?;
        // the Hub is told who may serve it only now that it holds the lease, by the one node that
        // answers for `by`'s subjects
        let principal = PeerId::new(Identifier::from(by).to_bytes());
        self.slot.tell_node(principal, super::net::Event::Subjects);
        Ok(Interest {
            subject,
            by,
            hive: Arc::clone(self),
            hub_subject,
            moves,
            _lease: lease,
            _counted: counted,
        })
    }

    /// The subjects `by` holds interest in now, and each change of the set: old `sync_demand`,
    /// per individual. A snapshot in the receiver, read again when it changes.
    pub fn interests(&self, by: IndividualId) -> watch::Receiver<Arc<BTreeSet<Subject>>> {
        self.interests.watch(self.acting(by))
    }

    /// Where `subject` stands for `by` now, with no interest taken and nothing started.
    pub async fn availability(&self, by: IndividualId, subject: &Subject) -> Availability {
        let by = self.acting(by);
        self.hub.availability(self.hub_subject(by, *subject)).await
    }

    /// The Hub's name for `subject` as `by`. A document the hive holds is its one name, owned by
    /// `by`; one it does not hold is named by its keyhive id.
    fn hub_subject(&self, by: IndividualId, subject: Subject) -> crate::hub::Subject {
        let me = Identifier::from(by).to_bytes();
        match subject {
            Subject::Document(doc) => match self.directory.lookup(doc) {
                Some(doc) => crate::hub::Subject::Doc { by: me, doc },
                None => crate::hub::Subject::Absent {
                    by: me,
                    doc: doc.to_bytes(),
                },
            },
            Subject::Group(group) => crate::hub::Subject::Group {
                by: me,
                group: Identifier::from(group).to_bytes(),
            },
            Subject::GroupPart(principal) => crate::hub::Subject::Part {
                by: me,
                part: principal.to_bytes(),
            },
        }
    }
}
