//! Fetching one document from somebody else's read-only drawer, as the reader individual its owner
//! shared.
//!
//! An invite link and a [`DocTicket`](big_cabinet_core::doc_ticket::DocTicket) carry the same three
//! things: a reader's whole [`PrekeyBundle`], the drawer and document it may read, and the nodes to
//! dial. This imports the reader, serves it for as long as the documents take to arrive, and stops
//! serving it whatever happens.
//!
//! Every holder of the bundle is the same individual to the serving node, which keeps one connection
//! per individual, the newest. So a holder that arrives puts out the one before it, whose document may
//! not have arrived yet: the one put out waits for a random while and dials again. A reader left
//! running would do that to every later holder, so it must stop.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::PrekeyBundle;
use big_hive::Subject;
use futures::FutureExt;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use tokio::sync::watch;

use super::dialer::Contact;
use super::found::drawer_node;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::host::RealmObserver;
use super::invites::InviteHostError;
use super::invites::doc_ops::datums_holding;
use super::invites::doc_ops::read_hydrated;
use crate::hive::Hive;

/// The longest a holder that was put out waits before it dials again the first time. It doubles each
/// time, up to [`MAX_PAUSE`], so that many holders at once spread out until each gets the couple of
/// seconds a fetch takes.
const PAUSE: Duration = Duration::from_secs(2);
const MAX_PAUSE: Duration = Duration::from_secs(16);

/// One document to fetch, and what its owner shared to fetch it with.
pub(super) struct SharedDoc<'a> {
    pub reader: &'a PrekeyBundle,
    pub drawer: DrawerId,
    pub doc: &'a DocId,
    /// The datum the document is read for, if waiting for a specific slot to arrive.
    pub main: Option<DatumKey>,
    /// The nodes that serve the drawer, in preference order.
    pub via: &'a [Contact],
    /// How long dialing and syncing may take together.
    pub wait: Duration,
}

/// What [`SharedDoc::fetch`] leaves held: both documents, readable with no session, and the
/// certificates that bind the descriptor to its drawer.
pub(super) struct Fetched {
    pub reader: IndividualId,
    /// The drawer's node, as the certificates have it.
    pub node: Identifier,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum FetchError {
    /// The documents are not held and nobody was named that serves them.
    #[error("no node to fetch it from")]
    NoRoute,
    /// The documents are not held and no node that serves them could be dialed.
    #[error("{0}")]
    Unreachable(String),
    #[error("timed out")]
    TimedOut,
    #[error(transparent)]
    Host(#[from] HostError),
}

/// The readers being served now, each by one call. A second call that reads as the same reader waits
/// for its turn, or the one that ends first would stop the other's session.
///
/// A call holds the sender of its reader's channel for as long as it serves it. Nothing is sent: the
/// channel closing is the end of the turn.
#[derive(Default)]
pub(super) struct SharedReaders(std::sync::Mutex<BTreeMap<IndividualId, watch::Receiver<()>>>);

impl SharedReaders {
    async fn turn(&self, reader: IndividualId) -> watch::Sender<()> {
        loop {
            let mut taken = {
                let mut turns = self.0.lock().expect("never held across a panic");
                turns.retain(|_, turn| turn.has_changed().is_ok());
                match turns.entry(reader) {
                    Entry::Occupied(turn) => turn.get().clone(),
                    Entry::Vacant(free) => {
                        let (turn, ends) = watch::channel(());
                        free.insert(ends);
                        return turn;
                    }
                }
            };
            taken
                .changed()
                .await
                .expect_err("a turn is closed and never sent to");
        }
    }
}

/// A reader while it is served. [`Self::stop`] waits until it no longer is. Dropping this instead,
/// as a cancelled call does, stops it too and leaves the waiting to a task.
struct Served(Option<(Arc<dyn RealmObserver>, IndividualId, watch::Sender<()>)>);

impl Served {
    async fn stop(mut self) {
        if let Some((observer, reader, _turn)) = &self.0 {
            observer.unserve_individual(*reader).await;
        }
        self.0 = None;
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let Some((observer, reader, turn)) = self.0.take() else {
            return;
        };
        let mut stopping = async move {
            observer.unserve_individual(reader).await;
            drop(turn);
        }
        .boxed();
        // The first poll asks the network layer, before a node that is shutting down can close it.
        if (&mut stopping).now_or_never().is_none() {
            n0_future::task::spawn(stopping);
        }
    }
}

impl SharedDoc<'_> {
    /// What is held now, with no network and no wait. `None` if any of it is missing.
    pub(super) async fn held(&self, hive: &Arc<Hive>) -> Result<Option<Fetched>, HostError> {
        let Some(node) = drawer_node(hive, self.drawer).await else {
            return Ok(None);
        };
        Ok(self.holds_both(hive).await?.then(|| Fetched {
            reader: self.reader.individual_id(),
            node,
        }))
    }

    async fn holds_both(&self, hive: &Arc<Hive>) -> Result<bool, HostError> {
        let holds = async |doc: &DocId, key: &DatumKey| {
            let key = key.to_string();
            let held = read_hydrated(hive, doc, move |doc| {
                Ok(datums_holding(doc, &key)?.is_some())
            })
            .await?;
            Ok::<_, HostError>(held == Some(true))
        };
        let descriptor_key = DatumKey::from_text(DrawerDescriptor::ID, "main")
            .expect("the descriptor key is well formed");
        let target_held = match &self.main {
            Some(key) => holds(self.doc, key).await?,
            None => read_hydrated(hive, self.doc, |_| Ok(true)).await? == Some(true),
        };
        Ok(holds(&self.drawer.doc(), &descriptor_key).await? && target_held)
    }

    /// Whether either the target document or its drawer descriptor has been marked stale.
    pub(super) async fn is_stale(&self, hive: &Arc<Hive>) -> bool {
        let Ok(doc) = crate::hive::document_id(self.doc) else {
            return false;
        };
        let Ok(descriptor) = crate::hive::document_id(&self.drawer.doc()) else {
            return false;
        };
        hive.doc_freshness(&doc).await.is_some_and(|f| f.stale)
            || hive
                .doc_freshness(&descriptor)
                .await
                .is_some_and(|f| f.stale)
    }

    /// Bring the document and its drawer's descriptor into this hive, dialing if either is missing
    /// or marked stale. The reader's keys stay in the keyring, so both stay readable; its session
    /// does not outlive this call.
    pub(super) async fn fetch(&self, drawers: &KeylineDrawers) -> Result<Fetched, FetchError> {
        self.fetch_with(drawers, false).await
    }

    /// Like [`Self::fetch`], and when `refresh` is true pulls from a serving node even if both
    /// documents are already held and not marked stale.
    pub(super) async fn fetch_with(
        &self,
        drawers: &KeylineDrawers,
        refresh: bool,
    ) -> Result<Fetched, FetchError> {
        let need_refresh = refresh || self.is_stale(drawers.hive()).await;
        if !need_refresh && let Some(held) = self.held(drawers.hive()).await? {
            return Ok(held);
        }
        // Never recorded as served, and no longer so if it was: a node that stops in the middle of
        // this must not serve the reader when it starts again.
        let realms = drawers.realms();
        let reader = realms
            .import_invite_individual(drawers.hive(), self.reader, true, false)
            .await
            .map_err(HostError::from)?;
        realms
            .set_invite_individual_served(reader, false)
            .await
            .map_err(HostError::from)?;
        let turn = n0_future::time::timeout(self.wait, drawers.shared_readers.turn(reader))
            .await
            .map_err(|_| FetchError::TimedOut)?;
        let served = Served(
            drawers
                .observer
                .get()
                .map(|observer| (Arc::clone(observer), reader, turn)),
        );
        drawers.serve_individual(reader).await;
        let arrived = if need_refresh {
            n0_future::time::timeout(self.wait, self.refresh_arrival(drawers, reader)).await
        } else {
            n0_future::time::timeout(self.wait, self.arrival(drawers, reader)).await
        };
        served.stop().await;
        arrived.map_err(|_| FetchError::TimedOut)?
    }

    /// Pull both the drawer descriptor and the target document directly from a serving peer using
    /// `sync_doc_with_peer`, clearing their staleness marks and recording the source peer.
    async fn refresh_arrival(
        &self,
        drawers: &KeylineDrawers,
        reader: IndividualId,
    ) -> Result<Fetched, FetchError> {
        let hive = drawers.hive();
        let doc = crate::hive::document_id(self.doc).map_err(HostError::from)?;
        let descriptor = crate::hive::document_id(&self.drawer.doc()).map_err(HostError::from)?;
        let _doc_interest = hive
            .interest(reader, Subject::Document(doc))
            .await
            .map_err(|_| HostError::from(InviteHostError::Failed("hive is draining".into())))?;
        let _desc_interest = hive
            .interest(reader, Subject::Document(descriptor))
            .await
            .map_err(|_| HostError::from(InviteHostError::Failed("hive is draining".into())))?;
        let mut pause = PAUSE;
        loop {
            let contact = self.dial(drawers, reader).await?;
            let peer: Identifier = ContactCard::from_bytes(&contact.card)
                .map_err(|error| FetchError::Unreachable(format!("node card: {error}")))?
                .id()
                .into();
            let synced = async {
                hive.sync_keyhive_with_peer(reader, peer)
                    .await
                    .map_err(|error| error.to_string())?;
                hive.sync_doc_with_peer(reader, descriptor, peer)
                    .await
                    .map_err(|error| error.to_string())?;
                hive.sync_doc_with_peer(reader, doc, peer)
                    .await
                    .map_err(|error| error.to_string())?;
                Ok::<_, String>(())
            }
            .await;
            if let Ok(()) = synced
                && let Some(held) = self.held(hive).await?
            {
                return Ok(held);
            }
            if let Err(error) = synced {
                tracing::debug!(%reader, %peer, %error, "refresh pull retrying");
            }
            let local = GroupKey(Identifier::from(reader).to_bytes());
            let wait = pause.mul_f64(rand::random());
            tokio::select! {
                () = n0_future::time::sleep(wait) => {}
                () = drawers.invite_net().session_ended(local, &contact.card) => {
                    tracing::debug!(%reader, ?wait, "put out before refresh finished");
                    n0_future::time::sleep(wait).await;
                }
            }
            pause = (pause * 2).min(MAX_PAUSE);
        }
    }

    /// Wait until everything [`Self::held`] asks for has arrived.
    async fn arrival(
        &self,
        drawers: &KeylineDrawers,
        reader: IndividualId,
    ) -> Result<Fetched, FetchError> {
        let hive = drawers.hive();
        let want = async |doc: &DocId| {
            let document = crate::hive::document_id(doc).map_err(HostError::from)?;
            hive.interest(reader, Subject::Document(document))
                .await
                .map_err(|_| HostError::from(InviteHostError::Failed("hive is draining".into())))
        };
        let mut moves = hive.moves();
        let _doc = want(self.doc).await?;
        let _descriptor = want(&self.drawer.doc()).await?;
        let mut dialed = None;
        let mut pause = PAUSE;
        loop {
            if let Some(held) = self.held(hive).await? {
                return Ok(held);
            }
            let Some(contact) = dialed else {
                dialed = Some(self.dial(drawers, reader).await?);
                continue;
            };
            let local = GroupKey(Identifier::from(reader).to_bytes());
            tokio::select! {
                moved = moves.changed() => moved.map_err(|_| {
                    HostError::from(InviteHostError::Failed(
                        "hive stopped while syncing a shared document".into(),
                    ))
                })?,
                () = drawers.invite_net().session_ended(local, &contact.card) => {
                    let wait = pause.mul_f64(rand::random());
                    tracing::debug!(%reader, ?wait, "put out before the document arrived");
                    n0_future::time::sleep(wait).await;
                    pause = (pause * 2).min(MAX_PAUSE);
                    dialed = None;
                }
            }
        }
    }

    /// Connect to the first of `via` that answers, and say which.
    async fn dial(
        &self,
        drawers: &KeylineDrawers,
        reader: IndividualId,
    ) -> Result<&Contact, FetchError> {
        let local = GroupKey(Identifier::from(reader).to_bytes());
        let mut refused = None;
        for contact in self.via {
            let dialed = async {
                let card = ContactCard::from_bytes(&contact.card)
                    .map_err(|error| format!("node card: {error}"))?;
                drawers
                    .hive()
                    .receive_keyhive_contact_card(reader, &card)
                    .await
                    .map_err(|error| format!("node card: {error}"))?;
                drawers
                    .invite_net()
                    .connect_individual(&contact.addresses, local, &contact.card)
                    .await
            }
            .await;
            match dialed {
                Ok(()) => return Ok(contact),
                Err(error) => refused = Some(error),
            }
        }
        Err(refused.map_or(FetchError::NoRoute, FetchError::Unreachable))
    }
}
