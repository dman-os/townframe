//! `PollDatums`: one long poll over the datum-set frontier that selects documents with a
//! predicate and delivers the selected datums of the ones the caller may read (ADR 025).
//!
//! The frontier is the cursor, so replay from `after = 0` yields the current state and a
//! later poll yields only what changed after `through`. The predicate is re-evaluated for the
//! documents a page names, in SQL, so nothing a clause can select needs a document hydrated.
//! Every event is stamped with the revision of the page it came from; the server keeps no
//! state between polls.

use std::num::NonZeroUsize;
use std::time::Duration;

use big_cabinet_core::DatumTag;
use big_cabinet_core::doc::DatumEvent;
use big_cabinet_core::doc::DatumPage;
use big_cabinet_core::doc::ObservedDatum;
use big_cabinet_core::doc::PollDatums;
use big_cabinet_core::query::Anchor;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use big_sync_core::keyed_frontier::FrontierEntry;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader;

use super::*;
use crate::index::datum_set::DatumMembership;
use crate::index::datum_set::DatumRoute;
use crate::index::datum_set::DatumSetStore;
use crate::index::datum_set::LISTING_TAG;

/// The page size a request that names none asks for.
const DEFAULT_PAGE: u32 = 256;

/// The longest a poll holds an otherwise empty page open. ADR 023: the hold is pacing, so a
/// caller that is revoked does not wait out a hold longer than this before re-authorizing.
const MAX_HOLD: Duration = Duration::from_secs(15);

impl Handler<PollDatums> for DocsService {
    async fn call(
        &self,
        request: Envelope<PollDatums>,
    ) -> Result<ResponseEnvelope<DatumPage>, DocsError> {
        let params = request.params;
        let caller = self
            .invocation(&request.context, &request.metadata, params.capability)
            .await?;
        let anchors = params.predicate.anchors().map_err(|_| DocsError::Denied)?;
        // An unanchored predicate is a node-wide request: one indexed question across the node. A
        // scoped caller may make one only when its scope reaches drawers, and then every event of the
        // page (a `leave` included) is filtered to the documents the scope reaches, so the answer
        // names nothing the caller could not have read. A scope of named documents anchors its polls
        // to them.
        if anchors.is_empty()
            && matches!(&caller.authority, DomainAuthority::Scoped(scope) if scope.drawers.is_empty() && !scope.drawer_steward)
        {
            return Err(DocsError::Denied);
        }
        for anchor in &anchors {
            match anchor {
                Anchor::Doc { doc_id } => {
                    self.authorize_read(&request.context, &caller.authority, doc_id)
                        .await?;
                }
                Anchor::Drawer {
                    drawer_id,
                    at_least,
                } => {
                    self.authorize_drawer(
                        &request.context,
                        &caller.authority,
                        drawer_id,
                        *at_least,
                    )
                    .await?;
                }
            }
        }
        self.authorize_predicate(
            &request.context,
            &caller.authority,
            &anchors,
            &params.predicate,
        )
        .await?;
        let Some(store) = self.datum_set.as_ref() else {
            return Err(DocsError::Repository(
                "datum polling is not configured on this repository".into(),
            ));
        };
        // A held poll keeps a named document in sync for its duration; the grace on a dropped
        // interest is longer than `MAX_HOLD`, so a caller that keeps polling stays synced.
        let mut interests = Vec::new();
        for anchor in &anchors {
            if let Anchor::Doc { doc_id } = anchor {
                // a doc no local individual reads yet is not held for this poll; it is held once admitted
                let Some(reader) = self.acting.for_doc(&self.hive, doc_id).await else {
                    continue;
                };
                interests.push(
                    self.hive
                        .interest(
                            reader,
                            big_hive::Subject::Document(crate::hive::document_id(doc_id)?),
                        )
                        .await
                        .map_err(repository)?,
                );
            }
        }
        let page = self
            .poll_datums(params, store, &request.context, &caller.authority)
            .await?;
        drop(interests);
        Ok(page.into())
    }
}

impl DocsService {
    /// The drawers of the predicate whose listing moves this caller may hear of: every one for a caller
    /// that holds the node's authority, only those its scope names for a scoped one.
    fn named_drawers(
        &self,
        predicate: &Predicate,
        authority: &DomainAuthority<DocScope>,
    ) -> Vec<DocId> {
        let mut drawers = predicate_drawers(predicate);
        if let DomainAuthority::Scoped(scope) = authority
            && !scope.drawer_steward
        {
            drawers.retain(|drawer| scope.drawers.contains_key(drawer));
        }
        drawers
    }

    /// Requires the caller to hold at least `at_least` on the anchor drawer. The reach SQL in
    /// the predicate attenuates documents by this same level, so the check is the authorization
    /// and not a post-filter.
    async fn authorize_drawer(
        &self,
        context: &RequestContext,
        authority: &DomainAuthority<DocScope>,
        drawer_id: &DocId,
        at_least: big_cabinet_core::drawer::DrawerAccess,
    ) -> Result<(), DocsError> {
        DocsError::ensure_doc_id(drawer_id)?;
        match authority {
            DomainAuthority::Scoped(scope) if scope.drawer_steward => Ok(()),
            DomainAuthority::Scoped(scope) => scope
                .drawers
                .get(drawer_id)
                .filter(|held| held.access >= at_least)
                .map(|_| ())
                .ok_or(DocsError::Denied),
            DomainAuthority::Operator | DomainAuthority::Identity(_) => {
                let readable = self
                    .access
                    .readable_in_drawer(
                        context,
                        authority.holder().expect("not a scoped authority"),
                        drawer_id,
                    )
                    .await
                    .map_err(access_error)?;
                if readable.is_none() {
                    return Err(DocsError::Denied);
                }
                // The predicate's reach CTE is rooted at `at_least`, which a caller can only
                // ask for if it holds that level. `readable_in_drawer` proves `Read`; anything
                // stronger is proved by the drawer policy itself.
                if at_least > big_cabinet_core::drawer::DrawerAccess::Read {
                    return Err(DocsError::Denied);
                }
                Ok(())
            }
        }
    }

    /// Ensures every fact a predicate inspects — not only its top-level anchors and returned
    /// datum rows — is authorized for `authority` before a frontier opens or an interest is taken.
    ///
    /// Nested `InDrawer` clauses (under `Or`/`Not`) still require `Read` or stronger and caller
    /// authority on that drawer. For a scoped caller, every `HasTag`/`HasKey` tag must be covered
    /// across the whole admitted domain (avoiding unions of unrelated grants and heterogeneous
    /// direct overrides that could leak facts through matches or `leave` events), and any
    /// `HasReferenceTo` edge must name a target document the caller may read at `target_tag` while
    /// holding `DatumKinds::All` on the origin domain (reference edges carry no origin datum tag).
    async fn authorize_predicate(
        &self,
        context: &RequestContext,
        authority: &DomainAuthority<DocScope>,
        anchors: &[Anchor],
        predicate: &Predicate,
    ) -> Result<(), DocsError> {
        use big_cabinet_core::drawer::DrawerAccess;

        fn collect_references<'a>(
            predicate: &'a Predicate,
            references: &mut Vec<(&'a DatumTag, Option<&'a DocId>)>,
        ) {
            match predicate {
                Predicate::HasReferenceTo {
                    target_tag,
                    target_doc,
                } => references.push((target_tag, target_doc.as_ref())),
                Predicate::And { clauses } | Predicate::Or { clauses } => {
                    for clause in clauses {
                        collect_references(clause, references);
                    }
                }
                Predicate::Not { inner } => collect_references(inner, references),
                Predicate::HasTag { .. }
                | Predicate::HasKey { .. }
                | Predicate::IsDoc { .. }
                | Predicate::InDrawer { .. } => {}
            }
        }

        for (drawer_id, at_least) in predicate_drawer_clauses(predicate) {
            if at_least < DrawerAccess::Read {
                return Err(DocsError::Denied);
            }
            self.authorize_drawer(context, authority, drawer_id, at_least)
                .await?;
        }

        let DomainAuthority::Scoped(scope) = authority else {
            return Ok(());
        };

        let mut references = Vec::new();
        collect_references(predicate, &mut references);
        for (target_tag, target_doc) in references {
            // An unbounded target end probes documents outside the caller's scope; even
            // `drawer_steward` only covers drawer members, not arbitrary documents on the node.
            let Some(target_doc) = target_doc else {
                return Err(DocsError::Denied);
            };
            let required_target = DatumKinds::Only(BTreeSet::from([target_tag.clone()]));
            let target_kinds = self.authorize_read(context, authority, target_doc).await?;
            if !target_kinds.covers(&required_target) {
                return Err(DocsError::Denied);
            }
        }

        let required_kinds = if predicate.uses_reference_edges() {
            DatumKinds::All
        } else {
            DatumKinds::Only(predicate.tags())
        };
        if required_kinds.admits_nothing() {
            return Ok(());
        }

        let mut doc_anchored = false;
        for anchor in anchors {
            if let Anchor::Doc { doc_id } = anchor {
                doc_anchored = true;
                let kinds = self.authorize_read(context, authority, doc_id).await?;
                if !kinds.covers(&required_kinds) {
                    return Err(DocsError::Denied);
                }
            }
        }
        if doc_anchored {
            return Ok(());
        }

        // Without an `IsDoc` anchor, any document the scope reaches can enter `matching_docs` or
        // produce a `leave` event, so every reachable drawer and direct override must cover the
        // required kinds independently of what currently sits in the drawers.
        if !scope.drawer_steward {
            for reach in scope.drawers.values() {
                if reach.access >= DrawerAccess::Read && !reach.readable().covers(&required_kinds) {
                    return Err(DocsError::Denied);
                }
            }
            for (doc_id, kinds) in &scope.read {
                if !scope.write.contains_key(doc_id) && !kinds.covers(&required_kinds) {
                    return Err(DocsError::Denied);
                }
            }
            for kinds in scope.write.values() {
                if !kinds.covers(&required_kinds) {
                    return Err(DocsError::Denied);
                }
            }
        }
        Ok(())
    }

    async fn poll_datums(
        &self,
        params: PollDatums,
        store: &DatumSetStore,
        context: &RequestContext,
        authority: &DomainAuthority<DocScope>,
    ) -> Result<DatumPage, DocsError> {
        let limit = NonZeroUsize::new(
            usize::try_from(if params.limit == 0 {
                DEFAULT_PAGE
            } else {
                params.limit
            })
            .unwrap_or(usize::MAX),
        )
        .unwrap_or(NonZeroUsize::MIN);
        let selection = &params.datums;
        let all = selection.tags().is_none();
        // The reader opens on the selection's tags, the tags the predicate names, and, for a predicate
        // that names a drawer, the listing's: a listing move is the only frontier fact that can change
        // membership, so a poll that left that namespace out would never see a document join or leave.
        let mut namespaces: BTreeSet<DatumTag> = params.predicate.tags();
        if let Some(tags) = selection.tags() {
            namespaces.extend(tags.iter().cloned());
        }
        if let DatumSelection::Of { keys, .. } = selection {
            namespaces.extend(keys.iter().map(|key| key.tag().clone()));
        }
        if !predicate_drawers(&params.predicate).is_empty() {
            namespaces.insert(DatumTag::new(LISTING_TAG).expect("the listing tag is well formed"));
            // The listing is driven by whoever reads it: a poll that asks about a drawer brings it up to
            // date, so the moves it has not judged yet are in the frontier before the reader opens.
            self.access.catch_up().await.map_err(access_error)?;
        }
        let mut reader = if all {
            store.open_all(params.after).await
        } else {
            store
                .open_tags(namespaces.into_iter().map(|tag| (tag, params.after)))
                .await
        }
        .map_err(repository)?;

        let limit_reads = RevisionReadLimits { max_entries: limit };
        let mut events = Vec::new();
        let mut through = params.after;
        let mut caught_up = false;
        loop {
            match reader.next(limit_reads).await.map_err(repository)? {
                RevisionRead::ReplayComplete { through: boundary } => {
                    through = through.max(boundary);
                    caught_up = true;
                    break;
                }
                RevisionRead::Entries { revision, entries } => {
                    through = through.max(revision);
                    events.extend(
                        self.page_events(store, &params, revision, entries, context, authority)
                            .await?,
                    );
                    if events.len() >= limit.get() {
                        break;
                    }
                }
            }
        }
        let hold = Duration::from_millis(u64::from(params.hold_ms)).min(MAX_HOLD);
        if caught_up && events.is_empty() && !hold.is_zero() {
            // A live revision may only touch documents the predicate does not select, so
            // keep reading against the same deadline until there is something to answer.
            let deadline = n0_future::time::Instant::now() + hold;
            // The hold expiring with nothing to answer ends the loop as a normal empty page,
            // not an error.
            while let Ok(read) = n0_future::time::timeout(
                deadline.saturating_duration_since(n0_future::time::Instant::now()),
                reader.next(limit_reads),
            )
            .await
            {
                let read = read.map_err(repository)?;
                match read {
                    RevisionRead::Entries { revision, entries } => {
                        through = through.max(revision);
                        events.extend(
                            self.page_events(store, &params, revision, entries, context, authority)
                                .await?,
                        );
                        if !events.is_empty() {
                            break;
                        }
                    }
                    RevisionRead::ReplayComplete { .. } => {
                        unreachable!("a frontier reader emits its replay boundary once")
                    }
                }
            }
        }
        Ok(DatumPage {
            events,
            through,
            caught_up,
        })
    }

    /// Turns one revision's frontier entries into `datum` and `leave` events (ADR 025 §7).
    ///
    /// A page carries two kinds of fact. A *row* fact is a selected datum entry of a document:
    /// if that document matches, the row is delivered as one `datum` event. A *predicate* fact
    /// decides membership: a listing move (a drawer the predicate names listed, delisted or lapsed
    /// the document, which has no datum of its own to say so; [`DatumSetStore::listing_moved`]) or a row
    /// whose tag the predicate names. The server keeps no state between polls and cannot know
    /// whether the caller already held a document, so a document touched by a predicate fact is
    /// a move-in when it matches: every selected row of it is delivered, stamped with this
    /// page's revision even when the rows are older. When it no longer matches it is a
    /// move-out, one `leave`, which a scoped caller is told of for a document a drawer it holds
    /// lists or listed even though it no longer reaches it (a delisted document is out of the
    /// drawer's reach, and the caller still has to hear that it left). A document whose only changes
    /// are non-predicate rows and that does not match produces nothing.
    async fn page_events(
        &self,
        store: &DatumSetStore,
        params: &PollDatums,
        revision: u64,
        entries: Vec<FrontierEntry<DatumRoute, DatumMembership>>,
        context: &RequestContext,
        authority: &DomainAuthority<DocScope>,
    ) -> Result<Vec<DatumEvent>, DocsError> {
        let predicate = &params.predicate;
        let selection = &params.datums;
        let mut events = Vec::new();
        if entries.is_empty() {
            return Ok(events);
        }
        let drawers = self.named_drawers(predicate, authority);
        if !drawers.is_empty() {
            self.access.catch_up().await.map_err(access_error)?;
        }
        let predicate_tags = predicate.tags();
        let sole_doc = predicate.sole_doc();
        // The selected rows this page changed, per document.
        let mut rows: BTreeMap<DocId, BTreeMap<DatumKey, ObservedDatum>> = BTreeMap::new();
        // The documents a predicate fact in this page touched: move-in or move-out candidates.
        let mut moved: BTreeSet<DocId> = BTreeSet::new();
        // The documents a listing move in this page names, before the drawers they moved in are known.
        let mut listing_moved: BTreeSet<DocId> = BTreeSet::new();
        for entry in entries {
            if entry.key.datum_key.tag().as_str() == LISTING_TAG {
                if !drawers.is_empty() && sole_doc.is_none_or(|only| *only == entry.key.doc_id) {
                    listing_moved.insert(entry.key.doc_id);
                }
                continue;
            }
            let selected = selection.selects(&entry.key.datum_key);
            let predicate_fact = predicate_tags.contains(entry.key.datum_key.tag());
            if !selected && !predicate_fact {
                continue;
            }
            // A predicate that names one document can only match that document, so the frontier
            // entries of every other document on the node are not this poll's business.
            if sole_doc.is_some_and(|only| *only != entry.key.doc_id) {
                continue;
            }
            if predicate_fact {
                moved.insert(entry.key.doc_id.clone());
            }
            if selected {
                let Some(membership) = entry.value else {
                    return Err(repository(
                        "datum-set frontier published an entry without membership",
                    ));
                };
                rows.entry(entry.key.doc_id)
                    .or_default()
                    .insert(entry.key.datum_key, observed(membership));
            }
        }
        // Only the moves in a drawer the predicate names (and the caller holds) can change membership.
        let named = store
            .listed_in(&drawers, &listing_moved)
            .await
            .map_err(repository)?;
        moved.extend(named.iter().cloned());
        if let Some(only) = sole_doc {
            moved.retain(|doc_id| doc_id == only);
        }
        let candidates: BTreeSet<DocId> = rows.keys().chain(moved.iter()).cloned().collect();
        let matching = store
            .matching_docs(predicate, &candidates)
            .await
            .map_err(repository)?;
        let move_ins: BTreeSet<DocId> = moved.intersection(&matching).cloned().collect();
        // The kinds the caller reaches each candidate document at; an unreached one delivers
        // nothing, and a document that left the predicate is told of (as a `leave`) only to a
        // caller that reaches it.
        let kinds = match authority {
            DomainAuthority::Operator | DomainAuthority::Identity(_) => None,
            DomainAuthority::Scoped(_) => Some(
                Self::reach(
                    self.access.as_ref(),
                    context,
                    authority,
                    &candidates,
                    big_cabinet_core::drawer::DrawerAccess::Read,
                )
                .await?,
            ),
        };
        // One batched read of the move-in documents' current selected rows.
        let mut current = Self::selected_datums(store, &move_ins, selection).await?;
        for doc_id in &candidates {
            let left_a_drawer = named.contains(doc_id) && !matching.contains(doc_id);
            if !left_a_drawer
                && kinds
                    .as_ref()
                    .is_some_and(|kinds| !kinds.contains_key(doc_id))
            {
                continue;
            }
            if moved.contains(doc_id) && !matching.contains(doc_id) {
                events.push(DatumEvent::Leave {
                    revision,
                    doc_id: doc_id.clone(),
                });
                continue;
            }
            if !matching.contains(doc_id) {
                continue;
            }
            // The page's own rows come first so a removal in this page (absent from the
            // current-state read) still reaches a resumed caller; the current rows then
            // overwrite them with the newest present state.
            let mut datums = rows.remove(doc_id).unwrap_or_default();
            if move_ins.contains(doc_id) {
                datums.extend(current.remove(doc_id).unwrap_or_default());
            }
            for (datum_key, datum) in datums {
                if kinds.as_ref().is_some_and(|kinds| {
                    !kinds
                        .get(doc_id)
                        .is_some_and(|reached| reached.allows(&datum_key))
                }) {
                    continue;
                }
                events.push(DatumEvent::Datum {
                    revision,
                    doc_id: doc_id.clone(),
                    datum_key,
                    datum,
                });
            }
        }
        Ok(events)
    }

    /// The present selected datums of `docs`, keyed by document and datum key, in one query per
    /// selected tag or key (a single query for `All`) regardless of how many documents.
    async fn selected_datums(
        store: &DatumSetStore,
        docs: &BTreeSet<DocId>,
        selection: &DatumSelection,
    ) -> Result<BTreeMap<DocId, BTreeMap<DatumKey, ObservedDatum>>, DocsError> {
        let mut records = Vec::new();
        match selection {
            DatumSelection::All => {
                records.extend(
                    store
                        .query_docs(docs, None, None)
                        .await
                        .map_err(repository)?,
                );
            }
            DatumSelection::Of { tags, keys } => {
                for tag in tags {
                    records.extend(
                        store
                            .query_docs(docs, Some(tag), None)
                            .await
                            .map_err(repository)?,
                    );
                }
                for key in keys {
                    records.extend(
                        store
                            .query_docs(docs, None, Some(key))
                            .await
                            .map_err(repository)?,
                    );
                }
            }
        }
        let mut datums: BTreeMap<DocId, BTreeMap<DatumKey, ObservedDatum>> = BTreeMap::new();
        for record in records {
            datums.entry(record.route.doc_id).or_default().insert(
                record.route.datum_key,
                ObservedDatum::Present {
                    doc_heads: record.doc_heads,
                    version: DatumVersion {
                        heads: record.datum_heads,
                        clock: record.clock,
                    },
                },
            );
        }
        Ok(datums)
    }
}

fn observed(membership: DatumMembership) -> ObservedDatum {
    match membership {
        DatumMembership::Present {
            doc_heads,
            datum_heads,
            clock,
        } => ObservedDatum::Present {
            doc_heads,
            version: DatumVersion {
                heads: datum_heads,
                clock,
            },
        },
        DatumMembership::Removed {
            doc_heads,
            datum_heads,
            clock,
        } => ObservedDatum::Removed {
            doc_heads,
            version: DatumVersion {
                heads: datum_heads,
                clock,
            },
        },
    }
}

/// Every drawer an `InDrawer` clause of the predicate names, nested ones included. A listing move is
/// re-evaluated against this set: a drawer under a `Not` or an `Or` still decides membership, so
/// collecting only the anchors would miss it.
fn predicate_drawers(predicate: &Predicate) -> Vec<DocId> {
    predicate_drawer_clauses(predicate)
        .into_iter()
        .map(|(drawer_id, _)| drawer_id.clone())
        .collect()
}

fn predicate_drawer_clauses(
    predicate: &Predicate,
) -> Vec<(&DocId, big_cabinet_core::drawer::DrawerAccess)> {
    fn collect<'a>(
        predicate: &'a Predicate,
        drawers: &mut Vec<(&'a DocId, big_cabinet_core::drawer::DrawerAccess)>,
    ) {
        match predicate {
            Predicate::InDrawer {
                drawer_id,
                at_least,
                ..
            } => drawers.push((drawer_id, *at_least)),
            Predicate::And { clauses } | Predicate::Or { clauses } => {
                for clause in clauses {
                    collect(clause, drawers);
                }
            }
            Predicate::Not { inner } => collect(inner, drawers),
            Predicate::HasTag { .. }
            | Predicate::HasKey { .. }
            | Predicate::IsDoc { .. }
            | Predicate::HasReferenceTo { .. } => {}
        }
    }
    let mut drawers = Vec::new();
    collect(predicate, &mut drawers);
    drawers
}
