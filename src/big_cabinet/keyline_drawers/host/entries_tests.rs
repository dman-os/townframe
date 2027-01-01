//! A drawer's collection through the service: `listEntries`, `addEntry`, `removeEntry`, `shareDoc` and
//! `unshare`.

use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::Can;
use big_cabinet_core::drawer::Change;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::Entry;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::MemberId;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::ShareDoc;
use big_cabinet_core::drawer::ShareId;
use big_cabinet_core::drawer::Unshare;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::service::AddEntry;
use big_cabinet_core::drawer::service::Added;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::ListEntries;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::RemoveEntry;
use big_cabinet_core::drawer::service::Removed;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::MemberLevel;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;

use crate::keyline_drawers::host_service::tests::TestHost;
use crate::keyline_drawers::host_service::tests::boot_test_host;
use crate::keyline_drawers::invites::doc_ops::edit_hydrated;
use crate::keyline_drawers::invites::doc_ops::write_datum;
use crate::keyline_drawers::signed;
use crate::keyline_drawers::test_hive::start_datum_worker;

/// A node with two drawers it curates, and the worker that projects their rosters running.
struct Fixture {
    host: TestHost,
    worker: service_utils_rs::StopToken,
    operator: Authorization,
    drawer: DrawerId,
    other: DrawerId,
}

fn command(id: &str) -> CommandId {
    CommandId::try_from(id.to_owned()).unwrap()
}

fn node(key: GroupKey) -> Identifier {
    Identifier::from_bytes(key.0).unwrap()
}

/// The error a refused call answers with.
fn refusal<T: std::fmt::Debug>(reply: Result<T, ClientError<DrawersError>>) -> DrawersError {
    match reply {
        Err(ClientError::Method(error)) => error,
        other => panic!("expected a refusal: {other:?}"),
    }
}

impl Fixture {
    async fn boot() -> Self {
        let host = boot_test_host().await;
        let (worker, _) = start_datum_worker(host.service.drawers.datum_set(), &host.hive).await;
        let operator = Authorization::identity(host.authority.root);
        let drawer = host
            .service
            .client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                DefaultDrawer { capability: None },
            )
            .await
            .unwrap()
            .drawer;
        let other = host
            .service
            .client
            .call_with(
                RequestContext::root(),
                operator.metadata(),
                CreateDrawer {
                    capability: None,
                    command: command("create-other"),
                    accepts: None,
                },
            )
            .await
            .unwrap()
            .drawer;
        Self {
            host,
            worker,
            operator,
            drawer,
            other,
        }
    }

    async fn stop(self) {
        self.worker.stop().await;
        drop(self.host.service);
        self.host.stop.stop().await;
        self.host.authority_stop.stop().await;
        self.host.hive.shutdown().await;
    }

    /// A handle that reaches only `drawers`.
    async fn scoped<const N: usize>(
        &self,
        drawers: [(DrawerId, DrawerAccess); N],
    ) -> Authorization {
        let minted = self
            .host
            .service
            .client
            .call_with(
                RequestContext::root(),
                self.operator.metadata(),
                MintHostCapability {
                    capability: None,
                    scope: HostScope {
                        drawers: drawers.into(),
                        ..Default::default()
                    },
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .unwrap();
        Authorization::identity(minted.capability_id)
    }

    /// A document owned by `drawer`, which lists it from its founding on.
    async fn doc_of(&self, drawer: DrawerId) -> DocId {
        self.host
            .service
            .drawers
            .create_owned(drawer, "a document")
            .await
            .unwrap()
    }

    async fn page(
        &self,
        auth: &Authorization,
        drawer: DrawerId,
        removed: bool,
    ) -> Result<Vec<Entry>, ClientError<DrawersError>> {
        let page = self
            .host
            .service
            .client
            .call_with(
                RequestContext::root(),
                auth.metadata(),
                ListEntries {
                    drawer,
                    after: 0,
                    limit: 0,
                    hold_ms: 0,
                    removed,
                },
            )
            .await?;
        assert!(page.complete);
        Ok(page
            .changes
            .into_iter()
            .map(|change| match change {
                Change::Put(put) => put.entry,
                other => panic!("a snapshot is all puts: {other:?}"),
            })
            .collect())
    }

    async fn listed(&self, drawer: DrawerId) -> Vec<Entry> {
        self.page(&self.operator, drawer, false).await.unwrap()
    }

    async fn removed(&self, drawer: DrawerId) -> Vec<Entry> {
        self.page(&self.operator, drawer, true).await.unwrap()
    }

    async fn add(
        &self,
        auth: &Authorization,
        id: &str,
        drawer: DrawerId,
        item: &Item,
        share: Share,
    ) -> Result<Added, ClientError<DrawersError>> {
        self.host
            .service
            .client
            .call_with(
                RequestContext::root(),
                auth.metadata(),
                AddEntry {
                    command: command(id),
                    drawer,
                    item: item.clone(),
                    share,
                },
            )
            .await
    }

    async fn remove(
        &self,
        auth: &Authorization,
        id: &str,
        drawer: DrawerId,
        item: &Item,
    ) -> Result<Removed, ClientError<DrawersError>> {
        self.host
            .service
            .client
            .call_with(
                RequestContext::root(),
                auth.metadata(),
                RemoveEntry {
                    command: command(id),
                    drawer,
                    item: item.clone(),
                },
            )
            .await
    }

    async fn share_doc(
        &self,
        auth: &Authorization,
        id: &str,
        doc: &DocId,
        with: GroupKey,
        level: Level,
    ) -> Result<ShareId, ClientError<DrawersError>> {
        let params = ShareDoc {
            command: command(id),
            doc: doc.clone(),
            with: MemberId(with),
            level,
            from: self.drawer,
        };
        let client = &self.host.service.client;
        client
            .call_with(RequestContext::root(), auth.metadata(), params)
            .await
            .map(|shared| shared.share)
    }

    async fn unshare(
        &self,
        auth: &Authorization,
        id: &str,
        share: &ShareId,
    ) -> Result<(), ClientError<DrawersError>> {
        let params = Unshare {
            command: command(id),
            share: share.clone(),
        };
        let client = &self.host.service.client;
        client
            .call_with(RequestContext::root(), auth.metadata(), params)
            .await
    }

    /// Somebody admitted to `drawer` who may read what is in it.
    async fn reader(&self) -> GroupKey {
        let hive = &self.host.hive;
        let member = self.host.people[0].invitee(hive, self.drawer).await.group;
        let open = self.host.service.drawers.open_drawer(self.drawer).await;
        open.unwrap()
            .add_member(node(member), MemberLevel::Read)
            .await
            .unwrap();
        member
    }

    async fn standing(&self, doc: &DocId, who: GroupKey) -> Option<Power> {
        let doc = crate::hive::document_id(doc).unwrap().into();
        self.host.hive.standing(doc, &[node(who)]).await[0]
    }

    async fn root_roster(&self, drawer: DrawerId) -> DocId {
        let open = self.host.service.drawers.open_drawer(drawer).await.unwrap();
        crate::hive::doc_id(open.verified_roster_source().await.unwrap())
    }

    /// How many grants this node holds on `doc`, which says whether a retry made another.
    async fn grants_on(&self, doc: &DocId) -> usize {
        let target = crate::hive::document_id(doc).unwrap().into();
        self.host.hive.delegations_about(&[target]).await[&target].len()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drawer_whose_rosters_were_not_read_yet_shows_what_is_written_to_it() {
    let fx = Fixture::boot().await;
    let foreign = fx.doc_of(fx.other).await;
    // How a drawer that has just admitted this node stands until the follower gets to it.
    let forget = async || {
        fx.host
            .service
            .drawers
            .datum_set()
            .replace_roster_docs(fx.drawer, &[])
            .await
            .unwrap();
        assert_eq!(fx.listed(fx.drawer).await, []);
    };
    forget().await;
    let created = fx.doc_of(fx.drawer).await;
    let docs = async || -> BTreeSet<DocId> {
        let entries = fx.listed(fx.drawer).await;
        entries
            .into_iter()
            .map(|entry| match entry.item {
                Item::Doc(item) => item.doc,
                other => panic!("not a document: {other:?}"),
            })
            .collect()
    };
    let default = docs().await;
    assert!(default.contains(&created));
    forget().await;
    let item = Item::doc(foreign.clone());
    fx.add(&fx.operator, "add", fx.drawer, &item, Share::none())
        .await
        .unwrap();
    assert_eq!(docs().await, &default | &BTreeSet::from([foreign]));
    fx.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_write_shows_in_the_next_listing_and_replays_its_receipt() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let item = Item::doc(fx.doc_of(fx.drawer).await);
    let founded = fx.listed(fx.drawer).await;

    // Adding what is already listed changes nothing, and still leaves its receipt.
    let added = fx
        .add(operator, "add", fx.drawer, &item, Share::none())
        .await
        .unwrap();
    assert_eq!(added.share, None);
    assert_eq!(
        (added.entry.origin, added.entry.you_can),
        (EntryKind::Owned, Can::Edit)
    );
    assert_eq!(founded, std::slice::from_ref(&added.entry));
    assert_eq!(
        fx.listed(fx.drawer).await,
        std::slice::from_ref(&added.entry)
    );

    let removed = fx
        .remove(operator, "remove", fx.drawer, &item)
        .await
        .unwrap();
    assert_eq!(
        removed.drawer_still_has,
        Can::Edit,
        "removing revokes nothing"
    );
    assert_eq!(fx.listed(fx.drawer).await, []);
    assert_eq!(
        fx.removed(fx.drawer).await,
        std::slice::from_ref(&added.entry)
    );

    // A replay answers from the ledger: the first add doesn't undo the removal that came after it.
    let replayed = fx
        .add(operator, "add", fx.drawer, &item, Share::none())
        .await
        .unwrap();
    assert_eq!(replayed, added);
    assert_eq!(fx.listed(fx.drawer).await, []);

    let back = fx
        .add(operator, "add-back", fx.drawer, &item, Share::none())
        .await
        .unwrap();
    assert_eq!(back.entry, added.entry);
    assert_eq!(fx.listed(fx.drawer).await, [added.entry]);
    assert_eq!(fx.removed(fx.drawer).await, []);
    assert_eq!(
        fx.remove(operator, "remove", fx.drawer, &item)
            .await
            .unwrap(),
        removed
    );
    assert_eq!(fx.listed(fx.drawer).await.len(), 1);

    fx.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_write_leaves_the_listing_alone() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let item = Item::doc(fx.doc_of(fx.other).await);

    // An id that made a drawer, and an id that added to another drawer.
    fx.add(operator, "add-to-other", fx.other, &item, Share::none())
        .await
        .unwrap();
    for id in ["create-other", "add-to-other"] {
        let reused = fx.add(operator, id, fx.drawer, &item, Share::none()).await;
        assert!(
            matches!(refusal(reused), DrawersError::CommandReused { .. }),
            "{id}"
        );
    }
    assert!(matches!(
        refusal(fx.remove(operator, "remove", fx.drawer, &item).await),
        DrawersError::NotListed { .. }
    ));
    let unknown: Item =
        serde_json::from_value(serde_json::json!({ "$type": "org.example.future.item" })).unwrap();
    assert!(matches!(
        refusal(
            fx.add(operator, "unknown", fx.drawer, &unknown, Share::none())
                .await
        ),
        DrawersError::InvalidRequest
    ));

    let reader = fx.scoped([(fx.drawer, DrawerAccess::Read)]).await;
    for denied in [
        fx.add(&reader, "reader-add", fx.drawer, &item, Share::none())
            .await
            .map(drop),
        fx.remove(&reader, "reader-remove", fx.drawer, &item)
            .await
            .map(drop),
        fx.page(&reader, fx.drawer, true).await.map(drop),
    ] {
        assert_eq!(refusal(denied), DrawersError::Denied);
    }
    assert_eq!(fx.page(&reader, fx.drawer, false).await.unwrap(), []);

    fx.stop().await;
}

/// The seat a grant is signed by is the one the caller names, and nothing falls back to another.
#[tokio::test(flavor = "multi_thread")]
async fn an_item_is_shared_from_the_drawer_the_caller_names() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let doc = fx.doc_of(fx.other).await;
    let item = Item::doc(doc.clone());

    // Listed without a grant: a visible entry nobody in this drawer can open.
    let added = fx
        .add(operator, "list", fx.drawer, &item, Share::none())
        .await
        .unwrap();
    assert_eq!(
        (added.entry.origin, added.entry.you_can),
        (EntryKind::Shared, Can::None)
    );
    let removed = fx
        .remove(operator, "unlist", fx.drawer, &item)
        .await
        .unwrap();
    assert_eq!(removed.drawer_still_has, Can::None);

    let grants = fx.grants_on(&doc).await;
    let here = Share::grant(Level::Read, fx.drawer);
    assert_eq!(
        refusal(fx.add(operator, "here", fx.drawer, &item, here).await),
        DrawersError::Denied
    );
    assert_eq!(fx.listed(fx.drawer).await, []);
    assert_eq!(fx.grants_on(&doc).await, grants);

    let there = Share::grant(Level::Edit, fx.other);
    let shared = fx
        .add(operator, "there", fx.drawer, &item, there.clone())
        .await
        .unwrap();
    assert!(shared.share.is_some());
    assert_eq!(
        (shared.entry.origin, shared.entry.you_can),
        (EntryKind::Shared, Can::Edit)
    );
    assert_eq!(
        fx.listed(fx.drawer).await,
        std::slice::from_ref(&shared.entry)
    );
    assert_eq!(fx.grants_on(&doc).await, grants + 1);

    // The same share again is the same grant, not another.
    let again = fx
        .add(operator, "again", fx.drawer, &item, there)
        .await
        .unwrap();
    assert_eq!(again, shared);
    assert_eq!(fx.grants_on(&doc).await, grants + 1);
    let removed = fx
        .remove(operator, "remove", fx.drawer, &item)
        .await
        .unwrap();
    assert_eq!(removed.drawer_still_has, Can::Edit);

    fx.stop().await;
}

/// A drawer shared into another is listed there as a child, reached at the granted level.
#[tokio::test(flavor = "multi_thread")]
async fn a_drawer_is_added_with_access_from_itself() {
    let fx = Fixture::boot().await;
    let item = Item::drawer(fx.other);
    let added = fx
        .add(
            &fx.operator,
            "child",
            fx.drawer,
            &item,
            Share::grant(Level::Read, fx.other),
        )
        .await
        .unwrap();
    assert_eq!(added.entry.you_can, Can::Read);
    assert_eq!(fx.listed(fx.drawer).await, [added.entry]);
    fx.stop().await;
}

/// A drawer with managed links takes its parents through them, so that its managers can cut one.
#[tokio::test(flavor = "multi_thread")]
async fn a_drawer_with_managed_links_is_added_through_them() {
    let fx = Fixture::boot().await;
    let mut child = fx.host.service.drawers.open_drawer(fx.other).await.unwrap();
    child.add_links_role().await.unwrap();
    let links = node(child.role_node(RoleKind::Links).unwrap());
    let added = fx
        .add(
            &fx.operator,
            "child",
            fx.drawer,
            &Item::drawer(fx.other),
            Share::grant(Level::Read, fx.other),
        )
        .await
        .unwrap();
    assert_eq!(added.entry.you_can, Can::Read);
    let node_of = async |drawer| {
        let drawers = &fx.host.service.drawers;
        drawers.node_of(drawer).await.unwrap().unwrap()
    };
    let parent = node_of(fx.drawer).await;
    let other = child.node();
    let hive = &fx.host.hive;
    let edges = hive.delegations_about(&[links, other]).await;
    let to_parent = |subject: Identifier| {
        let edges = edges[&subject].iter();
        edges.filter(|edge| edge.audience == parent).count()
    };
    assert_eq!(to_parent(links), 1);
    assert_eq!(to_parent(other), 0);
    drop(child);
    fx.stop().await;
}

/// The node's identity in `from` may reach more than the caller's handle does, so the handle has to
/// cover that drawer too, at the level it gives away.
#[tokio::test(flavor = "multi_thread")]
async fn a_scoped_handle_cannot_share_out_of_a_drawer_it_does_not_reach() {
    let fx = Fixture::boot().await;
    let doc = fx.doc_of(fx.other).await;
    let item = Item::doc(doc.clone());
    let grants = fx.grants_on(&doc).await;

    let one = fx.scoped([(fx.drawer, DrawerAccess::Write)]).await;
    let both = fx
        .scoped([
            (fx.drawer, DrawerAccess::Write),
            (fx.other, DrawerAccess::Read),
        ])
        .await;
    for (auth, id, level) in [(&one, "one", Level::Read), (&both, "both", Level::Edit)] {
        let denied = fx
            .add(auth, id, fx.drawer, &item, Share::grant(level, fx.other))
            .await;
        assert_eq!(refusal(denied), DrawersError::Denied, "{id}");
    }
    assert_eq!(fx.grants_on(&doc).await, grants);
    assert_eq!(fx.listed(fx.drawer).await, []);

    let read = fx
        .add(
            &both,
            "read",
            fx.drawer,
            &item,
            Share::grant(Level::Read, fx.other),
        )
        .await
        .unwrap();
    assert_eq!(read.entry.you_can, Can::Read);
    fx.stop().await;
}

/// A grant from another drawer is written before the entry. When the entry can't be written, the
/// caller learns that the drawer now has access, and a retry doesn't grant it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_entry_after_a_cross_drawer_grant_says_so() {
    let fx = Fixture::boot().await;
    let doc = fx.doc_of(fx.other).await;
    let item = Item::doc(doc.clone());
    let grants = fx.grants_on(&doc).await;

    // An unsigned value sits in the item's slot, which a signed edit refuses to build on.
    let device = fx
        .host
        .service
        .drawers
        .realm(fx.drawer)
        .await
        .unwrap()
        .device;
    let slot = doc.to_string();
    edit_hydrated(
        &fx.host.hive,
        &fx.root_roster(fx.drawer).await,
        device,
        move |tx| write_datum(tx, &slot, &DrawerDocEntry::listed()),
    )
    .await
    .unwrap();

    for attempt in 0..2 {
        let reply = fx
            .add(
                &fx.operator,
                "share",
                fx.drawer,
                &item,
                Share::grant(Level::Read, fx.other),
            )
            .await;
        assert!(
            matches!(refusal(reply), DrawersError::SharedButNotAdded { .. }),
            "attempt {attempt}"
        );
        assert_eq!(fx.grants_on(&doc).await, grants + 1);
    }
    assert_eq!(fx.listed(fx.drawer).await, []);
    fx.stop().await;
}

/// Writes that race on one roster all land: each reads what won before it. The last word is the
/// listing's, and an add never takes back a removal it did not see.
#[tokio::test(flavor = "multi_thread")]
async fn racing_adds_and_removals_all_land() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let contested = Item::doc(fx.doc_of(fx.drawer).await);
    let mut others = Vec::new();
    for _ in 0..4 {
        others.push(Item::doc(fx.doc_of(fx.other).await));
    }

    let adds = futures::future::join_all(others.iter().enumerate().map(|(n, item)| {
        let id = format!("add-{n}");
        let fx = &fx;
        async move {
            fx.add(operator, &id, fx.drawer, item, Share::none())
                .await
                .unwrap()
        }
    }));
    let removals = futures::future::join_all((0..4).map(|n| {
        let id = format!("remove-{n}");
        let (fx, contested) = (&fx, &contested);
        async move { fx.remove(operator, &id, fx.drawer, contested).await }
    }));
    let (added, removed) = futures::join!(adds, removals);
    for reply in removed {
        assert_eq!(reply.unwrap().drawer_still_has, Can::Edit);
    }

    // Every removal is its own key, so an add has to have seen all four to undo them.
    let Item::Doc(doc) = &contested else {
        unreachable!()
    };
    let key = DatumKey::from_text(DrawerDocEntry::ID, doc.doc.to_string()).unwrap();
    let root = fx.root_roster(fx.drawer).await;
    let state = signed::read_value(&fx.host.hive, &root, key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state["removals"].as_object().unwrap().len(), 4, "{state}");

    let listed: BTreeSet<_> = fx
        .listed(fx.drawer)
        .await
        .iter()
        .map(|entry| serde_json::to_string(&entry.item).unwrap())
        .collect();
    let expected: BTreeSet<_> = added
        .iter()
        .map(|added| serde_json::to_string(&added.entry.item).unwrap())
        .collect();
    assert_eq!(listed, expected);
    assert_eq!(expected.len(), 4);
    fx.stop().await;
}

/// A share reaches one member and no listing, and taking it back leaves what the drawer gives them.
#[tokio::test(flavor = "multi_thread")]
async fn a_document_is_shared_with_one_member_and_taken_back() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let doc = fx.doc_of(fx.drawer).await;
    let member = fx.reader().await;
    let other = fx.reader().await;
    let listed = fx.listed(fx.drawer).await;
    assert_eq!(fx.standing(&doc, member).await, Some(Power::Read));

    let share = fx
        .share_doc(operator, "share", &doc, member, Level::Edit)
        .await
        .unwrap();
    assert_eq!(fx.standing(&doc, member).await, Some(Power::Edit));
    assert_eq!(fx.standing(&doc, other).await, Some(Power::Read));
    assert_eq!(fx.listed(fx.drawer).await, listed);

    // The same command answers again, and another one for less or the same finds the grant made.
    let grants = fx.grants_on(&doc).await;
    for (id, level) in [
        ("share", Level::Edit),
        ("again", Level::Edit),
        ("less", Level::Read),
    ] {
        let again = fx.share_doc(operator, id, &doc, member, level).await;
        assert_eq!(again.unwrap(), share, "{id}");
    }
    assert_eq!(fx.grants_on(&doc).await, grants);

    for id in ["take back", "take back", "take back again"] {
        fx.unshare(operator, id, &share).await.unwrap();
        assert_eq!(fx.standing(&doc, member).await, Some(Power::Read), "{id}");
    }

    // A withdrawal is not a ban, and its command does not undo a later share.
    let renewed = fx
        .share_doc(operator, "renew", &doc, member, Level::Edit)
        .await
        .unwrap();
    assert_eq!(renewed, share);
    fx.unshare(operator, "take back", &share).await.unwrap();
    assert_eq!(fx.standing(&doc, member).await, Some(Power::Edit));
    fx.stop().await;
}

/// A share made by `addEntry` is withdrawn by its id too. The entry stays, out of reach.
#[tokio::test(flavor = "multi_thread")]
async fn withdrawing_what_an_add_shared_leaves_the_entry_listed() {
    let fx = Fixture::boot().await;
    let doc = Item::doc(fx.doc_of(fx.other).await);
    let child = Item::drawer(fx.other);
    for (id, item) in [("doc", &doc), ("child", &child)] {
        let from_other = Share::grant(Level::Read, fx.other);
        let added = fx.add(&fx.operator, id, fx.drawer, item, from_other).await;
        let share = added.unwrap().share.unwrap();
        // The child reaches its own documents, so each is taken back before the next is added.
        fx.unshare(&fx.operator, &format!("take back {id}"), &share)
            .await
            .unwrap();
        let listed = fx.listed(fx.drawer).await;
        let entry = listed.iter().find(|entry| entry.item == *item).unwrap();
        assert_eq!(entry.you_can, Can::None, "{id}");
    }
    fx.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_share_or_its_withdrawal_is_refused_past_what_the_caller_holds() {
    let fx = Fixture::boot().await;
    let doc = fx.doc_of(fx.drawer).await;
    let elsewhere = fx.doc_of(fx.other).await;
    let member = fx.reader().await;
    let stranger = fx.host.people[0].invitee(&fx.host.hive, fx.drawer).await;
    let reads = fx.scoped([(fx.drawer, DrawerAccess::Read)]).await;
    let writes_other = fx.scoped([(fx.other, DrawerAccess::Write)]).await;
    let grants = fx.grants_on(&doc).await;

    for (id, auth, doc, with, level, refused) in [
        (
            "handle",
            &reads,
            &doc,
            member,
            Level::Edit,
            DrawersError::Denied,
        ),
        (
            "drawer",
            &writes_other,
            &doc,
            member,
            Level::Read,
            DrawersError::Denied,
        ),
        (
            "seat",
            &fx.operator,
            &elsewhere,
            member,
            Level::Read,
            DrawersError::Denied,
        ),
        (
            "stranger",
            &fx.operator,
            &doc,
            stranger.group,
            Level::Read,
            DrawersError::NotAMember(stranger.group),
        ),
    ] {
        let reply = fx.share_doc(auth, id, doc, with, level).await;
        assert_eq!(refusal(reply), refused, "{id}");
    }
    assert_eq!(fx.grants_on(&doc).await, grants);

    // Reading is enough to share reading, and not to withdraw what the seat gave.
    let share = fx
        .share_doc(&reads, "read", &doc, member, Level::Read)
        .await
        .unwrap();
    for (id, auth) in [("reads", &reads), ("writes other", &writes_other)] {
        let reply = fx.unshare(auth, id, &share).await;
        assert_eq!(refusal(reply), DrawersError::Denied, "{id}");
    }
    let never_made = share
        .as_str()
        .replace(&member.to_string(), &stranger.group.to_string());
    for id in [never_made, "nonsense".into(), format!("{share}:more")] {
        let id = ShareId::try_from(id).unwrap();
        let reply = fx.unshare(&fx.operator, "unknown", &id).await;
        let unknown = DrawersError::UnknownShare { share: id };
        assert_eq!(refusal(reply), unknown);
    }
    fx.unshare(&fx.operator, "take back", &share).await.unwrap();
    fx.stop().await;
}
