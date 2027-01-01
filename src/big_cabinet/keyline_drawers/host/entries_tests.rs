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
use big_cabinet_core::drawer::DescribeAccess;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::Entry;
use big_cabinet_core::drawer::EntryPage;
use big_cabinet_core::drawer::GrantedTo;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::Item;
use big_cabinet_core::drawer::ItemGrant;
use big_cabinet_core::drawer::Level;
use big_cabinet_core::drawer::Listing;
use big_cabinet_core::drawer::MemberId;
use big_cabinet_core::drawer::Share;
use big_cabinet_core::drawer::ShareDoc;
use big_cabinet_core::drawer::ShareId;
use big_cabinet_core::drawer::Unshare;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::InventoryEntry;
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
use big_cabinet_core::drawer::service::RemoveMember;
use big_cabinet_core::drawer::service::Removed;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_hive::MembershipBatch;
use big_hive::Plan;
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use sqlite_rs::SqlError;

use super::listing_edits;
use super::projected;
use super::roster_sources;
use super::target;
use crate::keyline_drawers::descriptor_doc;
use crate::keyline_drawers::host_service::tests::TestHost;
use crate::keyline_drawers::host_service::tests::boot_test_host;
use crate::keyline_drawers::invites::doc_ops::edit_hydrated;
use crate::keyline_drawers::invites::doc_ops::write_datum;
use crate::keyline_drawers::signed;
use crate::keyline_drawers::test_hive::start_datum_worker;
use crate::keyline_drawers::test_hive::whole;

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

    async fn poll(
        &self,
        auth: &Authorization,
        params: ListEntries,
    ) -> Result<EntryPage, ClientError<DrawersError>> {
        let client = &self.host.service.client;
        client
            .call_with(RequestContext::root(), auth.metadata(), params)
            .await
    }

    async fn page(
        &self,
        auth: &Authorization,
        drawer: DrawerId,
        removed: bool,
    ) -> Result<Vec<Entry>, ClientError<DrawersError>> {
        let params = ListEntries {
            removed,
            ..whole(drawer)
        };
        let page = self.poll(auth, params).await?;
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
            .admit(node(member), KnownInviteGrantRole::MemberRead)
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

/// Whoever holds a handle on a drawer gets what its seat holds on what it lists, so a handle can't list
/// something it does not already reach that far.
#[tokio::test(flavor = "multi_thread")]
async fn a_scoped_handle_adds_only_what_it_reaches_already() {
    let fx = Fixture::boot().await;
    let drawers = &fx.host.service.drawers;
    let device = drawers.realm(fx.drawer).await.unwrap().device;
    let unlisted = fx.host.hive.create_doc(device, big_hive::NewDoc::default());
    let unlisted = Item::doc(crate::hive::doc_id(unlisted.await.unwrap()));
    let elsewhere = Item::doc(fx.doc_of(fx.other).await);

    let one = fx.scoped([(fx.drawer, DrawerAccess::Write)]).await;
    let both = [
        (fx.drawer, DrawerAccess::Write),
        (fx.other, DrawerAccess::Read),
    ];
    let both = fx.scoped(both).await;
    for (id, auth, item) in [
        ("unlisted", &one, &unlisted),
        ("unlisted anywhere", &both, &unlisted),
        ("elsewhere", &one, &elsewhere),
    ] {
        let denied = fx.add(auth, id, fx.drawer, item, Share::none()).await;
        assert_eq!(refusal(denied), DrawersError::Denied, "{id}");
    }
    assert_eq!(fx.listed(fx.drawer).await, []);

    let read = fx.add(&both, "read", fx.drawer, &elsewhere, Share::none());
    assert_eq!(read.await.unwrap().entry.you_can, Can::None);
    // What was taken out can be put back by whoever may change the list.
    fx.add(&fx.operator, "add", fx.drawer, &unlisted, Share::none())
        .await
        .unwrap();
    fx.remove(&one, "remove", fx.drawer, &unlisted)
        .await
        .unwrap();
    let back = fx.add(&one, "back", fx.drawer, &unlisted, Share::none());
    assert_eq!(back.await.unwrap().entry.you_can, Can::Edit);
    fx.stop().await;
}

/// The seat reads and edits what a drawer keeps about itself by its office. Listing or sharing one
/// would hand that to whoever may use the drawer.
#[tokio::test(flavor = "multi_thread")]
async fn a_drawers_own_documents_are_not_its_entries() {
    let fx = Fixture::boot().await;
    let drawers = &fx.host.service.drawers;
    let member = fx.reader().await;
    let open = drawers.open_drawer(fx.drawer).await.unwrap();
    let about = open.descriptor();
    let mut own = vec![
        fx.drawer.doc(),
        about.manager_meta.clone(),
        about.member_list.clone(),
        about.inventories[0].doc.clone(),
    ];
    own.extend(about.roster.clone());
    own.extend(about.cipher_meta.clone());
    let curators = open.role_node(RoleKind::Curators).unwrap();
    let group = DocId::new(curators.0);
    for (n, doc) in own.iter().chain([&group]).enumerate() {
        let item = Item::doc(doc.clone());
        for share in [Share::none(), Share::grant(Level::Read, fx.drawer)] {
            let id = format!("add {n} {share:?}").replace(' ', "-");
            let id = &id[..id.len().min(60)];
            let reply = fx.add(&fx.operator, id, fx.drawer, &item, share).await;
            assert_eq!(refusal(reply), DrawersError::InvalidRequest, "{n}");
        }
        let taken = Share::grant(Level::Read, fx.drawer);
        let id = format!("take {n}");
        let reply = fx.add(&fx.operator, &id, fx.other, &item, taken).await;
        assert_eq!(refusal(reply), DrawersError::InvalidRequest, "{n}");
        let id = format!("share {n}");
        let reply = fx.share_doc(&fx.operator, &id, doc, member, Level::Read);
        assert_eq!(refusal(reply.await), DrawersError::InvalidRequest, "{n}");
    }
    assert_eq!(fx.listed(fx.drawer).await, []);

    // Another curator's node may write one in all the same.
    let device = open.acting().device;
    let sources = roster_sources(&open).await.unwrap();
    for doc in &own {
        let key = target(&Item::doc(doc.clone())).unwrap().key;
        let edits = listing_edits(drawers, device, &sources, &key).await;
        let mut plan = big_hive::Plan::<_, SqlError>::new(&fx.host.hive);
        for (handle, edit) in edits.unwrap() {
            plan.edit(&handle, device, edit);
        }
        fx.host.hive.write_docs(plan).await.unwrap();
    }
    projected(drawers, &open).await.unwrap();
    let listed = fx.listed(fx.drawer).await;
    assert_eq!(listed.len(), own.len());
    assert!(listed.iter().all(|entry| entry.you_can == Can::None));
    let reached = drawers.reached(fx.drawer, DrawerAccess::Write, None);
    assert_eq!(reached.await.unwrap(), []);
    // Being listed doesn't make one something to give away, and it can be taken out.
    let manager_meta = Item::doc(about.manager_meta.clone());
    let taken = Share::grant(Level::Edit, fx.drawer);
    let reply = fx.add(&fx.operator, "taken", fx.other, &manager_meta, taken);
    assert_eq!(refusal(reply.await), DrawersError::InvalidRequest);
    fx.remove(&fx.operator, "out", fx.drawer, &manager_meta)
        .await
        .unwrap();
    assert_eq!(fx.listed(fx.drawer).await.len(), own.len() - 1);
    drop(open);
    fx.stop().await;
}

/// A seat signs more edges than shares, and an id is only text.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_share_can_be_withdrawn_by_its_id() {
    let fx = Fixture::boot().await;
    let open = fx.host.service.drawers.open_drawer(fx.drawer).await;
    let open = open.unwrap();
    let device = open.acting().device;
    let role = |role| open.role_node(role).unwrap();
    let doc = fx.host.hive.create_doc(device, big_hive::NewDoc::default());
    let doc = crate::hive::doc_id(doc.await.unwrap());
    let group = fx.host.people[0]
        .invitee(&fx.host.hive, fx.drawer)
        .await
        .group;
    let mut batch = big_hive::MembershipBatch::new();
    let curators = GroupId::from(node(role(RoleKind::Curators)));
    batch.add(node(group), curators, Power::Read);
    open.commit(device, batch).await.unwrap();
    for (audience, kind, subject) in [
        (group, "drawer", role(RoleKind::Curators)),
        (role(RoleKind::Curators), "drawer", role(RoleKind::Members)),
        (
            role(RoleKind::Shared),
            "doc",
            GroupKey(doc.to_bytes32().unwrap()),
        ),
    ] {
        let id = format!("{}:{audience}:{kind}:{subject}", fx.drawer);
        let share = ShareId::try_from(id).unwrap();
        let reply = fx.unshare(&fx.operator, "role", &share).await;
        assert_eq!(refusal(reply), DrawersError::UnknownShare { share });
    }
    drop(open);
    fx.stop().await;
}

/// A descriptor can name any document as an inventory of its drawer.
#[tokio::test(flavor = "multi_thread")]
async fn a_descriptor_does_not_take_another_drawers_inventory() {
    let fx = Fixture::boot().await;
    let drawers = &fx.host.service.drawers;
    let owner = drawers.open_drawer(fx.drawer).await.unwrap();
    let inventory = owner.descriptor().inventories[0].clone();
    let other = drawers.open_drawer(fx.other).await.unwrap();
    let mut claims = other.descriptor().clone();
    let own = claims.inventories[0].doc.clone();
    claims.inventories.push(InventoryEntry {
        name: "claimed".into(),
        ..inventory.clone()
    });
    let steward = other.acting().steward;
    edit_hydrated(&fx.host.hive, &fx.other.doc(), steward, move |tx| {
        descriptor_doc::write(tx, &claims)
    })
    .await
    .unwrap();
    drop(other);
    let other = drawers.open_drawer(fx.other).await.unwrap();
    assert_eq!(other.descriptor().inventories.len(), 2);
    drawers.track(&other).await.unwrap();
    for (doc, drawer) in [(inventory.doc, fx.drawer), (own, fx.other)] {
        let kept = drawers.inventory_drawer(&doc).await.unwrap();
        assert_eq!(kept, Some(drawer));
    }
    drop((owner, other));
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

/// The changes of a page: each item, and what may be done with it if it is there.
fn changes(page: &EntryPage) -> Vec<(Item, Option<Can>)> {
    page.changes
        .iter()
        .map(|change| match change {
            Change::Put(put) => (put.entry.item.clone(), Some(put.entry.you_can)),
            Change::Gone(gone) => (gone.item.clone(), None),
            Change::Unknown(_) => panic!("an unknown change: {change:?}"),
        })
        .collect()
}

/// Pages of one follow each other without a gap, and what changes behind the cursor meanwhile comes
/// after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_is_paged_while_it_changes() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let mut items = Vec::new();
    for _ in 0..3 {
        items.push(Item::doc(fx.doc_of(fx.drawer).await));
    }
    // A document and a child drawer with one id are two items, and a page can end between them.
    items.push(Item::drawer(fx.other));
    items.push(Item::doc(fx.other.doc()));
    for (n, item) in items.iter().enumerate().skip(3) {
        let id = format!("add-{n}");
        fx.add(operator, &id, fx.drawer, item, Share::none())
            .await
            .unwrap();
    }

    let next = async |after| {
        let params = ListEntries {
            after,
            limit: 1,
            ..whole(fx.drawer)
        };
        let page = fx.poll(operator, params).await.unwrap();
        assert!(page.through > after && !page.complete, "{page:?}");
        page
    };
    let first = next(0).await;
    let [(first_item, Some(_))] = &changes(&first)[..] else {
        panic!("one entry: {first:?}")
    };
    fx.remove(operator, "remove", fx.drawer, first_item)
        .await
        .unwrap();

    let mut seen = Vec::new();
    let mut page = first.clone();
    while !page.caught_up {
        page = next(page.through).await;
        seen.extend(changes(&page));
    }
    assert_eq!(seen.pop(), Some((first_item.clone(), None)));
    let mut names: Vec<_> = seen.iter().map(|(item, _)| item.clone()).collect();
    names.push(first_item.clone());
    assert_eq!(names.len(), items.len());
    assert!(items.iter().all(|item| names.contains(item)));
    assert!(seen.iter().all(|(_, can)| can.is_some()));

    // The listing itself has no trace of what left it, and the end stays the end.
    let listed = fx.listed(fx.drawer).await;
    assert_eq!(listed.len(), items.len() - 1);
    let after_end = ListEntries {
        after: page.through,
        ..whole(fx.drawer)
    };
    let end = fx.poll(operator, after_end).await.unwrap();
    assert_eq!((changes(&end), end.through), (Vec::new(), page.through));
    assert!(end.caught_up && !end.complete);
    fx.stop().await;
}

/// A held poll answers when the drawer changes: an entry added, a child drawer, a removal, and a
/// document whose readers changed without its entry moving.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_poll_answers_what_changes() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let hold = |after| ListEntries {
        after,
        hold_ms: 15_000,
        ..whole(fx.drawer)
    };
    fx.doc_of(fx.drawer).await;
    let mut through = fx.poll(operator, whole(fx.drawer)).await.unwrap().through;

    let doc = fx.doc_of(fx.other).await;
    let (item, child) = (Item::doc(doc.clone()), Item::drawer(fx.other));
    let hive = &fx.host.hive;
    let seat = {
        let open = fx.host.service.drawers.open_drawer(fx.drawer).await;
        Identifier::from(open.unwrap().acting().device)
    };
    let owner = {
        let open = fx.host.service.drawers.open_drawer(fx.other).await;
        open.unwrap().acting().device
    };
    for step in ["add", "child", "share", "remove"] {
        let change = async {
            match step {
                "add" => drop(
                    fx.add(operator, step, fx.drawer, &item, Share::none())
                        .await
                        .unwrap(),
                ),
                "child" => drop(
                    fx.add(operator, step, fx.drawer, &child, Share::none())
                        .await
                        .unwrap(),
                ),
                "share" => {
                    let doc = crate::hive::document_id(&doc).unwrap();
                    let mut batch = MembershipBatch::new();
                    batch.add(seat, doc, Power::Read);
                    let mut plan = Plan::<_, SqlError>::new(hive);
                    plan.memberships(owner, batch);
                    hive.write_docs(plan).await.unwrap();
                }
                _ => drop(fx.remove(operator, step, fx.drawer, &item).await.unwrap()),
            }
        };
        let expected = match step {
            "add" => (item.clone(), Some(Can::None)),
            "child" => (child.clone(), Some(Can::None)),
            "share" => (item.clone(), Some(Can::Read)),
            _ => (item.clone(), None),
        };
        // The grants the documents were founded with are read behind this, and name an item again
        // whenever they are.
        let answered = async {
            loop {
                let page = fx.poll(operator, hold(through)).await.unwrap();
                assert!(page.caught_up && !page.complete, "{page:?}");
                assert!(page.through > through, "{step} was not told");
                through = page.through;
                if changes(&page).contains(&expected) {
                    break;
                }
            }
        };
        futures::join!(answered, change);
    }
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

/// Every grant that a drawer has to do with is told once, with what withdraws it if the caller may.
#[tokio::test(flavor = "multi_thread")]
async fn access_is_explained_by_its_grants() {
    let fx = Fixture::boot().await;
    let operator = &fx.operator;
    let access = async |auth: &Authorization, drawer, item: &Item| {
        let params = DescribeAccess {
            drawer,
            item: item.clone(),
        };
        let client = &fx.host.service.client;
        client
            .call_with(RequestContext::root(), auth.metadata(), params)
            .await
    };
    let grant = |to, member: Option<GroupKey>, can, share: Option<&ShareId>| ItemGrant {
        to,
        member: member.map(MemberId),
        can,
        share: share.cloned(),
    };

    // Owned: the drawer needs no grant, and one member has more than the others.
    let doc = fx.doc_of(fx.drawer).await;
    let item = Item::doc(doc.clone());
    let member = fx.reader().await;
    for (id, level) in [("read", Level::Read), ("edit", Level::Edit)] {
        fx.share_doc(operator, id, &doc, member, level)
            .await
            .unwrap();
    }
    let share = fx
        .share_doc(operator, "edit", &doc, member, Level::Edit)
        .await
        .unwrap();
    let owned = access(operator, fx.drawer, &item).await.unwrap();
    let to_member = grant(GrantedTo::Member, Some(member), Can::Edit, Some(&share));
    assert_eq!(owned.listing, Listing::Listed);
    assert_eq!(owned.drawer_has, Can::Edit);
    assert_eq!(owned.entry, fx.listed(fx.drawer).await.pop().unwrap());
    assert_eq!(owned.grants, std::slice::from_ref(&to_member));

    // Given to another drawer from here: each side sees it from where it stands.
    let added = fx
        .add(
            operator,
            "give",
            fx.other,
            &item,
            Share::grant(Level::Read, fx.drawer),
        )
        .await
        .unwrap();
    let given = added.share.unwrap();
    let here = access(operator, fx.drawer, &item).await.unwrap();
    let elsewhere = grant(GrantedTo::Elsewhere, None, Can::Read, Some(&given));
    assert_eq!(here.grants, [to_member.clone(), elsewhere.clone()]);

    // Removing the member takes back membership, not what was shared with them directly:
    // describeAccess still shows that grant so it can be withdrawn via unshare.
    fx.host
        .service
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            RemoveMember {
                command: command("remove-member"),
                drawer: fx.drawer,
                member: MemberId(member),
            },
        )
        .await
        .unwrap();
    let after_removal = access(operator, fx.drawer, &item).await.unwrap();
    assert_eq!(after_removal.grants, [to_member, elsewhere]);
    let there = access(operator, fx.other, &item).await.unwrap();
    assert_eq!(there.drawer_has, Can::Read);
    assert_eq!(there.entry.origin, EntryKind::Shared);
    let to_drawer = grant(GrantedTo::Drawer, None, Can::Read, Some(&given));
    assert_eq!(there.grants, [to_drawer]);

    // Off the list the drawer still has it. A handle on that drawer alone is told so if it may add it
    // back, and nobody's withdrawal is offered to it.
    fx.remove(operator, "remove", fx.other, &item)
        .await
        .unwrap();
    let writer = fx.scoped([(fx.other, DrawerAccess::Write)]).await;
    let removed = access(&writer, fx.other, &item).await.unwrap();
    assert_eq!(removed.listing, Listing::Removed);
    assert_eq!(removed.drawer_has, Can::Read);
    assert_eq!(
        removed.grants,
        [grant(GrantedTo::Drawer, None, Can::Read, None)]
    );
    let reader = fx.scoped([(fx.other, DrawerAccess::Read)]).await;
    let refused = refusal(access(&reader, fx.other, &item).await);
    assert!(
        matches!(refused, DrawersError::NotListed { .. }),
        "{refused:?}"
    );

    // Withdrawn, the drawer has nothing to do with it any more, and only what it once listed is left.
    fx.unshare(operator, "take back", &given).await.unwrap();
    let gone = access(operator, fx.other, &item).await.unwrap();
    assert_eq!((gone.drawer_has, gone.grants), (Can::None, Vec::new()));
    let unknown = Item::doc(fx.doc_of(fx.drawer).await);
    let refused = refusal(access(operator, fx.other, &unknown).await);
    assert!(
        matches!(refused, DrawersError::NotListed { .. }),
        "{refused:?}"
    );

    // A child drawer, given from itself.
    let child = Item::drawer(fx.other);
    let added = fx
        .add(
            operator,
            "child",
            fx.drawer,
            &child,
            Share::grant(Level::Read, fx.other),
        )
        .await
        .unwrap();
    let linked = access(operator, fx.drawer, &child).await.unwrap();
    assert_eq!(linked.drawer_has, Can::Read);
    let to_drawer = grant(GrantedTo::Drawer, None, Can::Read, added.share.as_ref());
    assert_eq!(linked.grants, [to_drawer]);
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
            DrawersError::NotAMember(MemberId(stranger.group)),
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
