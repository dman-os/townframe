//! Why an item of a drawer can be read or edited: the grants on it, read from the certificates.

use big_cabinet_core::drawer::DescribeAccess;
use big_cabinet_core::drawer::GrantedTo;
use big_cabinet_core::drawer::ItemAccess;
use big_cabinet_core::drawer::ItemGrant;
use big_cabinet_core::drawer::Listing;

use super::*;

impl KeylineDrawers {
    /// Explain who reaches an item through a drawer. It is told of as one the drawer does not list if
    /// it neither is nor was there and this node's seat reaches nothing of it, so that asking says
    /// nothing about a document the caller only knows the id of. A caller that may only use the
    /// drawers its handle names is told of what they list.
    pub async fn describe_access(
        &self,
        caller: &DomainAuthority<HostScope>,
        params: DescribeAccess,
    ) -> Result<ItemAccess, HostError> {
        let DescribeAccess { drawer, item } = params;
        let Target { key, doc } = target(&item)?;
        let open = self.open_drawer(drawer).await?;
        let state = self.index.listing_detail(drawer, &key).await;
        let (listing, added_by) = match state.map_err(repository)? {
            Some((state, added_by)) if state.removed => (Listing::Removed, added_by),
            Some((state, added_by)) if state.listed => (Listing::Listed, added_by),
            _ => (Listing::Unlisted, None),
        };
        let node = self.node_of_item(&item).await?;
        let (seat, everyone) = match node {
            Some(node) => {
                let seat = Identifier::from(open.acting().device);
                let held = self.hive.standing(node, &[seat, open.node()]).await;
                (held[0], held[1])
            }
            None => (None, None),
        };
        let told = match (listing, narrowed(caller)) {
            (Listing::Listed, _) | (Listing::Removed, None) => true,
            (Listing::Removed, Some(scope)) => {
                scope.drawers.get(&drawer) >= Some(&DrawerAccess::Write)
            }
            (Listing::Unlisted, None) => seat.is_some(),
            (Listing::Unlisted, Some(_)) => false,
        };
        if !told {
            return Err(HostError::NotListed(doc));
        }
        let grants = match node {
            Some(node) => self.grants_on(caller, &open, &item, node).await?,
            None => Vec::new(),
        };
        let entry = self
            .entries_of(&open, caller, vec![(item, added_by)])
            .await?;
        Ok(ItemAccess {
            entry: entry.into_iter().next().expect("one item is one entry"),
            listing,
            drawer_has: can_of_power(everyone),
            grants,
        })
    }

    async fn grants_on(
        &self,
        caller: &DomainAuthority<HostScope>,
        open: &OpenDrawer,
        item: &Item,
        node: Identifier,
    ) -> Result<Vec<ItemGrant>, HostError> {
        let seats: BTreeMap<Identifier, DrawerId> = self
            .realms
            .all()
            .await?
            .into_iter()
            .map(|realm| (realm.device.into(), realm.drawer))
            .collect();
        let mut subjects = vec![node];
        // A child with managed links has its parents there, and only its own members know the node.
        if let Item::Drawer(child) = item
            && self.realms.get(child.drawer).await?.is_some()
            && let Some(links) = self
                .open_drawer(child.drawer)
                .await?
                .descriptor()
                .role(&RoleKind::Links)
        {
            subjects.push(Identifier::from_bytes(links.0).expect("a role is a valid key"));
        }
        let members = open.recorded_members().await?;
        let shared = open.descriptor().role(&RoleKind::Shared);
        let withdraws = |from: &DrawerId| {
            narrowed(caller)
                .is_none_or(|scope| scope.drawers.get(from) >= Some(&DrawerAccess::Write))
        };
        let mut grants: BTreeMap<(GrantedTo, Identifier, Identifier), ItemGrant> = BTreeMap::new();
        for edge in self
            .hive
            .delegations_about(&subjects)
            .await
            .into_values()
            .flatten()
        {
            let can = can_of_power(edge.conveys);
            // What the item was founded with is its owner's, and `origin` says that.
            if can == Can::None || edge.issuer == edge.subject {
                continue;
            }
            let from = seats.get(&edge.issuer);
            let audience = GroupKey(edge.audience.to_bytes());
            let (to, member) = if edge.audience == open.node() || shared == Some(audience) {
                (GrantedTo::Drawer, None)
            } else if members.contains(&audience) {
                (GrantedTo::Member, Some(MemberId(audience)))
            } else if from == Some(&open.drawer()) {
                (GrantedTo::Elsewhere, None)
            } else {
                continue;
            };
            let share = from.filter(|from| withdraws(from)).map(|from| {
                let made = Made {
                    from: *from,
                    audience: edge.audience,
                    resource: match item {
                        Item::Doc(_) => DocumentId::from(edge.subject).into(),
                        _ => GroupId::from(edge.subject).into(),
                    },
                };
                made.id()
            });
            // A level raised later is another certificate of the same grant.
            let grant = grants
                .entry((to, edge.audience, edge.issuer))
                .or_insert(ItemGrant {
                    to,
                    member,
                    can,
                    share,
                });
            grant.can = grant.can.max(can);
        }
        Ok(grants.into_values().collect())
    }
}
