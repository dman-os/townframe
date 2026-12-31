//! The drawers this node follows: the roles and inventories their descriptors name, kept so that a
//! question about a drawer needs no descriptor read, and how a realm stands in one.
//!
//! What a drawer lists is not here: that is what its rosters state
//! ([`DatumSetStore::listed`](crate::index::datum_set::DatumSetStore::listed)).

use std::collections::BTreeMap;
use std::sync::Arc;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Permitted;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::KnownInviteGrantRole;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::SqlError;

use super::found::drawer_node;
use super::found::founded_under;
use super::found::owners_of;
use super::members::OpenDrawer;
use super::realm::drawer_of;
use crate::hive::Hive;

/// The storage of the whole drawer service. The directory keeps the name of the listing it was
/// first made for, because a migration is known by its path.
pub mod sqlite {
    include!("listing/sqlite/gen.rs");
}

const DRAWER: &str = "drawer";
const CURATORS: &str = "curators";
const OWNERS: &str = "owners";

pub(super) struct Followed {
    hive: Arc<Hive>,
    db: Database,
}

fn bytes(id: Identifier) -> Vec<u8> {
    id.to_bytes().to_vec()
}

fn identifier(bytes: &[u8]) -> Identifier {
    Identifier::from_bytes(bytes.try_into().expect("a stored key is 32 bytes"))
        .expect("a stored key was a valid key")
}

fn node(key: GroupKey) -> Identifier {
    Identifier::from_bytes(key.0).expect("a descriptor names keys of nodes it found")
}

impl Followed {
    /// Over `db`, the node's one database (the hive's own), applying its migrations.
    pub(super) async fn open(hive: &Arc<Hive>, db: Database) -> Result<Self, SqlError> {
        db.apply_migrations(sqlite::MIGRATION_TABLE, sqlite::MIGRATIONS)
            .await?;
        Ok(Self {
            hive: Arc::clone(hive),
            db,
        })
    }

    /// Follow the drawer `open` names. Calling it again after a descriptor rewrite replaces the
    /// nodes and inventories kept.
    pub(super) async fn track(&self, open: &OpenDrawer) -> Result<(), SqlError> {
        let drawer = open.drawer().to_bytes().to_vec();
        let descriptor = open.descriptor();
        // A descriptor can name anybody's document, and an inventory belongs to one drawer: a false
        // claim would take it from the drawer that really keeps it.
        let mut inventories = Vec::new();
        if let Some(owners) = descriptor.role(&RoleKind::Owners).map(node) {
            let ids: Vec<_> = descriptor
                .inventories
                .iter()
                .filter_map(|inventory| crate::hive::document_id(&inventory.doc).ok())
                .map(Identifier::from)
                .collect();
            let about = self.hive.delegations_about(&ids).await;
            inventories.extend(
                ids.into_iter()
                    .filter(|inventory| founded_under(&about[inventory], owners)),
            );
        }
        let tx = self.db.begin_write().await?;
        sqlite::clear_nodes(&tx, drawer.clone()).await?;
        sqlite::clear_inventories(&tx, drawer.clone()).await?;
        for inventory in inventories {
            sqlite::put_inventory(&tx, bytes(inventory), drawer.clone()).await?;
        }
        for (role, key) in [
            (DRAWER, Some(descriptor.drawer)),
            (CURATORS, descriptor.role(&RoleKind::Curators)),
            (OWNERS, descriptor.role(&RoleKind::Owners)),
        ] {
            if let Some(key) = key {
                sqlite::put_node(&tx, drawer.clone(), role.to_owned(), bytes(node(key))).await?;
            }
        }
        tx.commit().await
    }

    /// Whether `open` was read from a descriptor of another generation than the one followed: a
    /// peer may have learned of a rotation since it first tracked this drawer.
    pub(super) async fn is_stale(&self, open: &OpenDrawer) -> Result<bool, SqlError> {
        let nodes = self.nodes(open.drawer()).await?;
        Ok(nodes.get(CURATORS).copied() != open.descriptor().role(&RoleKind::Curators).map(node))
    }

    /// The drawer whose descriptor names `doc` as one of its blob inventories (one indexed lookup).
    pub(super) async fn inventory_drawer(&self, doc: &DocId) -> Result<Option<DrawerId>, SqlError> {
        Ok(sqlite::inventory_drawer(&self.db, doc.as_bytes().to_vec())
            .await?
            .map(|drawer| drawer_of(&drawer)))
    }

    /// How `who` stands in a followed drawer now: an owner if they hold Admin over its Owners
    /// role, else a member at the level they hold over the Drawer node, else `None`.
    pub(super) async fn standing(
        &self,
        who: Identifier,
        drawer: DrawerId,
    ) -> Result<Option<Standing>, SqlError> {
        Ok(self
            .standing_and_generation(who, drawer)
            .await?
            .map(|(standing, _)| standing))
    }

    /// Also report if the tracked Curators have lost their fixed supply to the
    /// drawer. A remote rotation retires that generation without rewriting its seats.
    pub(super) async fn standing_and_generation(
        &self,
        who: Identifier,
        drawer: DrawerId,
    ) -> Result<Option<(Standing, bool)>, SqlError> {
        let nodes = self.nodes(drawer).await?;
        let (Some(&drawer_node), Some(&curators)) = (nodes.get(DRAWER), nodes.get(CURATORS)) else {
            return Ok(None);
        };
        let powers = self.hive.standing(drawer_node, &[who, curators]).await;
        let standing = if let Some(owners) = nodes.get(OWNERS)
            && self.hive.standing(*owners, &[who]).await[0] == Some(Power::Admin)
        {
            Standing::Owner
        } else {
            match powers[0] {
                Some(Power::Read) => Standing::Member {
                    level: MemberLevel::Read,
                },
                Some(Power::Edit | Power::Admin) => Standing::Member {
                    level: MemberLevel::Edit,
                },
                Some(Power::Relay) => Standing::Relay,
                None => return Ok(None),
            }
        };
        Ok(Some((standing, powers[1] < Some(Power::Edit))))
    }

    /// What `who` may do in a followed drawer. The Curators node answers for the managers too: they
    /// and the owners above them are the only ones who hold Admin over it.
    pub(super) async fn permitted(
        &self,
        who: Identifier,
        drawer: DrawerId,
        standing: Standing,
    ) -> Result<Permitted, SqlError> {
        use KnownInviteGrantRole as Role;
        const CONTENT: [Role; 3] = [Role::MemberRead, Role::MemberEdit, Role::Curator];
        let nodes = self.nodes(drawer).await?;
        let seat = match nodes.get(CURATORS) {
            Some(curators) => self.hive.standing(*curators, &[who]).await[0],
            None => None,
        };
        let (grant, remove) = match (standing, seat) {
            (Standing::Owner, _) => (Role::ALL.to_vec(), Role::ALL.to_vec()),
            // A manager can add another, but removing one replaces the drawer's roles, which only
            // an owner can do.
            (_, Some(Power::Admin)) => (
                CONTENT.into_iter().chain([Role::MemberManager]).collect(),
                CONTENT.to_vec(),
            ),
            _ => Default::default(),
        };
        Ok(Permitted {
            edit: matches!(
                standing,
                Standing::Owner
                    | Standing::Member {
                        level: MemberLevel::Edit
                    }
            ),
            publish: seat.is_some_and(Power::is_editor),
            grant,
            remove,
        })
    }

    /// Whether the drawer is followed ([`Self::track`]): a followed drawer has nodes.
    pub(super) async fn is_tracked(&self, drawer: DrawerId) -> Result<bool, SqlError> {
        Ok(!self.nodes(drawer).await?.is_empty())
    }

    /// The Drawer node of a drawer this node may never have opened: the one its descriptor states if it
    /// is followed, else what the certificates say ([`drawer_node`]).
    pub(super) async fn node_of(&self, drawer: DrawerId) -> Result<Option<Identifier>, SqlError> {
        match self.nodes(drawer).await?.get(DRAWER) {
            Some(node) => Ok(Some(*node)),
            None => Ok(drawer_node(&self.hive, drawer).await),
        }
    }

    /// The Owners role of a drawer, found the way [`Self::node_of`] finds its node.
    pub(super) async fn owners_of(&self, drawer: DrawerId) -> Result<Option<Identifier>, SqlError> {
        if let Some(owners) = self.nodes(drawer).await?.get(OWNERS) {
            return Ok(Some(*owners));
        }
        let Some(node) = drawer_node(&self.hive, drawer).await else {
            return Ok(None);
        };
        let about = self.hive.delegations_about(&[node]).await;
        Ok(owners_of(node, &about[&node]))
    }

    /// The followed nodes of a drawer, by role.
    async fn nodes(&self, drawer: DrawerId) -> Result<BTreeMap<String, Identifier>, SqlError> {
        Ok(sqlite::nodes_of(&self.db, drawer.to_bytes().to_vec())
            .await?
            .into_iter()
            .map(|row| (row.role, identifier(&row.node)))
            .collect())
    }
}
