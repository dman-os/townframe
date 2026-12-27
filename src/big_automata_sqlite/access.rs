//! [`SqliteAccessRows`], the stock access policy of one namespace: its grants as rows of
//! `big_automata_access`.
//!
//! The rows are written in the part store's own write transaction, so a grant commits with the
//! memberships it goes with or not at all, and they are read in the serving read's snapshot, so
//! a verdict and the page it guards are one snapshot. They are no log rows: a grant stamps no
//! rev. A write that moves a verdict tells the transaction, which wakes the store's parked polls
//! once it commits.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_automata::part_store::AccessLevel;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::PolicyChange;
use big_automata::part_store::Verdict;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;
use sqlite_rs::SqliteDb;
use utils_rs::prelude::Res;

use crate::keys::BlobKey;
use crate::sql;
use crate::sqlite::queries;
use crate::store::SqlitePartTx;
use crate::write;

/// The stock access policy over SQLite, of one namespace: its grants are the rows of
/// `big_automata_access` that carry the namespace's id. A part is `UnknownPart` while the store
/// does not know it; a known part is `Granted` at the level the principal holds or `Denied`.
#[derive(Debug, Clone)]
pub struct SqliteAccessRows {
    namespace: Namespace,
}

impl SqliteAccessRows {
    /// The policy of `namespace`: hand it to the store that opens that namespace.
    pub fn new(namespace: Namespace) -> Self {
        Self { namespace }
    }

    /// Grant principals access to parts, `(part, principal, level)`, in `tx`. The parts become
    /// known to the store, as a membership would make them. Granting the level a principal holds
    /// changes nothing.
    pub async fn grant<D: SqliteDb>(
        &self,
        tx: &mut SqlitePartTx<D>,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> Res<()> {
        let pairs = grants
            .iter()
            .map(|(part, principal, _)| (part.clone(), principal.clone()))
            .collect::<BTreeSet<_>>();
        let ns = tx.space(&self.namespace).id;
        let held = load(tx.executor(), ns, &pairs).await?;
        let mut writes = BTreeMap::new();
        for (part, principal, level) in grants {
            let key = (part.clone(), principal.clone());
            if held.get(&key) != Some(level) {
                writes.insert(key, *level);
            }
        }
        // every granted part exists, whether or not the grant changes a row: a grant outlives its
        // part, so one written again after a drop must make the part again
        let parts = pairs
            .iter()
            .map(|(part, _)| part.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        write::ensure_parts(tx.executor(), ns, tx.rng(), &parts).await?;
        if writes.is_empty() {
            return Ok(());
        }
        let principals = writes
            .keys()
            .map(|(_, principal)| principal.clone())
            .collect::<BTreeSet<_>>();
        let rows = writes
            .into_iter()
            .map(|((part, principal), level)| {
                (ns, part.blob(), principal.blob(), sql::level_to_sql(level))
            })
            .collect();
        sql::execute_values(
            tx.executor(),
            Sql::new("INSERT INTO big_automata_access (namespace_id, part_key, principal, level) "),
            rows,
            4,
            " ON CONFLICT (namespace_id, part_key, principal) DO UPDATE SET level = excluded.level",
        )
        .await?;
        tx.policy_changed(
            &self.namespace,
            PolicyChange::Principals(principals.into_iter().collect()),
        );
        Ok(())
    }

    /// Revoke principals' access to parts, `(part, principal)`, in `tx`. Revoking nothing changes
    /// nothing.
    pub async fn revoke<D: SqliteDb>(
        &self,
        tx: &mut SqlitePartTx<D>,
        revokes: &[(PartKey, PeerKey)],
    ) -> Res<()> {
        let pairs = revokes.iter().cloned().collect::<BTreeSet<_>>();
        let ns = tx.space(&self.namespace).id;
        let held = load(tx.executor(), ns, &pairs).await?;
        let gone = pairs
            .into_iter()
            .filter(|pair| held.contains_key(pair))
            .collect::<Vec<_>>();
        if gone.is_empty() {
            return Ok(());
        }
        let principals = gone
            .iter()
            .map(|(_, principal)| principal.clone())
            .collect::<BTreeSet<_>>();
        for chunk in sql::chunk_rows(gone, 3, 0) {
            let mut delete = Sql::new(
                "DELETE FROM big_automata_access WHERE (namespace_id, part_key, principal) IN (",
            );
            sql::push_values(
                &mut delete,
                chunk
                    .iter()
                    .map(|(part, principal)| (ns, part.blob(), principal.blob())),
            );
            delete.push(")");
            delete.execute(tx.executor()).await?;
        }
        tx.policy_changed(
            &self.namespace,
            PolicyChange::Principals(principals.into_iter().collect()),
        );
        Ok(())
    }
}

/// The stored grant of each `(part, principal)` that has one.
async fn load(
    x: &impl QueryExecutor,
    ns: i64,
    pairs: &BTreeSet<(PartKey, PeerKey)>,
) -> Res<BTreeMap<(PartKey, PeerKey), AccessLevel>> {
    let mut rows = BTreeMap::new();
    for chunk in sql::chunk_rows(pairs.iter().collect(), 3, 0) {
        let mut query = Sql::new(
            "SELECT part_key
                  , principal
                  , level
               FROM big_automata_access
              WHERE (namespace_id, part_key, principal) IN (",
        );
        sql::push_values(
            &mut query,
            chunk
                .iter()
                .map(|(part, principal)| (ns, part.blob(), principal.blob())),
        );
        query.push(")");
        for (part, principal, level) in query.query(x).await?.all::<(Vec<u8>, Vec<u8>, i64)>()? {
            rows.insert(
                (PartKey::from_blob(&part), PeerKey::from_blob(&principal)),
                sql::level_from_sql(level),
            );
        }
    }
    Ok(rows)
}

impl<X: QueryExecutor> AccessPolicy<X> for SqliteAccessRows {
    async fn verdict(&self, tx: &X, part: &PartKey, principal: &PeerKey) -> Res<Verdict> {
        Ok(
            match queries::access_level(
                tx,
                principal.blob(),
                self.namespace.to_string(),
                part.blob(),
            )
            .await?
            {
                None => Verdict::UnknownPart,
                Some(None) => Verdict::Denied,
                Some(Some(level)) => Verdict::Granted(sql::level_from_sql(level)),
            },
        )
    }

    /// The stock rows grant parts, never an object on its own.
    async fn object_verdict(&self, _: &X, _: &ObjKey, _: &PeerKey) -> Res<Verdict> {
        Ok(Verdict::Denied)
    }
}
