//! [`SqliteAccessRows`], the stock access policy: grants as rows of `big_automata_access`.
//!
//! The rows are written in the part store's own write transaction, so a grant commits with the
//! memberships it goes with or not at all, and they are read in the serving read's snapshot, so
//! a verdict and the page it guards are one snapshot. They are no log rows: a grant stamps no
//! rev. A write that moves a verdict tells the transaction, which wakes the store's parked polls
//! once it commits.

use big_automata::part_store::AccessLevel;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::PolicyChange;
use big_automata::part_store::Verdict;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;
use sqlite_rs::SqliteDb;

use crate::interlude::*;
use crate::keys::BlobKey;
use crate::sql;
use crate::sqlite::queries;
use crate::store::SqlitePartTx;
use crate::write;

/// The stock access policy over SQLite. A part is `UnknownPart` while the store does not know
/// it; a known part is `Granted` at the level the principal holds or `Denied`.
#[derive(Debug, Clone, Copy, Default)]
pub struct SqliteAccessRows;

impl SqliteAccessRows {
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
        let held = load(tx.executor(), &pairs).await?;
        let mut writes = BTreeMap::new();
        for (part, principal, level) in grants {
            let key = (part.clone(), principal.clone());
            if held.get(&key) != Some(level) {
                writes.insert(key, *level);
            }
        }
        if writes.is_empty() {
            return Ok(());
        }
        let parts = writes
            .keys()
            .map(|(part, _)| part.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        write::ensure_parts(tx.executor(), tx.rng(), &parts).await?;
        let principals = writes
            .keys()
            .map(|(_, principal)| principal.clone())
            .collect::<BTreeSet<_>>();
        let rows = writes
            .into_iter()
            .map(|((part, principal), level)| {
                (part.blob(), principal.blob(), sql::level_to_sql(level))
            })
            .collect();
        sql::execute_values(
            tx.executor(),
            "INSERT INTO big_automata_access (part_key, principal, level) ",
            rows,
            3,
            " ON CONFLICT (part_key, principal) DO UPDATE SET level = excluded.level",
        )
        .await?;
        tx.policy_changed(PolicyChange::Principals(principals.into_iter().collect()));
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
        let held = load(tx.executor(), &pairs).await?;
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
        for chunk in sql::chunk_rows(gone, 2, 0) {
            let mut delete =
                Sql::new("DELETE FROM big_automata_access WHERE (part_key, principal) IN (");
            sql::push_values(
                &mut delete,
                chunk
                    .iter()
                    .map(|(part, principal)| (part.blob(), principal.blob())),
            );
            delete.push(")");
            delete.execute(tx.executor()).await?;
        }
        tx.policy_changed(PolicyChange::Principals(principals.into_iter().collect()));
        Ok(())
    }
}

/// The stored grant of each `(part, principal)` that has one.
async fn load(
    x: &impl QueryExecutor,
    pairs: &BTreeSet<(PartKey, PeerKey)>,
) -> Res<BTreeMap<(PartKey, PeerKey), AccessLevel>> {
    let mut rows = BTreeMap::new();
    for chunk in sql::chunk_rows(pairs.iter().collect(), 2, 0) {
        let mut query = Sql::new(
            "SELECT part_key
                  , principal
                  , level
               FROM big_automata_access
              WHERE (part_key, principal) IN (",
        );
        sql::push_values(
            &mut query,
            chunk
                .iter()
                .map(|(part, principal)| (part.blob(), principal.blob())),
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
            match queries::access_level(tx, principal.blob(), part.blob()).await? {
                None => Verdict::UnknownPart,
                Some(None) => Verdict::Denied,
                Some(Some(level)) => Verdict::Granted(sql::level_from_sql(level)),
            },
        )
    }

    /// One statement for the round's parts (a batch past SQLite's variable limit is one per
    /// batch): a part the store holds no row for is unknown, one without a grant of the
    /// principal's is denied.
    async fn verdicts(&self, tx: &X, parts: &[&PartKey], principal: &PeerKey) -> Res<Vec<Verdict>> {
        let mut found = BTreeMap::<Vec<u8>, Verdict>::new();
        for chunk in sql::chunk_rows(parts.to_vec(), 1, 1) {
            let mut query = Sql::new(
                "SELECT p.part_key
                      , a.level
                   FROM big_automata_parts AS p
                   LEFT JOIN big_automata_access AS a
                     ON a.part_key = p.part_key
                    AND a.principal = ",
            );
            query.bind(principal.blob());
            query.push(" WHERE p.part_key IN ");
            query.bind_list(chunk.iter().map(|part| part.blob()));
            for (part, level) in query.query(tx).await?.all::<(Vec<u8>, Option<i64>)>()? {
                found.insert(
                    part,
                    level.map_or(Verdict::Denied, |level| {
                        Verdict::Granted(sql::level_from_sql(level))
                    }),
                );
            }
        }
        Ok(parts
            .iter()
            .map(|part| {
                found
                    .get(&part.blob())
                    .copied()
                    .unwrap_or(Verdict::UnknownPart)
            })
            .collect())
    }

    /// The stock rows grant parts, never an object on its own.
    async fn object_verdict(&self, _: &X, _: &ObjKey, _: &PeerKey) -> Res<Verdict> {
        Ok(Verdict::Denied)
    }
}
