use super::Allowance;
use super::Enrollment;
use super::Error;
use super::Intent;
use super::Phase;
use crate::keyline_drawers::listing::sqlite;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::RequestAnchoring;
use sqlite_rs::Database;
use sqlite_rs::QueryExecutor;

#[derive(Clone)]
pub struct Store {
    pub(super) db: Database,
    changes: tokio::sync::watch::Sender<()>,
}

impl From<sqlite::AnchorEnrollmentRow> for Enrollment {
    fn from(row: sqlite::AnchorEnrollmentRow) -> Self {
        Self {
            id: row.id.try_into().unwrap(),
            realm: row.realm.try_into().unwrap(),
            request: serde_json::from_str(&row.request).unwrap(),
            version: row.version,
            deadline: row.deadline,
            phase: match row.phase.as_str() {
                "reserved" => Phase::Reserved,
                "preparing" => Phase::Preparing,
                "active" => Phase::Active,
                "expired" => Phase::Expired,
                "withdrawn" => Phase::Withdrawn,
                _ => unreachable!("phase constrained in SQLite"),
            },
        }
    }
}

fn valid(limits: Limits) -> bool {
    limits.objects > 0
        && limits.concurrent > 0
        && limits.bytes > 0
        && i64::try_from(limits.bytes).is_ok()
}

async fn policy(db: &impl QueryExecutor, id: [u8; 16], now: i64) -> Result<Allowance, Error> {
    let policy = sqlite::anchor_allowance(db, id.to_vec())
        .await?
        .ok_or(Error::Denied)?;
    let policy: Allowance = serde_json::from_str(&policy).unwrap();
    if policy.enabled && policy.expires_at_ms > now {
        Ok(policy)
    } else {
        Err(Error::Denied)
    }
}

async fn authorized(
    db: &impl QueryExecutor,
    caller: [u8; 32],
    id: [u8; 16],
    now: i64,
) -> Result<Allowance, Error> {
    let policy = policy(db, id, now).await?;
    if policy.principal == caller {
        Ok(policy)
    } else {
        Err(Error::Denied)
    }
}

async fn get(db: &impl QueryExecutor, id: Vec<u8>) -> Result<Enrollment, Error> {
    sqlite::anchor_enrollment(db, id)
        .await?
        .map(Into::into)
        .ok_or(Error::Denied)
}

impl Store {
    pub fn for_drawers(drawers: &crate::keyline_drawers::host::KeylineDrawers) -> Self {
        Self {
            db: drawers.realms().db.clone(),
            changes: drawers.hosting_changes.clone(),
        }
    }

    /// Subscribe before reading the durable snapshot. The changes include local
    /// withdrawal and activation, neither of which needs to move a Hive document.
    pub fn changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.changes.subscribe()
    }

    /// The listing migrations must already be installed on the node database.
    pub fn new(db: Database) -> Self {
        Self {
            db,
            changes: tokio::sync::watch::channel(()).0,
        }
    }

    pub async fn remember(&self, intent: &Intent) -> Result<(), Error> {
        let req = &intent.request;
        let host = intent.host.to_vec();
        let allowance = req.allowance.to_vec();
        let key = req.request.to_vec();
        let encoded = serde_json::to_string(intent).unwrap();
        let tx = self.db.begin_write().await?;
        sqlite::put_anchor_intent(
            &tx,
            host.clone(),
            allowance.clone(),
            key.clone(),
            encoded.clone(),
        )
        .await?;
        if sqlite::anchor_intent(&tx, host, allowance, key).await? != Some(encoded) {
            return Err(Error::Conflict);
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn intents(&self) -> Result<Vec<Intent>, Error> {
        Ok(sqlite::anchor_intents(&self.db)
            .await?
            .into_iter()
            .map(|json| serde_json::from_str(&json).unwrap())
            .collect())
    }

    pub async fn configure(&self, policy: Allowance) -> Result<(), Error> {
        if !valid(policy.capacity) || policy.slots == 0 || policy.reservation_ms == 0 {
            return Err(Error::Terms);
        }
        let result = sqlite::put_anchor_allowance(
            &self.db,
            policy.id.to_vec(),
            policy.principal.to_vec(),
            serde_json::to_string(&policy).unwrap(),
        )
        .await?;
        if result.rows_affected == 0 {
            return Err(Error::Conflict);
        }
        self.changes.send_replace(());
        Ok(())
    }

    /// `caller` is the authenticated administrative principal, not the drawer introducer.
    /// Hold the single writer from the policy read through the capacity debit. No key
    /// generation, proof import or network work runs inside this critical section.
    pub async fn reserve(
        &self,
        caller: [u8; 32],
        req: &RequestAnchoring,
        now: i64,
    ) -> Result<Enrollment, Error> {
        let tx = self.db.begin_write().await?;
        let policy = authorized(&tx, caller, req.allowance, now).await?;
        sqlite::expire_anchors(&tx, now).await?;
        if let Some(id) =
            sqlite::anchor_retry(&tx, req.allowance.to_vec(), req.request.to_vec()).await?
        {
            let previous = get(&tx, id).await?;
            tx.commit().await?;
            if &previous.request != req {
                return Err(Error::Conflict);
            }
            return Ok(previous);
        }
        let limits = req.limits;
        if req.expires_at_ms <= now
            || jiff::Timestamp::from_millisecond(req.expires_at_ms).is_err()
            || req.expires_at_ms > policy.expires_at_ms
            || !valid(limits)
            || req.reference.descriptor.as_bytes().len() != 32
        {
            return Err(Error::Terms);
        }
        let used = sqlite::anchor_capacity(&tx, req.allowance.to_vec()).await?;
        if used.slots >= i64::from(policy.slots)
            || used.bytes as u64 + limits.bytes > policy.capacity.bytes
            || used.objects + i64::from(limits.objects) > i64::from(policy.capacity.objects)
            || used.concurrent + i64::from(limits.concurrent)
                > i64::from(policy.capacity.concurrent)
        {
            return Err(Error::Capacity);
        }
        let drawer = req.reference.drawer.node().0.to_vec();
        let descriptor = req.reference.descriptor.as_bytes();
        sqlite::reserve_anchor_realm(
            &tx,
            drawer.clone(),
            descriptor.to_vec(),
            rand08::random::<[u8; 16]>().to_vec(),
        )
        .await?;
        let slot = sqlite::anchor_realm(&tx, drawer).await?.unwrap();
        if slot.descriptor != descriptor {
            return Err(Error::Conflict);
        }
        let deadline = req
            .expires_at_ms
            .min(now.saturating_add(i64::from(policy.reservation_ms)));
        let id = rand08::random::<[u8; 16]>();
        sqlite::reserve_anchor(
            &tx,
            id.to_vec(),
            req.allowance.to_vec(),
            req.request.to_vec(),
            serde_json::to_string(req).unwrap(),
            slot.realm,
            deadline,
            limits.bytes as i64,
            limits.objects.into(),
            limits.concurrent.into(),
        )
        .await?;
        let row = get(&tx, id.to_vec()).await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn status(
        &self,
        caller: [u8; 32],
        id: [u8; 16],
        now: i64,
    ) -> Result<Enrollment, Error> {
        let tx = self.db.begin_write().await?;
        sqlite::expire_anchors(&tx, now).await?;
        let row = get(&tx, id.to_vec()).await?;
        authorized(&tx, caller, row.request.allowance, now).await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Ordered by the next change; recovery must also resume incomplete reservations.
    pub async fn live(&self, now: i64) -> Result<Vec<Enrollment>, Error> {
        let tx = self.db.begin_write().await?;
        sqlite::expire_anchors(&tx, now).await?;
        let rows = sqlite::live_anchors(&tx).await?;
        tx.commit().await?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    pub(in crate::keyline_drawers) async fn prepare(
        &self,
        row: &Enrollment,
        now: i64,
    ) -> Result<Enrollment, Error> {
        self.transition(row, Phase::Preparing, now).await
    }
    pub(super) async fn activate(&self, row: &Enrollment, now: i64) -> Result<Enrollment, Error> {
        self.transition(row, Phase::Active, now).await
    }
    pub async fn withdraw(&self, row: &Enrollment, now: i64) -> Result<Enrollment, Error> {
        self.transition(row, Phase::Withdrawn, now).await
    }

    async fn transition(
        &self,
        expected: &Enrollment,
        next: Phase,
        now: i64,
    ) -> Result<Enrollment, Error> {
        use Phase::*;
        let tx = self.db.begin_write().await?;
        sqlite::expire_anchors(&tx, now).await?;
        let current = get(&tx, expected.id.to_vec()).await?;
        if current.phase == next
            && (current == *expected || expected.version.checked_add(1) == Some(current.version))
        {
            tx.commit().await?;
            return Ok(current);
        }
        if current != *expected {
            tx.commit().await?;
            return Err(Error::Conflict);
        }
        let (phase, deadline) = match (current.phase, next) {
            (Reserved, Preparing) => ("preparing", current.deadline),
            (Preparing, Active) => ("active", current.request.expires_at_ms),
            (Reserved | Preparing | Active, Withdrawn) => ("withdrawn", now),
            _ => return Err(Error::Conflict),
        };
        // Revoking permission to spend blocks a new charge, not an already accepted
        // obligation. Withdrawal remains possible regardless of the allowance.
        if next != Withdrawn {
            let allowance = current.request.allowance;
            let policy = policy(&tx, allowance, now).await?;
            let used = sqlite::anchor_capacity(&tx, allowance.to_vec()).await?;
            if current.request.expires_at_ms > policy.expires_at_ms
                || used.slots > i64::from(policy.slots)
                || used.bytes as u64 > policy.capacity.bytes
                || used.objects > i64::from(policy.capacity.objects)
                || used.concurrent > i64::from(policy.capacity.concurrent)
            {
                return Err(Error::Capacity);
            }
        }
        let moved = sqlite::transition_anchor(
            &tx,
            phase.to_owned(),
            deadline,
            current.id.to_vec(),
            current.version,
        )
        .await?;
        assert_eq!(
            moved.rows_affected, 1,
            "single writer owns the checked version"
        );
        let row = get(&tx, current.id.to_vec()).await?;
        tx.commit().await?;
        self.changes.send_replace(());
        Ok(row)
    }
}
