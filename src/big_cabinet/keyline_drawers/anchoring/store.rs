//! Host admission and transitions over the same private datums the requester uses.
//! Only the drawer's local key slot lives in SQL; it never implies an agreement.
use std::sync::Arc;

use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::anchoring::Status;
use big_cabinet_core::drawer::GroupKey;
use jiff::Timestamp;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::Database;

use super::Enrollment;
use super::Error;
use super::Phase;
use crate::keyline_drawers::followed::sqlite;
use crate::keyline_drawers::host::KeylineDrawers;

mod configuration;
mod document;

#[derive(Clone)]
pub struct Store {
    pub(super) db: Database,
    pub(super) drawers: Arc<KeylineDrawers>,
}

// Experimental open-host defaults for a beta mother node. `admit` only checks
// reservation accounting (it does not meter disk or memory at runtime), so keep
// structural guards (positive limits, finite term, short reservation TTL) and
// generous capacity bounds rather than tiny demo ceilings.
#[derive(Clone, Copy)]
pub(super) struct HostLimits {
    pub(super) max_term_ms: i64,
    pub(super) reservation_ms: i64,
    pub(super) max_reservations: usize,
    pub(super) requests_per_minute: usize,
    pub(super) per_agreement: Limits,
    pub(super) total: Limits,
}

pub(super) const DEFAULT_LIMITS: HostLimits = HostLimits {
    max_term_ms: 365 * 86_400_000,
    reservation_ms: 300_000,
    max_reservations: 256,
    requests_per_minute: 600,
    per_agreement: Limits {
        bytes: 256 * 1024 * 1024,
        objects: 100_000,
        concurrent: 16,
    },
    total: Limits {
        bytes: 4 * 1024 * 1024 * 1024,
        objects: 10_000_000,
        concurrent: 1024,
    },
};

fn terms(
    caller: [u8; 32],
    req: &RequestAnchoring,
    now: i64,
    policy: HostLimits,
) -> Result<Anchorship, Error> {
    let limits = req.limits;
    if req.expires_at_ms <= now
        || req.expires_at_ms > now.saturating_add(policy.max_term_ms)
        || !(1..=policy.per_agreement.bytes).contains(&limits.bytes)
        || !(1..=policy.per_agreement.objects).contains(&limits.objects)
        || !(1..=policy.per_agreement.concurrent).contains(&limits.concurrent)
        || crate::hive::document_id(&req.reference.descriptor).is_err()
        || Identifier::from_bytes(req.reference.drawer.node().0).is_err()
        || Identifier::from_bytes(req.introducer).is_err()
    {
        return Err(Error::Terms);
    }
    Ok(Anchorship {
        side: Side::Host,
        contact: None,
        nodes: Vec::new(),
        counterparty: GroupKey(caller),
        drawer: req.reference.clone(),
        member: None,
        status: Status::Requested,
        limits,
        requested_at: Timestamp::from_millisecond(now).map_err(|_| Error::Terms)?,
        expires_at: Timestamp::from_millisecond(req.expires_at_ms).map_err(|_| Error::Terms)?,
        introducer: GroupKey(req.introducer),
        device_card: None,
        extra: Default::default(),
    })
}

// Expiry is a projection, not a background write that admission must race.
// Binding and activation are each monotone, so the version follows from the
// signed value and requires neither another datum nor a SQL compare-and-swap.
fn state(record: &Anchorship, now: i64) -> Result<(Phase, i64, i64), Error> {
    let expires = record.expires_at.as_millisecond();
    let (phase, deadline, version) = match record.status {
        Status::Requested => (
            Phase::Reserved,
            expires.min(record.requested_at.as_millisecond() + DEFAULT_LIMITS.reservation_ms),
            if record.member.is_some() { 2 } else { 1 },
        ),
        Status::Active if record.member.is_some() => (Phase::Active, expires, 3),
        Status::Ended => {
            let ended = record
                .extra
                .get("withdrawnAtMs")
                .and_then(serde_json::Value::as_i64);
            return Ok((Phase::Withdrawn, ended.unwrap_or(expires), 4));
        }
        _ => return Err(Error::Terms),
    };
    if deadline <= now {
        Ok((Phase::Expired, deadline, version + 1))
    } else {
        Ok((phase, deadline, version))
    }
}

fn admit(
    records: &[([u8; 16], Anchorship)],
    limits: Limits,
    now: i64,
    policy: HostLimits,
) -> Result<(), Error> {
    let mut remaining = policy.total;
    let mut reservations = 0;
    let mut recent = 0;
    for (_, record) in records {
        if record.side != Side::Host {
            continue;
        }
        // Withdrawals and short terms must not bypass the rate limit. Count
        // durable admissions, not replayed calls or refused requests.
        if record.requested_at.as_millisecond() > now.saturating_sub(60_000) {
            recent += 1;
        }
        match state(record, now)?.0 {
            Phase::Expired | Phase::Withdrawn => continue,
            Phase::Reserved => reservations += 1,
            Phase::Active => (),
        }
        remaining.bytes = remaining.bytes.saturating_sub(record.limits.bytes);
        remaining.objects = remaining.objects.saturating_sub(record.limits.objects);
        remaining.concurrent = remaining
            .concurrent
            .saturating_sub(record.limits.concurrent);
    }
    if recent >= policy.requests_per_minute
        || reservations >= policy.max_reservations
        || limits.bytes > remaining.bytes
        || limits.objects > remaining.objects
        || limits.concurrent > remaining.concurrent
    {
        return Err(Error::Capacity);
    }
    Ok(())
}

impl Store {
    pub fn for_drawers(drawers: &Arc<KeylineDrawers>) -> Self {
        Self {
            db: drawers.realms().db.clone(),
            drawers: Arc::clone(drawers),
        }
    }

    async fn project(
        &self,
        id: [u8; 16],
        record: &Anchorship,
        now: i64,
    ) -> Result<Enrollment, Error> {
        let (phase, deadline, version) = state(record, now)?;
        let slot = sqlite::anchor_realm(&self.db, record.drawer.drawer.node().0.to_vec())
            .await?
            .ok_or(Error::Conflict)?;
        if slot.descriptor != record.drawer.descriptor.as_bytes()
            || record
                .member
                .is_some_and(|member| slot.proxy.as_deref() != Some(member.0.as_slice()))
        {
            return Err(Error::Conflict);
        }
        Ok(Enrollment {
            id,
            caller: record.counterparty.0,
            realm: slot
                .realm
                .try_into()
                .expect("a local realm slot is 16 bytes"),
            phase,
            deadline,
            version,
            request: RequestAnchoring {
                request: id,
                reference: record.drawer.clone(),
                introducer: record.introducer.0,
                expires_at_ms: record.expires_at.as_millisecond(),
                limits: record.limits,
            },
        })
    }

    /// `caller` is the authenticated administrative principal, never the drawer
    /// introducer. Hold the node's writer from the first read through the signed
    /// charge. Do not hold a SQLite transaction across a Hive commit.
    pub async fn reserve(
        &self,
        caller: [u8; 32],
        req: &RequestAnchoring,
        now: i64,
    ) -> Result<Enrollment, Error> {
        self.reserve_with(caller, req, now, DEFAULT_LIMITS).await
    }

    pub(super) async fn reserve_with(
        &self,
        caller: [u8; 32],
        req: &RequestAnchoring,
        now: i64,
        policy: HostLimits,
    ) -> Result<Enrollment, Error> {
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        let id = req.request;
        if let Some(record) = self.get(id, caller, Side::Host).await? {
            let previous = self.project(id, &record, now).await?;
            return if &previous.request == req {
                Ok(previous)
            } else {
                Err(Error::Conflict)
            };
        }
        let record = terms(caller, req, now, policy)?;
        admit(&self.records().await?, req.limits, now, policy)?;
        // The slot is idempotent across sponsors and a crash before the datum
        // commit. Creating it neither mints keys nor starts serving a device.
        sqlite::reserve_anchor_realm(
            &self.db,
            req.reference.drawer.node().0.to_vec(),
            req.reference.descriptor.as_bytes().to_vec(),
            rand08::random::<[u8; 16]>().to_vec(),
        )
        .await?;
        let row = self.project(id, &record, now).await?;
        self.put_locked(id, &record).await?;
        Ok(row)
    }

    pub async fn status(
        &self,
        caller: [u8; 32],
        id: [u8; 16],
        now: i64,
    ) -> Result<Enrollment, Error> {
        let record = self
            .get(id, caller, Side::Host)
            .await?
            .ok_or(Error::Denied)?;
        self.project(id, &record, now).await
    }

    /// Includes interrupted reservations, ordered by the next change.
    pub async fn live(&self, now: i64) -> Result<Vec<Enrollment>, Error> {
        let mut rows = Vec::new();
        for (id, record) in self.records().await? {
            if record.side == Side::Host
                && matches!(state(&record, now)?.0, Phase::Reserved | Phase::Active)
            {
                rows.push(self.project(id, &record, now).await?);
            }
        }
        rows.sort_unstable_by_key(|row| (row.deadline, row.caller, row.id));
        Ok(rows)
    }

    pub async fn bind(
        &self,
        row: &Enrollment,
        member: GroupKey,
        now: i64,
    ) -> Result<Enrollment, Error> {
        self.transition(row, Transition::Bind(member), || now).await
    }

    pub(super) async fn activate(
        &self,
        row: &Enrollment,
        clock: impl FnOnce() -> i64,
    ) -> Result<Enrollment, Error> {
        self.transition(row, Transition::Activate, clock).await
    }

    pub async fn withdraw(&self, row: &Enrollment, now: i64) -> Result<Enrollment, Error> {
        self.transition(row, Transition::Withdraw, || now).await
    }

    async fn transition(
        &self,
        expected: &Enrollment,
        change: Transition,
        clock: impl FnOnce() -> i64,
    ) -> Result<Enrollment, Error> {
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        let mut record = self
            .get(expected.id, expected.caller, Side::Host)
            .await?
            .ok_or(Error::Denied)?;
        // Activation may have waited behind publication and the writer. The
        // reservation must still be live now, not just when verification began.
        let now = clock();
        let current = self.project(expected.id, &record, now).await?;
        if current.realm != expected.realm || current.request != expected.request {
            return Err(Error::Conflict);
        }
        match change {
            Transition::Bind(member)
                if matches!(current.phase, Phase::Reserved | Phase::Active) =>
            {
                if record.member == Some(member) {
                    return Ok(current);
                }
                if record.member.is_some() || current != *expected {
                    return Err(Error::Conflict);
                }
                record.member = Some(member);
            }
            Transition::Activate if record.member.is_some() => {
                if current.phase == Phase::Active
                    && (current == *expected
                        || (expected.phase == Phase::Reserved && expected.version == 2))
                {
                    return Ok(current);
                }
                if current.phase != Phase::Reserved || current != *expected {
                    return Err(Error::Conflict);
                }
                record.status = Status::Active;
            }
            Transition::Withdraw => {
                if current.phase == Phase::Withdrawn {
                    return Ok(current);
                }
                if current.phase == Phase::Expired || current != *expected {
                    return Err(Error::Conflict);
                }
                record.status = Status::Ended;
                record.extra.insert("withdrawnAtMs".into(), now.into());
            }
            _ => return Err(Error::Conflict),
        }
        let next = self.project(expected.id, &record, now).await?;
        self.put_locked(expected.id, &record).await?;
        Ok(next)
    }
}

enum Transition {
    Bind(GroupKey),
    Activate,
    Withdraw,
}
