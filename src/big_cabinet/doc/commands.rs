//! The command ledger: idempotency and crash recovery for creates, writes, branches and merges.
//!
//! A command whose whole effect is one hive plan is written by [`record`], in the plan's own
//! transaction: a crash leaves either everything or nothing, and it is never in flight. Creating a
//! document and adding or removing a drawer entry work this way. A branch does too, but its row
//! starts `committed` when its origin still has to be told of it.
//!
//! Any other command inserts a `pending` row **before** its first durable side effect, and `done` is
//! written only once everything the receipt asserts is durable. A completed command replays its
//! stored receipt; one that is not `done` is refused as in flight until the boot pass resolves it.
//! Each row stores a digest of the request it was written for, so a command id reused for a
//! different request is refused rather than answered with an unrelated receipt.
//!
//! The boot pass resolves what a crash left behind using facts that already live elsewhere, never
//! a second copy of them:
//! - a write's Automerge change carries the command id as its commit message, so whether it was
//!   committed is read off the document itself;
//! - a branch's origin backlink is a write that carries the command id;
//! - a merge adds no change of its own, so it happened exactly when the target holds the source
//!   heads the row recorded.

use std::sync::Arc;

use automerge::ChangeHash;
use big_cabinet_core::dmeta::DocId;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::Plan;
use serde::Deserialize;
use serde::Serialize;
use sqlite_rs::Database;
use sqlite_rs::SqlError;

use super::sqlite;

/// How long a completed command keeps answering replays. A retry after this re-executes.
pub(super) const DONE_TTL_MICROS: i64 = 7 * 24 * 60 * 60 * 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    CreateDrawer,
    AddEntry,
    RemoveEntry,
    ShareDoc,
    Unshare,
    SetRole,
    RemoveMember,
    Create,
    Write,
    Branch,
    Merge,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Self::CreateDrawer => "createDrawer",
            Self::AddEntry => "addEntry",
            Self::RemoveEntry => "removeEntry",
            Self::ShareDoc => "shareDoc",
            Self::Unshare => "unshare",
            Self::SetRole => "setRole",
            Self::RemoveMember => "removeMember",
            Self::Create => "create",
            Self::Write => "write",
            Self::Branch => "branch",
            Self::Merge => "merge",
        }
    }
}

/// What a branch or a merge needs to be settled after a crash, beyond the document the row names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub(crate) enum Detail {
    AddEntry {
        share: Option<big_cabinet_core::drawer::ShareId>,
    },
    RemoveEntry {
        drawer_still_has: big_cabinet_core::drawer::Can,
    },
    ShareDoc {
        share: big_cabinet_core::drawer::ShareId,
    },
    Unshare,
    SetRole,
    RemoveMember,
    /// The row's document is the branch.
    Branch {
        origin: DocId,
    },
    /// The row's document is the target; `heads` are the source heads merged into it.
    Merge {
        source: DocId,
        heads: Vec<ChangeHash>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    Pending,
    Committed,
    Done,
}

impl State {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Committed => "committed",
            Self::Done => "done",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Row {
    pub command: CommandId,
    pub kind: Kind,
    pub digest: [u8; 32],
    pub actor: Uuid7,
    pub document: Option<DocId>,
    pub detail: Option<Detail>,
    pub state: State,
    pub heads: Vec<ChangeHash>,
}

impl Row {
    fn drawer(&self) -> DrawerId {
        self.document
            .as_ref()
            .and_then(DrawerId::of)
            .expect("a drawer command reserves its drawer before minting")
    }
}

#[derive(Clone)]
pub(crate) struct Commands {
    sql: Database,
}

fn storage(error: SqlError) -> DocsError {
    tracing::warn!(%error, "command ledger storage error");
    DocsError::Repository("repository error".into())
}

fn now_micros() -> i64 {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .expect("the clock is after the epoch")
        .as_micros() as i64
}

/// A command whose effects and row commit in one transaction ([`record`]).
#[derive(Debug, Clone)]
pub(crate) struct Record {
    pub command: CommandId,
    pub kind: Kind,
    pub digest: [u8; 32],
    pub actor: Uuid7,
    pub document: DocId,
    pub detail: Option<Detail>,
    /// `Done`, or `Committed` when something outside that transaction still has to follow.
    pub state: State,
    pub heads: Vec<ChangeHash>,
}

impl From<Record> for Row {
    fn from(record: Record) -> Self {
        Self {
            command: record.command,
            kind: record.kind,
            digest: record.digest,
            actor: record.actor,
            document: Some(record.document),
            detail: record.detail,
            state: record.state,
            heads: record.heads,
        }
    }
}

/// Insert the row on the transaction that carries its effects. `NoRows` when the id is already
/// taken, which must abort that transaction: the caller then answers from the row that won.
pub(crate) async fn record(db: &impl sqlite_rs::Executor, done: &Record) -> Result<(), SqlError> {
    let inserted = sqlite::record_command(
        db,
        done.command.as_str().to_owned(),
        done.kind.as_str().to_owned(),
        done.digest.to_vec(),
        done.actor.to_string(),
        done.document.to_string(),
        done.detail
            .as_ref()
            .map(|detail| serde_json::to_string(detail).expect("a detail serializes")),
        done.state.as_str().to_owned(),
        serde_json::to_string(&done.heads).expect("heads serialize"),
        now_micros(),
    )
    .await?;
    if inserted.rows_affected == 0 {
        return Err(SqlError::NoRows);
    }
    Ok(())
}

/// Record a command in the transaction of the plan that is its whole effect. A plan runs one such
/// closure.
pub(crate) fn record_in<E>(plan: &mut Plan<Database, E>, done: Record)
where
    E: From<SqlError> + Send + 'static,
{
    let done = Arc::new(done);
    plan.with_rows(move |tx| {
        let done = Arc::clone(&done);
        Box::pin(async move { Ok(record(tx, &done).await?) })
    });
}

impl Commands {
    /// Record a command that turned out to have nothing to write, so its retry is answered the same.
    pub(crate) async fn record(&self, done: &Record) -> Result<(), SqlError> {
        record(&self.sql, done).await
    }

    pub(crate) async fn open(sql: Database) -> Result<Self, DocsError> {
        sql.apply_migrations(sqlite::MIGRATION_TABLE, sqlite::MIGRATIONS)
            .await
            .map_err(storage)?;
        Ok(Self { sql })
    }

    pub(crate) async fn get(&self, command: &CommandId) -> Result<Option<Row>, DocsError> {
        let row = sqlite::get_command(&self.sql, command.as_str().to_owned())
            .await
            .map_err(storage)?;
        Ok(row.map(decode))
    }

    /// Insert a pending row. A row that already exists means a concurrent or earlier command with
    /// the same id, which is in flight from this command's point of view.
    pub(crate) async fn begin(
        &self,
        command: &CommandId,
        kind: Kind,
        digest: [u8; 32],
        actor: Uuid7,
        document: Option<&DocId>,
        detail: Option<&Detail>,
    ) -> Result<(), DocsError> {
        let inserted = sqlite::begin_command(
            &self.sql,
            command.as_str().to_owned(),
            kind.as_str().to_owned(),
            digest.to_vec(),
            actor.to_string(),
            document.map(ToString::to_string),
            detail.map(|detail| serde_json::to_string(detail).expect("a detail serializes")),
            now_micros(),
        )
        .await
        .map_err(storage)?;
        if inserted.rows_affected == 0 {
            // The early replay lookup is not a lock: a different operation (including
            // a drawer allocation) can claim the id before this insert wins a turn.
            if let Some(row) = self.get(command).await?
                && (row.kind != kind || row.actor != actor || row.digest != digest)
            {
                return Err(DocsError::CommandReused {
                    command: command.clone(),
                });
            }
            return Err(DocsError::CommandInFlight {
                command: command.clone(),
            });
        }
        Ok(())
    }

    /// Mark an open command `done` with the heads its receipt names.
    pub(crate) async fn finish(
        &self,
        command: &CommandId,
        heads: &[ChangeHash],
    ) -> Result<(), DocsError> {
        let updated = sqlite::finish_command(
            &self.sql,
            serde_json::to_string(heads).expect("heads serialize"),
            now_micros(),
            command.as_str().to_owned(),
        )
        .await
        .map_err(storage)?;
        assert_eq!(updated.rows_affected, 1, "command {command} is open");
        Ok(())
    }

    pub(crate) async fn discard(&self, command: &CommandId) -> Result<(), DocsError> {
        sqlite::discard_command(&self.sql, command.as_str().to_owned())
            .await
            .map_err(storage)?;
        Ok(())
    }

    pub(super) async fn unresolved(&self) -> Result<Vec<Row>, DocsError> {
        let rows = sqlite::unresolved_commands(&self.sql, 0)
            .await
            .map_err(storage)?;
        Ok(rows.into_iter().map(decode).collect())
    }

    /// Replay before generating the fourteen keys a new founding reserves.
    pub(crate) async fn replay_drawer(
        &self,
        command: &CommandId,
        digest: [u8; 32],
        actor: Uuid7,
    ) -> Result<Option<DrawerId>, DocsError> {
        let Some(row) = self.get(command).await? else {
            return Ok(None);
        };
        if row.kind != Kind::CreateDrawer || row.actor != actor || row.digest != digest {
            return Err(DocsError::CommandReused {
                command: command.clone(),
            });
        }
        if row.state != State::Done {
            return Err(DocsError::CommandInFlight {
                command: command.clone(),
            });
        }
        Ok(Some(row.drawer()))
    }

    pub(crate) async fn claim_drawer(
        &self,
        command: &CommandId,
        digest: [u8; 32],
        actor: Uuid7,
        reserved: DrawerId,
    ) -> Result<(), DocsError> {
        self.begin(
            command,
            Kind::CreateDrawer,
            digest,
            actor,
            Some(&reserved.doc()),
            None,
        )
        .await
    }

    pub(crate) async fn pending_drawers(&self) -> Result<Vec<(CommandId, DrawerId)>, DocsError> {
        Ok(sqlite::unresolved_commands(&self.sql, 1)
            .await
            .map_err(storage)?
            .into_iter()
            .map(decode)
            .map(|row| {
                let drawer = row.drawer();
                (row.command, drawer)
            })
            .collect())
    }

    pub(crate) async fn finish_drawer(&self, command: &CommandId) -> Result<(), DocsError> {
        self.finish(command, &[]).await
    }

    pub(super) async fn purge_done(&self) -> Result<(), DocsError> {
        sqlite::purge_done_commands(&self.sql, now_micros() - DONE_TTL_MICROS)
            .await
            .map_err(storage)?;
        Ok(())
    }
}

fn decode(row: sqlite::GetCommandRow) -> Row {
    Row {
        command: CommandId::try_from(row.command_id).expect("stored command ids are valid"),
        kind: match row.kind.as_str() {
            "createDrawer" => Kind::CreateDrawer,
            "addEntry" => Kind::AddEntry,
            "removeEntry" => Kind::RemoveEntry,
            "shareDoc" => Kind::ShareDoc,
            "unshare" => Kind::Unshare,
            "setRole" => Kind::SetRole,
            "removeMember" => Kind::RemoveMember,
            "create" => Kind::Create,
            "write" => Kind::Write,
            "branch" => Kind::Branch,
            "merge" => Kind::Merge,
            other => unreachable!("kind is checked by the table: {other}"),
        },
        digest: row
            .request_digest
            .try_into()
            .expect("a request digest is 32 bytes"),
        actor: row
            .actor_uuid
            .parse::<uuid::Uuid>()
            .expect("stored actor UUIDs parse")
            .try_into()
            .expect("stored actor UUIDs are v7"),
        document: row
            .doc_id
            .map(|document| document.parse().expect("stored document ids parse")),
        detail: row
            .detail_json
            .map(|detail| serde_json::from_str(&detail).expect("stored details parse")),
        state: match row.state.as_str() {
            "pending" => State::Pending,
            "committed" => State::Committed,
            "done" => State::Done,
            other => unreachable!("state is checked by the table: {other}"),
        },
        heads: serde_json::from_str(&row.heads_json).expect("stored heads parse"),
    }
}

#[cfg(test)]
#[path = "commands_tests.rs"]
mod tests;
