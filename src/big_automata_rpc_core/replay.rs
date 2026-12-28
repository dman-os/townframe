//! What the replay session protocol says on the wire. The laws these messages obey are in the
//! module docs of `big_automata::replay`.
//!
//! These types are the protocol's compatibility surface: a field's meaning never changes once
//! shipped, and new behaviour arrives as new optional fields or new messages.

use serde::Deserialize;
use serde::Serialize;
use utils_rs::prelude::Uuid;
use utils_rs::prelude::displaydoc;

use crate::Cursor;
use crate::LogKey;
use crate::Namespace;
use crate::ObjKey;
use crate::PartKey;
use crate::Rev;
use crate::part::Generation;
use crate::part::ObjPayload;

/// A session, named by the client. A client opening a session after the server forgot the old
/// one picks a fresh id, so nothing of the forgotten session can be mistaken for the new one.
pub type SessionId = Uuid;

/// A target within one session, named by the client and never reused in that session.
pub type TargetId = u32;

/// The ordering of a session's updates. UpdateSeq 0 opens a session.
pub type UpdateSeq = u64;

/// What a target follows.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Route {
    /// Every membership change in the part, with the content of its live members.
    Part { part_key: PartKey },
    /// One object's content changes, in the parts the client may read.
    Object { obj_key: ObjKey },
}

/// A target a session adds, and what it follows.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetAddition {
    pub target: TargetId,
    pub route: Route,
}

/// The [generation](Generation) of the part a target's cursor is a position in.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetGeneration {
    pub target: TargetId,
    pub generation: Generation,
}

/// A target a round pages, and the client's cursor for it: where the client has consumed the
/// target's route through, which may be inside a revision.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetCursor {
    pub target: TargetId,
    pub cursor: Cursor<LogKey>,
}

/// What a round answered about one target.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetVerdict {
    pub target: TargetId,
    pub verdict: Verdict,
}

/// Open a session (seq 0, unknown id) or change its target set.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateSession {
    /// The namespace the session belongs to, fixed when it opens: every route added to the session is in it, and
    /// a later update, page or close of the session must name the same one (replay law 16).
    pub namespace: Namespace,
    pub session_id: SessionId,
    pub seq: UpdateSeq,
    pub additions: Vec<TargetAddition>,
    /// For a part addition, the [generation](Generation) of the part its cursor is a position
    /// in: what the client's decision read from the peer's summary. The server keeps it with
    /// the target and answers [`Verdict::GenerationChanged`] to any round of the target that finds
    /// the part on another one (replay law 15). A part addition with no entry here, and an
    /// object addition, are never judged that way. An id naming no addition of the update is
    /// ignored.
    pub generations: Vec<TargetGeneration>,
    /// Applied before `additions`. An id the session does not hold is a no-op.
    pub removals: Vec<TargetId>,
}

/// The answer to an [`UpdateSession`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionUpdated {
    /// The seq the server holds after the update. Equal to the request's seq
    /// when it applied; the newer seq it already held when it did not.
    pub seq: UpdateSeq,
    /// The additions of `seq` that the server did not take. Every other addition of
    /// that seq is held.
    pub refused: Vec<TargetId>,
}

/// One round: page some of the session's targets from the client's cursors.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageSession {
    /// The namespace the session was opened in.
    pub namespace: Namespace,
    pub session_id: SessionId,
    /// Each target's cursor: where the client has consumed the target's route through, which
    /// may be inside a revision (a revision bigger than a page spans several).
    pub targets: Vec<TargetCursor>,
    /// The most log rows the page may carry across all its targets: a hard cap. A revision
    /// that does not fit continues on the next page.
    pub limit: u32,
    /// How long the server may wait for rows when none of the targets has any.
    pub hold_ms: u32,
    /// How long the server may keep a held round open after the first row that concerns it
    /// arrives, to answer a burst as one page (like Kafka's `fetch.max.wait.ms`): a hint from
    /// the client, which knows whether it is latency sensitive. The server caps it and never
    /// lingers past `hold_ms`. `None` is no linger: the round answers as soon as it has a row.
    pub linger_ms: Option<u32>,
}

/// The answer to a [`PageSession`].
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionPage {
    /// The rows of the targets answered with [`Verdict::Events`], in revision order.
    pub events: Vec<PageEvent>,
    /// One verdict per requested target.
    pub verdicts: Vec<TargetVerdict>,
}

/// One row of a page, naming the requested targets it belongs to.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PageEvent {
    /// The object is a live member of the parts behind `targets`, and this is its content.
    ///
    /// A revision bigger than a page can split between an object's rows, so one object may be
    /// named by two `Changed` events of one revision, on consecutive pages. Both carry the
    /// object's content, so applying both is the same as applying one.
    Changed {
        rev: Rev,
        obj_key: ObjKey,
        targets: Vec<TargetId>,
        payload: ObjPayload,
    },
    /// The object left the part behind `target`.
    Removed {
        rev: Rev,
        obj_key: ObjKey,
        target: TargetId,
    },
}

/// How a round fared on one target.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
// Internally tagged: a Lexicon states a union by its tag, and an externally tagged enum that mixes
// unit and struct variants has no statable shape.
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Verdict {
    /// The page carries every row of the target after its cursor and up to `resume`, in `(rev,
    /// key)` order. `resume` may be inside a revision, which the next round continues from.
    /// `drained`: the read reached the newest revision of the round's snapshot.
    Events {
        resume: Cursor<LogKey>,
        drained: bool,
    },
    /// The client may not read the target now, or its route is unknown; the two answer alike.
    Refused,
    /// The target is a part that is on another generation than the one the client added it
    /// under: the part was dropped and made again, so the cursor of the round is a position
    /// among rows that are gone. The round carries no row of the target, whatever its cursor,
    /// and the client's cursor for it means nothing now (replay law 15).
    GenerationChanged,
}

/// Drop a session.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloseSession {
    /// The namespace the session was opened in.
    pub namespace: Namespace,
    pub session_id: SessionId,
}

/// Why a session request was not answered.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error, displaydoc::Display,
)]
pub enum SessionError {
    /// the server does not hold this session
    UnknownSession,
    /// the round named a target the session does not hold
    UnknownTarget { target: TargetId },
    /// the request is over a server limit
    Limit,
    /// the request is malformed: {0}
    Invalid(String),
    /// the request context failed: {0}
    Context(#[from] method_core::ContextError),
}

// The three methods of the protocol. Updates and closes change the server's session table, so
// they are procedures; a page is a procedure too, since a held round waits on the server's
// clock and is not cacheable.
service_core_rs::service_method!(UpdateSession => SessionUpdated, SessionError, procedure("org.townframe.bigsync.replay.updateSession"));
service_core_rs::service_method!(PageSession => SessionPage, SessionError, procedure("org.townframe.bigsync.replay.pageSession"));
service_core_rs::service_method!(CloseSession => (), SessionError, procedure("org.townframe.bigsync.replay.closeSession"));

// The irpc enum is the in-process and same-node binding; in the browser it has no remote half
// (see `declare_service_protocol!`).
service_core_rs::declare_service_protocol! {
    pub enum ReplayProtocol => ReplayMessage {
        unary {
            UpdateSession(UpdateSession),
            PageSession(PageSession),
            CloseSession(CloseSession)
        }
        stream {}
    }
}
