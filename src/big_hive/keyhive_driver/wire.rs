//! What one hive tells another about its keyhive: a hint that something committed, with no
//! payload. It is the port of runtime2's `SubscribeKeyhiveChanges` stream, whose event the
//! receiver turned into a waiter-less keyhive round, as [`HubHandle::keyhive_changed`] does here.
//!
//! The hint is a unary call of its own protocol, [`KeyhiveProtocol`], declared with
//! `service_core_rs` as every call between hives is, so the transport is the embedder's: natively
//! the protocol carries irpc's remote half, in the browser only the in-process half. big_hive
//! never names a transport. [`KeyhiveNotifyClient`] is what the keyhive driver's forwarder calls,
//! as `BigSyncRpcClient` is what the sync driver calls, and the embedder implements it over
//! whatever reaches the session's peer. The hint is a call and not a stream: a stream would need
//! a subscription table and a readiness handshake, and nothing in the hint outlives the call.
//!
//! The call is best effort. The hint only makes the peer start a round it would otherwise start
//! at its next connect or reconcile, so a failed send is a network error that is reported to the
//! log at the edge and costs the peer latency, not correctness.
//!
//! [`HubHandle::keyhive_changed`]: crate::hub::driver::HubHandle::keyhive_changed

use std::future::Future;

use serde::Deserialize;
use serde::Serialize;

use super::Notice;
use crate::keyhive_boundary::SessionId;

/// Something committed that the session's principal may see. Says nothing of what.
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyhiveChanged;

#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error, displaydoc::Display,
)]
pub enum KeyhiveChangedError {
    /// the request context failed: {0}
    Context(#[from] method_core::ContextError),
}

service_core_rs::service_method!(KeyhiveChanged => (), KeyhiveChangedError, procedure("org.townframe.bighive.keyhive.changed"));

// The irpc enum is the in-process and same-node binding; in the browser it has no remote half
// (see `declare_service_protocol!`).
service_core_rs::declare_service_protocol! {
    pub enum KeyhiveProtocol => KeyhiveMessage {
        unary {
            Changed(KeyhiveChanged)
        }
        stream {}
    }
}

/// What the keyhive driver's forwarder calls on a peer.
pub trait KeyhiveNotifyClient {
    /// Send the hint over `session`'s connection. `Err` is the transport's.
    fn changed(&self, session: SessionId) -> impl Future<Output = Result<(), KeyhiveNotifyError>>;
}

/// A hint that did not reach the peer.
#[derive(Debug, thiserror::Error)]
#[error("the keyhive hint did not reach session {session}: {reason}")]
pub struct KeyhiveNotifyError {
    pub session: SessionId,
    pub reason: String,
}

/// Send a [`Notice::Notify`] as a [`KeyhiveChanged`] call; the composition's forwarding task
/// does this for each such notice. Returns `false` for a notice that is not a notification.
pub async fn forward<C: KeyhiveNotifyClient>(client: &C, notice: &Notice) -> bool {
    let Notice::Notify { session, .. } = notice else {
        return false;
    };
    if let Err(error) = client.changed(*session).await {
        tracing::warn!(%error, "keyhive hint not delivered; the peer learns at its next round");
    }
    true
}
