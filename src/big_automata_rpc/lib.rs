//! The big_automata sync protocols bound onto the service stack, in two halves.
//!
//! The calling half, [`PeerRpcClient`], is `BigSyncRpcClient` over typed clients of a host that
//! serves [`ReplayProtocol`](big_automata_rpc_core::replay::ReplayProtocol) and its sibling
//! [`SyncRpcProtocol`](big_automata_rpc_core::sync_rpc::SyncRpcProtocol). It names no transport:
//! the embedder hands it clients over whatever reaches the host (`IrohHttp` in the browser and
//! natively, a host's in-process transports).
//!
//! The serving half, [`serve`], hosts those protocols from a part store: `ReplayService`
//! answers the six methods and `boot` hosts them the way `big_blobs` hosts its service. It
//! supplies what the sans-IO half cannot: a lock around the session table and the embedder's mapping from a request to the principal whose access the
//! store decides by. It sits on `service_utils_rs`'s portable core (no TCP or Unix serving), so
//! a browser node serves the protocols to its peers too.
//!
//! The protocols themselves are declared in `big_automata_rpc_core`, so a crate that only
//! names them does not depend on this one. Their laws live in `big_automata::replay` and
//! `big_automata::sync::rpc`; this crate adds no protocol semantics. The iroh half is
//! `big_hive_iroh`'s.

mod client;
pub mod serve;

pub use client::PeerRpcClient;
