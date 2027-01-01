//! Law 9 of the driver skeleton (`kit::calls`), for the peer driver: an inline await of the loop
//! never starves a pooled call that holds the turn.
//!
//! A backend call (`record`) holds the one turn across polls, as a call holds a database
//! connection between two statements. A route update arriving meanwhile reads the cursors of the
//! parts it adds, inline, from a table that takes the same turn. A loop that awaited that read
//! without polling its pool waited for a turn held by a call nobody polled.

use std::time::Duration;

use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use utils_rs::default;
use utils_rs::prelude::Res;

use super::rig::*;
use crate::driver::DriverConfig;
use crate::driver::Facts;
use crate::driver::ObjJob;
use crate::driver::PeerCursors;
use crate::driver::PeerDriver;
use crate::driver::RouteUpdate;
use crate::driver::Settle;
use crate::driver::SyncBackend;
use crate::driver::memory::MemoryBackend;
use crate::driver::memory::MemoryPeerCursors;
use crate::kit::calls::turn::OneTurn;
use crate::part_store::laws::part;
use crate::part_store::laws::principal;
use crate::sync::PeerCursor;

/// A backend whose `record` holds the turn for a second of virtual time, across the polls that
/// takes: a timer needs its loop to poll it, as a statement needs its worker's answer polled.
struct HoldsTheTurn {
    inner: MemoryBackend,
    turn: OneTurn,
}

impl SyncBackend for HoldsTheTurn {
    async fn record(&self, job: ObjJob) -> Res<Settle> {
        self.turn
            .take(async {
                n0_future::time::sleep(Duration::from_secs(1)).await;
                self.inner.record(job).await
            })
            .await
    }

    async fn fetch(&self, job: ObjJob) -> Res<()> {
        self.inner.fetch(job).await
    }
}

/// A cursor table whose reads take the turn.
struct TakesTheTurn {
    inner: MemoryPeerCursors,
    turn: OneTurn,
}

impl PeerCursors for TakesTheTurn {
    async fn read(
        &self,
        local: &PeerKey,
        peer: &PeerKey,
        backend: &str,
        parts: &[PartKey],
    ) -> Res<Vec<Option<PeerCursor>>> {
        self.turn
            .take(self.inner.read(local, peer, backend, parts))
            .await
    }

    async fn write(
        &self,
        local: &PeerKey,
        peer: &PeerKey,
        backend: &str,
        writes: &[(PartKey, PeerCursor)],
    ) -> Res<()> {
        self.inner.write(local, peer, backend, writes).await
    }
}

#[tokio::test(start_paused = true)]
async fn law_9_an_inline_cursor_read_does_not_starve_a_call_that_holds_the_turn() {
    let peer = ScriptedPeer::new();
    let local = crate::part_store::laws::memory_store();
    peer.follow(&local);
    peer.publish(1, &[1], 10).await;
    let turn = OneTurn::default();
    let (driver, driver_loop) = PeerDriver::start(
        DriverConfig::new(
            principal(1),
            principal(LOCAL_PEER),
            crate::part_store::laws::NAMESPACE.clone(),
            "memory",
            crate::kit::Rng::os(),
        ),
        clock(),
        Facts::new(),
        HoldsTheTurn {
            inner: MemoryBackend::new(local.clone(), peer.store().clone()),
            turn: turn.clone(),
        },
        TakesTheTurn {
            inner: MemoryPeerCursors::default(),
            turn: turn.clone(),
        },
        local,
    );
    tokio::spawn(driver_loop);
    driver
        .update_routes(RouteUpdate {
            added_parts: vec![part(1)],
            ..default()
        })
        .await;
    driver.connect(peer.clone());
    // the first notification is recorded: that call holds the turn across polls
    until(|| turn.is_held()).await;
    // a route update arrives meanwhile and reads its cursors inline
    within(driver.update_routes(RouteUpdate {
        added_parts: vec![part(2)],
        ..default()
    }))
    .await;
}
