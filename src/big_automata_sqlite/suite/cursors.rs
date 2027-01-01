//! The peer cursor contract over the SQLite table, and what reopening adds.

use big_automata::driver::PeerCursors;
use big_automata::driver::table_laws::peer_cursor_table_laws;
use big_automata::part_store::laws::NAMESPACE;
use big_automata::sync::PeerCursor;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::part::Generation;
use futures::executor::block_on;
use utils_rs::prelude::Res;
use utils_rs::prelude::futures;

use super::RUNTIME;
use crate::*;

#[test]
fn the_table_obeys_the_peer_cursor_table_laws() -> Res<()> {
    block_on(async {
        let cursors = super::fresh().await?.peer_cursors();
        peer_cursor_table_laws(&cursors).await
    })
}

/// Cursors are on disk: a reopened file reads what was written, generation included, and the
/// last write still wins after the reopen, a lower rev and another generation alike.
#[test]
fn cursors_survive_reopening() -> Res<()> {
    block_on(async {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("cursors.sqlite");
        let (local, peer, part) = (PeerKey::new(&[10]), PeerKey::new(&[1]), PartKey::new(&[2]));
        let (old, new) = {
            let rng = big_automata::kit::Rng::os();
            (
                Generation::from_random_bytes(rng.bytes()),
                Generation::from_random_bytes(rng.bytes()),
            )
        };
        let at = |generation, rev| PeerCursor { generation, rev };
        let cursors = super::open_on(
            RUNTIME.database(&path, MIGRATIONS, MIGRATION_TABLE),
            &NAMESPACE,
        )
        .await?
        .peer_cursors();
        cursors
            .write(&local, &peer, "main", &[(part.clone(), at(old, 7))])
            .await?;
        drop(cursors);

        let cursors = super::open_on(
            RUNTIME.database(&path, MIGRATIONS, MIGRATION_TABLE),
            &NAMESPACE,
        )
        .await?
        .peer_cursors();
        let read = async || {
            cursors
                .read(&local, &peer, "main", std::slice::from_ref(&part))
                .await
        };
        assert_eq!(read().await?, vec![Some(at(old, 7))]);
        cursors
            .write(&local, &peer, "main", &[(part.clone(), at(old, 3))])
            .await?;
        assert_eq!(read().await?, vec![Some(at(old, 3))]);
        cursors
            .write(&local, &peer, "main", &[(part.clone(), at(new, 1))])
            .await?;
        assert_eq!(read().await?, vec![Some(at(new, 1))]);
        Ok(())
    })
}

/// Two different local identities pulling the same peer, backend and part keep independent
/// cursors.
#[test]
fn cursors_are_scoped_by_local_id() -> Res<()> {
    block_on(async {
        let cursors = super::fresh().await?.peer_cursors();
        let (local_a, local_b) = (PeerKey::new(&[10; 32]), PeerKey::new(&[11; 32]));
        let (peer, part) = (PeerKey::new(&[1; 32]), PartKey::new(&[2]));
        let rng = big_automata::kit::Rng::os();
        let at = |rev| PeerCursor {
            generation: Generation::from_random_bytes(rng.bytes()),
            rev,
        };
        let (first, second) = (at(4), at(9));
        cursors
            .write(&local_a, &peer, "main", &[(part.clone(), first)])
            .await?;
        assert_eq!(
            cursors
                .read(&local_b, &peer, "main", std::slice::from_ref(&part))
                .await?,
            vec![None]
        );
        cursors
            .write(&local_b, &peer, "main", &[(part.clone(), second)])
            .await?;
        assert_eq!(
            cursors
                .read(&local_a, &peer, "main", std::slice::from_ref(&part))
                .await?,
            vec![Some(first)]
        );
        assert_eq!(
            cursors
                .read(&local_b, &peer, "main", std::slice::from_ref(&part))
                .await?,
            vec![Some(second)]
        );
        Ok(())
    })
}

/// The cursors and the part store share one database and one migration list without touching
/// each other's rows.
#[test]
fn cursors_share_a_database_with_the_part_store() -> Res<()> {
    block_on(async {
        let db = RUNTIME.ephemeral(MIGRATIONS)?;
        let store = super::open_on(db, &NAMESPACE).await?;
        let cursors = store.peer_cursors();
        let (local, peer, part) = (PeerKey::new(&[10]), PeerKey::new(&[1]), PartKey::new(&[2]));
        let cursor = PeerCursor {
            generation: Generation::from_random_bytes(big_automata::kit::Rng::os().bytes()),
            rev: 5,
        };
        cursors
            .write(&local, &peer, "main", &[(part.clone(), cursor)])
            .await?;
        let mut tx = store.begin().await?;
        big_automata::part_store::laws::stage(
            &store,
            &mut tx,
            big_automata::part_store::laws::set(&[(0, 1)]),
        )
        .await?;
        tx.commit().await?;
        assert_eq!(
            cursors.read(&local, &peer, "main", &[part]).await?,
            vec![Some(cursor)]
        );
        Ok(())
    })
}
