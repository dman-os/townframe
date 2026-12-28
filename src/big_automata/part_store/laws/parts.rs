//! The part laws: dropping a part and the generations that tell its lives apart (the generation
//! and drop laws in the [part store's docs](crate::part_store)).

use big_automata_rpc_core::part::Generation;

use super::*;

/// Drop laws 1 and 2: a dropped part is gone, with its tombstones and pending memberships, and
/// the drop stamps nothing; its objects stay, and the ones it held alone are part-less; other
/// parts are untouched; dropping a part the store never had changes nothing.
pub async fn a_dropped_part_is_gone<B: Backend>(backend: &B) -> Res<()> {
    let mut harness = Harness::open(backend).await?;
    let reader = principal(0);
    harness
        .commit(vec![
            set(&[(0, 1), (1, 1), (2, 1)]),
            // object 1 leaves part 0 again: a tombstone there; object 3 has no payload, so it is
            // pending in part 0
            add(&[(0, 0), (1, 0), (2, 0), (2, 1), (3, 0)]),
            grant(&[(0, 0), (1, 0)]),
        ])
        .await?;
    harness.commit(vec![remove(&[(1, 0)])]).await?;
    let head = RevSource::latest_rev(&harness.store).await?;

    assert_eq!(
        harness.commit(vec![drop_part(0)]).await?,
        None,
        "a drop stamps no rev"
    );
    assert_eq!(RevSource::latest_rev(&harness.store).await?, head);
    assert_eq!(harness.watch.latest(), head, "and wakes no watch");

    // part 0 is unknown to the stock policy: no summary, no bucket, no leaf, for anyone
    let summaries = harness
        .store
        .part_summaries(&reader, &[(part(0), 0), (part(1), 0)])
        .await?;
    assert!(summaries[0].is_none(), "the dropped part has a summary");
    assert!(summaries[1].is_some(), "another part lost its summary");
    assert_eq!(harness.store.member_count(&part(0)).await?, 0);
    // no row of it is left in the log, tombstones included (the harness compares every read with
    // the oracle's, which forgot them)
    let page = harness
        .read(&LogSelector::All, 0, head, limits(usize::MAX, None))
        .await?;
    assert!(
        page.entries.iter().all(|entry| {
            let LogKey::Member { part: row_part, .. } = &entry.key;
            *row_part == part(1)
        }),
        "rows of the dropped part: {:?}",
        page.entries
    );
    // object 2 is still in part 1; objects 0 and 1 held nothing else, and are ready for their
    // payloads to go; object 3's pending membership went with the part
    assert_eq!(
        harness.store.partless_objects(usize::MAX, None).await?,
        vec![obj(0), obj(1)]
    );
    assert_eq!(harness.store.obj_states(&[obj(3)]).await?, vec![None]);
    assert_eq!(
        harness.store.obj_states(&[obj(2)]).await?[0]
            .as_ref()
            .map(|state| state.parts.clone()),
        Some([part(1)].into()),
        "object 2 is in the part that was not dropped"
    );

    // dropping a part the store never had, or has dropped already, is a no-op
    assert_eq!(harness.commit(vec![drop_part(2)]).await?, None);
    assert_eq!(harness.commit(vec![drop_part(0)]).await?, None);
    Ok(())
}

/// Generation laws 1 to 3: a part has one generation for its life, which removing its
/// members, rolling back a drop do not change; a drop ends
/// it and the part made again has a new one, whose rows are only the new ones.
pub async fn a_part_made_again_is_a_new_generation<B: Backend>(backend: &B) -> Res<()> {
    let mut harness = Harness::open(backend).await?;
    let reader = principal(0);
    let life = |harness: &Harness<B>| harness.oracle.generation(&part(0));
    harness
        .commit(vec![
            set(&[(0, 1), (1, 1)]),
            add(&[(0, 0), (1, 0)]),
            grant(&[(0, 0)]),
        ])
        .await?;
    let first = life(&harness).expect("the harness saw the first life");
    assert_ne!(first, Generation::default());

    // the life goes on through writes, removals down to no member, and
    // a drop that was rolled back
    harness.commit(vec![remove(&[(0, 0), (1, 0)])]).await?;
    harness.rollback(vec![drop_part(0)]).await?;
    harness.commit(vec![add(&[(0, 0)])]).await?;
    assert_eq!(life(&harness), Some(first), "one life, one generation");

    // a drop ends it; the grant is the policy's and outlives the part
    harness.commit(vec![drop_part(0)]).await?;
    assert_eq!(
        harness
            .store
            .part_summaries(&reader, &[(part(0), 0)])
            .await?,
        vec![None],
        "a dropped part is unknown, grant or not"
    );
    // made again, by a membership: a new generation, with only the rows of the new life
    let head = RevSource::latest_rev(&harness.store).await?;
    let rev = harness
        .commit(vec![add(&[(1, 0)])])
        .await?
        .expect("a live membership stamps");
    assert_eq!(rev, head + 1, "revs are the store's, not the part's");
    let second = life(&harness).expect("the harness saw the second life");
    assert_ne!(second, first, "a part made again repeated a generation");
    let [summary] = harness
        .store
        .part_summaries(&reader, &[(part(0), 0)])
        .await?
        .try_into()
        .expect("one summary asked");
    let summary = summary.expect("the grant applies to the new life");
    assert_eq!(summary.generation, second);
    assert_eq!((summary.latest_cursor, summary.member_count), (rev, 1));
    assert_eq!(
        summary.dirty.member_changes, 1,
        "no tombstone of the old life is owed to anyone"
    );
    let routes = LogRoutes {
        parts: [(part(0), Cursor::whole(0))].into(),
        objects: default(),
    };
    let page = harness
        .read_authorized(&reader, &routes, 0, rev, limits(usize::MAX, None))
        .await?;
    assert_eq!(
        page.rows
            .entries
            .iter()
            .map(|entry| (&entry.key, entry.value.is_some()))
            .collect::<Vec<_>>(),
        vec![(
            &LogKey::Member {
                obj: obj(1),
                part: part(0)
            },
            true
        )],
        "from cursor 0 the new life reads only its own rows"
    );

    // made again by `ensure_parts` alone, with no member at all, it is a new life as well
    harness.commit(vec![drop_part(0)]).await?;
    harness
        .commit(vec![PartWrite::EnsureParts(vec![part(0)])])
        .await?;
    let third = life(&harness).expect("the harness saw the third life");
    assert!(third != first && third != second);
    Ok(())
}

/// A client that pulls a part by cursor, as the sync machine does (`PartLifecycle` law 10 and the
/// membership a replay builds): it keeps the generation its cursor is a position in, restarts
/// from 0 and replaces its membership when the part answers with another, and keeps both while
/// the part is unknown. `compares_generations: false` is the client without the rule.
struct Client {
    compares_generations: bool,
    held: Option<Generation>,
    cursor: Rev,
    members: BTreeSet<ObjKey>,
}

impl Client {
    fn new(compares_generations: bool) -> Self {
        Self {
            compares_generations,
            held: None,
            cursor: 0,
            members: default(),
        }
    }

    async fn pull<B: Backend>(&mut self, harness: &Harness<B>, reader: &PeerKey) -> Res<()> {
        let [summary] = harness
            .store
            .part_summaries(reader, &[(part(0), self.cursor)])
            .await?
            .try_into()
            .expect("one summary asked");
        // an unknown part reads nothing, and the client keeps what it has
        let Some(summary) = summary else {
            return Ok(());
        };
        let life = summary.generation;
        let restart = match self.held {
            Some(generation) if self.compares_generations => {
                generation != life || summary.latest_cursor < self.cursor
            }
            _ => false,
        };
        if restart {
            self.cursor = 0;
            self.members.clear();
        }
        self.held = Some(life);
        let until = harness.oracle.latest_rev();
        if self.cursor < until {
            let routes = LogRoutes {
                parts: [(part(0), Cursor::whole(self.cursor))].into(),
                objects: default(),
            };
            let page = harness
                .read_authorized(
                    reader,
                    &routes,
                    self.cursor,
                    until,
                    limits(usize::MAX, None),
                )
                .await?;
            for entry in &page.rows.entries {
                let LogKey::Member { obj, .. } = &entry.key;
                if entry.value.is_some() {
                    self.members.insert(obj.clone());
                } else {
                    self.members.remove(obj);
                }
            }
            self.cursor = page.rows.through.settled_rev();
        }
        Ok(())
    }
}

/// A client that held the old life of a part ends with exactly the new life's membership, the
/// member that only the old life had included: the drop left it no tombstone, and the new life's
/// rows are all above its cursor. The client without the generation rule keeps that member
/// for ever, which is what the law is for.
pub async fn a_client_of_the_old_generation_ends_with_the_new_membership<B: Backend>(
    backend: &B,
) -> Res<()> {
    let mut harness = Harness::open(backend).await?;
    let reader = principal(0);
    let mut client = Client::new(true);
    let mut naive = Client::new(false);
    harness
        .commit(vec![
            set(&[(0, 1), (1, 1), (2, 1)]),
            add(&[(0, 0), (1, 0)]),
            grant(&[(0, 0)]),
        ])
        .await?;
    for client in [&mut client, &mut naive] {
        client.pull(&harness, &reader).await?;
        assert_eq!(client.members, [obj(0), obj(1)].into());
    }
    let consumed = client.cursor;

    // the part goes away: unknown to the client, which keeps its cursor and its membership
    harness.commit(vec![drop_part(0)]).await?;
    for client in [&mut client, &mut naive] {
        client.pull(&harness, &reader).await?;
        assert_eq!(client.cursor, consumed, "an unknown part keeps the cursor");
        assert_eq!(
            client.members,
            [obj(0), obj(1)].into(),
            "an unknown part keeps the membership"
        );
    }

    // and comes back without object 1 and with object 2: every new row is above the cursor
    harness.commit(vec![add(&[(0, 0), (2, 0)])]).await?;
    for client in [&mut client, &mut naive] {
        client.pull(&harness, &reader).await?;
    }
    assert_eq!(
        client.members,
        [obj(0), obj(2)].into(),
        "the client of the old life ends with the new life's members"
    );
    assert_eq!(
        naive.members,
        [obj(0), obj(1), obj(2)].into(),
        "without the rule the member of the old life only is never learned to be gone"
    );
    // the restart is a position in the new life, which goes on from there
    harness
        .commit(vec![remove(&[(2, 0)]), add(&[(1, 0)])])
        .await?;
    client.pull(&harness, &reader).await?;
    assert_eq!(client.members, [obj(0), obj(1)].into());
    Ok(())
}

/// An authorized read tells, from the snapshot of its rows, the generation each permitted part
/// route's part has (replay law 15): the one its summary names, the same across reads of one life,
/// another after a drop and a recreation with no read between, and the default for a route that
/// is not permitted or whose part is unknown. A target that stated the old generation is
/// therefore told by the very read whose rows it would have taken.
pub async fn a_read_names_the_generation_of_each_part_it_reads<B: Backend>(backend: &B) -> Res<()> {
    let mut harness = Harness::open(backend).await?;
    let reader = principal(0);
    harness
        .commit(vec![
            set(&[(0, 1)]),
            add(&[(0, 0), (0, 1)]),
            grant(&[(0, 0)]),
        ])
        .await?;
    let routes = LogRoutes {
        // part 0 permitted, part 1 held but not granted, part 2 unknown
        parts: [
            (part(0), Cursor::whole(0)),
            (part(1), Cursor::whole(0)),
            (part(2), Cursor::whole(0)),
        ]
        .into(),
        objects: default(),
    };
    let head = harness.oracle.latest_rev();
    let first = harness
        .read_authorized(&reader, &routes, 0, head, limits(usize::MAX, None))
        .await?
        .generations;
    let life = harness.oracle.generation(&part(0)).expect("seen");
    assert_eq!(
        first,
        vec![life, Generation::default(), Generation::default()],
        "only a permitted route names its part's life"
    );
    let again = harness
        .read_authorized(&reader, &routes, 0, head, limits(usize::MAX, None))
        .await?
        .generations;
    assert_eq!(again, first, "one life, one answer");

    // dropped and made again in the next transaction, so no read falls between
    harness.commit(vec![drop_part(0)]).await?;
    harness.commit(vec![add(&[(0, 0)])]).await?;
    let head = harness.oracle.latest_rev();
    let after = harness
        .read_authorized(&reader, &routes, 0, head, limits(usize::MAX, None))
        .await?
        .generations;
    let new = harness.oracle.generation(&part(0)).expect("seen");
    assert_ne!(new, life);
    assert_eq!(after[0], new, "the read of the new life names the new life");
    Ok(())
}

/// A grant of the level a principal already holds makes the part known to the store again after a
/// drop: the grant outlives the part (it is the policy's), so the same grant written again must
/// still do what a grant does to a part, make it exist, and not be skipped as "nothing changed".
pub async fn a_regrant_after_a_drop_makes_the_part_known_again<B: Backend>(backend: &B) -> Res<()> {
    let mut harness = Harness::open(backend).await?;
    let reader = principal(0);
    harness.commit(vec![grant(&[(0, 0)])]).await?;
    harness.commit(vec![drop_part(0)]).await?;
    harness.commit(vec![grant(&[(0, 0)])]).await?;
    let [summary] = harness
        .store
        .part_summaries(&reader, &[(part(0), 0)])
        .await?
        .try_into()
        .expect("one summary asked");
    assert!(
        summary.is_some(),
        "a part granted again after its drop is unknown to the store"
    );
    Ok(())
}
