use super::*;

fn command(label: &str) -> CommandId {
    CommandId::try_from(label.to_string()).expect("a valid command id")
}

async fn ledger() -> Commands {
    Commands::open(sqlite_rs::test_support::db(&[]).expect("sqlite").clone())
        .await
        .expect("the ledger opens")
}

/// A command of its own in the ledger, in `state`: pending as an operation begins it, or as the
/// transaction that commits its effects records it.
async fn seed(commands: &Commands, id: &CommandId, state: State) -> Row {
    let done = Record {
        command: id.clone(),
        kind: Kind::Write,
        digest: [7; 32],
        actor: Uuid7::new(),
        document: DocId::new([3; 32]),
        detail: None,
        state,
        heads: match state {
            State::Pending => Vec::new(),
            State::Committed => COMMITTED_HEADS.to_vec(),
            State::Done => DONE_HEADS.to_vec(),
        },
    };
    if state == State::Pending {
        commands
            .begin(
                id,
                done.kind,
                done.digest,
                done.actor,
                Some(&done.document),
                None,
            )
            .await
            .expect("begin");
    } else {
        commands.record(&done).await.expect("record");
    }
    done.into()
}

fn assert_rows(actual: impl IntoIterator<Item = Row>, expected: impl IntoIterator<Item = Row>) {
    let fields = |row: Row| {
        (
            row.command,
            row.kind,
            row.digest,
            row.actor,
            row.document,
            row.detail,
            row.state,
            row.heads,
        )
    };
    assert_eq!(
        actual.into_iter().map(fields).collect::<Vec<_>>(),
        expected.into_iter().map(fields).collect::<Vec<_>>(),
    );
}

const COMMITTED_HEADS: &[ChangeHash] = &[ChangeHash([1; 32]), ChangeHash([2; 32])];
const DONE_HEADS: &[ChangeHash] = &[ChangeHash([3; 32])];
const FINISHED_HEADS: &[ChangeHash] = &[ChangeHash([4; 32])];

#[tokio::test]
async fn migrations_preserve_writes_and_drop_creations_that_named_a_placement() {
    let sql = sqlite_rs::test_support::db(&[]).unwrap().clone();
    sql.execute_batch(include_str!("sqlite/migrations/001_commands.sql"))
        .await
        .unwrap();
    let commands = Commands { sql: sql.clone() };
    let mut rows = Vec::new();
    for state in [State::Pending, State::Committed, State::Done] {
        rows.push(seed(&commands, &command(state.as_str()), state).await);
    }
    let created = Record {
        command: command("created"),
        kind: Kind::Create,
        digest: [7; 32],
        actor: Uuid7::new(),
        document: DocId::new([4; 32]),
        detail: None,
        state: State::Done,
        heads: DONE_HEADS.to_vec(),
    };
    commands.record(&created).await.unwrap();
    for _ in 0..2 {
        let reopened = Commands::open(sql.clone()).await.unwrap();
        for row in &rows {
            assert_rows(reopened.get(&row.command).await.unwrap(), [row.clone()]);
        }
        assert_rows(reopened.get(&created.command).await.unwrap(), []);
        assert_eq!(
            sql.migration_status(sqlite::MIGRATION_TABLE, sqlite::MIGRATIONS)
                .await
                .unwrap(),
            sqlite::MIGRATIONS
                .iter()
                .map(|migration| (*migration, sqlite_rs::MigrationState::Applied))
                .collect::<Vec<_>>(),
        );
    }
}

#[derive(Debug, Clone, Copy)]
enum Op {
    Finish,
    Discard,
}

utils_rs::table_tests! {
    begin_cases tokio,
    (kind, document, detail),
    {
        let commands = ledger().await;
        let id = command("cmd-begin");
        assert_rows(commands.get(&id).await.expect("get missing"), []);
        let row = Row {
            command: id.clone(), kind, digest: [7; 32], actor: Uuid7::new(),
            document, detail,
            state: State::Pending, heads: Vec::new(),
        };
        commands
            .begin(&id, row.kind, row.digest, row.actor, row.document.as_ref(), row.detail.as_ref())
            .await
            .expect("begin");
        let reopened = Commands::open(commands.sql.clone()).await.expect("reopen");
        assert_rows(reopened.get(&id).await.expect("get"), [row]);
    },
}

begin_cases! {
    write_with_document: (Kind::Write, Some(DocId::new([9; 32])), None),
    merge_with_source_heads: (
        Kind::Merge,
        Some(DocId::new([9; 32])),
        Some(Detail::Merge { source: DocId::new([8; 32]), heads: COMMITTED_HEADS.to_vec() }),
    ),
}

utils_rs::table_tests! {
    begin_conflicts tokio,
    (state, digest),
    {
        let commands = ledger().await;
        let id = command("cmd-conflict");
        let row = seed(&commands, &id, state).await;
        // A competing request can win the insert between a caller's first lookup
        // and this claim. The operation, actor and inputs must all agree.
        for (kind, actor, request) in [
            (Kind::Merge, row.actor, digest),
            (row.kind, Uuid7::new(), digest),
            (row.kind, row.actor, digest),
        ] {
            let expected = if kind == row.kind && actor == row.actor && request == row.digest {
                DocsError::CommandInFlight { command: id.clone() }
            } else {
                DocsError::CommandReused { command: id.clone() }
            };
            assert_eq!(
                commands.begin(&id, kind, request, actor, row.document.as_ref(), None).await,
                Err(expected),
            );
        }
        assert_rows(commands.get(&id).await.expect("get"), [row]);
    },
}

begin_conflicts! {
    pending_same_request_digest: (State::Pending, [7; 32]),
    pending_different_request_digest: (State::Pending, [8; 32]),
    committed_same_request_digest: (State::Committed, [7; 32]),
    committed_different_request_digest: (State::Committed, [8; 32]),
    done_same_request_digest: (State::Done, [7; 32]),
    done_different_request_digest: (State::Done, [8; 32]),
}

utils_rs::table_tests! {
    transition_cases tokio,
    (from, ops, expected),
    {
        let ops: &[Op] = ops;
        let expected: Option<&[ChangeHash]> = expected;
        let commands = ledger().await;
        let id = command("cmd-transition");
        let initial = seed(&commands, &id, from).await;
        for op in ops {
            match op {
                Op::Finish => commands.finish(&id, FINISHED_HEADS).await.expect("finish"),
                Op::Discard => commands.discard(&id).await.expect("discard"),
            }
        }
        let done_at = sqlite::command_done_at(&commands.sql, id.as_str().to_owned())
            .await
            .expect("completion timestamp");
        assert_eq!(done_at.map(|timestamp| timestamp.is_some()), expected.map(|_| true));
        assert_rows(
            commands.get(&id).await.expect("get"),
            expected.map(|heads| Row { state: State::Done, heads: heads.to_vec(), ..initial }),
        );
    },
    enable_tracing: false,
}

transition_cases! {
    finish_pending: (State::Pending, &[Op::Finish], Some(FINISHED_HEADS)),
    finish_committed_replaces_heads: (State::Committed, &[Op::Finish], Some(FINISHED_HEADS)),
    discard_pending: (State::Pending, &[Op::Discard], None),
    discard_committed: (State::Committed, &[Op::Discard], None),
    discard_missing_is_idempotent: (State::Pending, &[Op::Discard, Op::Discard], None),
    done_survives_discard: (State::Done, &[Op::Discard], Some(DONE_HEADS)),
    finish_after_done [should_panic(expected = "is open")]: (State::Done, &[Op::Finish], None),
    finish_after_discard [should_panic(expected = "is open")]: (State::Pending, &[Op::Discard, Op::Finish], None),
}

/// The transaction that carries a command's effects must not commit when the id is taken.
#[tokio::test]
async fn recording_a_taken_command_fails_its_transaction() {
    let commands = ledger().await;
    let id = command("cmd-taken");
    let row = seed(&commands, &id, State::Done).await;
    let late = Record {
        command: id.clone(),
        kind: Kind::Create,
        digest: [8; 32],
        actor: Uuid7::new(),
        document: DocId::new([4; 32]),
        detail: None,
        state: State::Done,
        heads: Vec::new(),
    };
    assert!(matches!(
        commands.record(&late).await,
        Err(SqlError::NoRows)
    ));
    assert_rows(commands.get(&id).await.unwrap(), [row]);
}

utils_rs::table_tests! {
    unresolved_cases tokio,
    (states, expected_order),
    {
        let states: &[(State, i64)] = states;
        let expected_order: &[usize] = expected_order;
        let commands = ledger().await;
        let mut rows = Vec::new();
        for (index, &(state, created_at)) in states.iter().enumerate() {
            let row = seed(&commands, &command(&format!("cmd-{index}")), state).await;
            sqlite::set_command_created_at(&commands.sql, created_at, row.command.as_str().to_owned())
                .await
                .expect("set creation order");
            rows.push(row);
        }
        assert_rows(
            commands.unresolved().await.expect("unresolved"),
            expected_order.iter().map(|&index| rows[index].clone()),
        );
    },
}

unresolved_cases! {
    empty_ledger: (&[], &[]),
    all_done: (&[(State::Done, 1), (State::Done, 0)], &[]),
    unresolved_in_creation_order: (&[(State::Committed, 2), (State::Pending, 1)], &[1, 0]),
    mixed_states_exclude_done_and_preserve_order: (&[(State::Pending, 30), (State::Done, 10), (State::Committed, 20), (State::Pending, 0)], &[3, 2, 0]),
}

utils_rs::table_tests! {
    purge_done_cases tokio,
    (state, age, survives),
    {
        let age: Option<i64> = age;
        let commands = ledger().await;
        let id = command("cmd-purge");
        let row = seed(&commands, &id, state).await;
        let now = now_micros();
        sqlite::set_command_timestamps(
            &commands.sql,
            now - 2 * DONE_TTL_MICROS,
            age.map(|age| now - age),
            id.as_str().to_owned(),
        )
        .await
        .expect("backdate");
        commands.purge_done().await.expect("purge");
        assert_rows(commands.get(&id).await.expect("get"), survives.then_some(row));
        if !survives {
            let replacement = seed(&commands, &id, State::Pending).await;
            assert_rows(commands.get(&id).await.expect("get reused id"), [replacement]);
        }
    },
}

purge_done_cases! {
    fresh_done_ignores_old_creation_time: (State::Done, Some(0), true),
    recent_done_survives: (State::Done, Some(DONE_TTL_MICROS - 60_000_000), true),
    expired_done_is_purged_and_id_reusable: (State::Done, Some(DONE_TTL_MICROS + 1), false),
    pending_without_done_at_survives: (State::Pending, None, true),
    committed_without_done_at_survives: (State::Committed, None, true),
    pending_with_old_done_at_survives: (State::Pending, Some(DONE_TTL_MICROS + 1), true),
    committed_with_old_done_at_survives: (State::Committed, Some(DONE_TTL_MICROS + 1), true),
}
