//! The statements the group-part worker runs on its hot path (per chunk and per poll) are served
//! by an index: the declared-principal store, the feed cursor and the part store's own lookups of a
//! part. `EXPLAIN QUERY PLAN` is asked of each against a freshly migrated database, and a plan line
//! that scans a table fails the test. The one exception is the listing of every declaration, whose
//! answer is the whole table and which the primary key already orders.

use sqlite_rs::IntoValue;
use sqlite_rs::SqlValue;

use crate::executor::suite::file_db;
use crate::sqlite::queries;

fn blob() -> SqlValue {
    vec![7_u8; 32].into_value()
}

fn int(n: i64) -> SqlValue {
    n.into_value()
}

#[test]
fn the_declared_and_feed_cursor_statements_are_served_by_an_index() {
    futures::executor::block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db = file_db(&dir.path().join("hive.sqlite")).await;
        // Parameters in the order the statement's `-- param:` lines list them.
        let statements: Vec<(&str, &str, Vec<SqlValue>)> = vec![
            (
                "declare_principal",
                queries::DECLARE_PRINCIPAL_SQL,
                vec![blob(), int(0), int(1), int(1)],
            ),
            (
                "undeclare_principal",
                queries::UNDECLARE_PRINCIPAL_SQL,
                vec![blob()],
            ),
            ("declared_state", queries::DECLARED_STATE_SQL, vec![blob()]),
            ("declared_one", queries::DECLARED_ONE_SQL, vec![blob()]),
            (
                "declared_set_state",
                queries::DECLARED_SET_STATE_SQL,
                vec![int(2), blob()],
            ),
            (
                "declared_keyline_through",
                queries::DECLARED_KEYLINE_THROUGH_SQL,
                vec![int(1), blob()],
            ),
            (
                "declared_trees_through",
                queries::DECLARED_TREES_THROUGH_SQL,
                vec![int(1), blob()],
            ),
            (
                "declared_raise_keyline_head",
                queries::DECLARED_RAISE_KEYLINE_HEAD_SQL,
                vec![int(1), blob()],
            ),
            (
                "delete_declared",
                queries::DELETE_DECLARED_SQL,
                vec![blob()],
            ),
            ("feed_cursor", queries::FEED_CURSOR_SQL, vec![]),
            (
                "save_feed_cursor",
                queries::SAVE_FEED_CURSOR_SQL,
                vec![int(1)],
            ),
            // The part store's lookups of one part, as `arrivals_head` and `life_of` run them.
            (
                "part_latest_cursor",
                "SELECT latest_cursor FROM big_automata_parts WHERE part_key = ?",
                vec![blob()],
            ),
            (
                "part_generation",
                "SELECT generation FROM big_automata_parts WHERE part_key = ?",
                vec![blob()],
            ),
            // The whole table is the answer; its order is the primary key's, so no sort.
            ("declared_all", queries::DECLARED_ALL_SQL, vec![]),
        ];
        let tx = db.begin_write().await.unwrap();
        for (name, sql, params) in statements {
            let plan: Vec<(i64, i64, i64, String)> = tx
                .query(&format!("EXPLAIN QUERY PLAN {sql}"), params.as_slice())
                .await
                .unwrap_or_else(|error| panic!("{name}: {error}"))
                .all()
                .unwrap();
            // An `INSERT ... VALUES` has no plan: its one lookup is the primary key conflict check.
            assert!(
                sql.contains("INSERT INTO") || !plan.is_empty(),
                "{name}: no plan"
            );
            for (_, _, _, detail) in &plan {
                assert!(!detail.contains("TEMP B-TREE"), "{name} sorts: {detail}");
                if name == "declared_all" {
                    assert!(detail.starts_with("SCAN hive_declared"), "{name}: {detail}");
                } else {
                    assert!(
                        detail.starts_with("SEARCH")
                            || detail.starts_with("CO-ROUTINE")
                            || detail.starts_with("SCALAR SUBQUERY"),
                        "{name} does not search an index: {detail}"
                    );
                }
            }
        }
    });
}
