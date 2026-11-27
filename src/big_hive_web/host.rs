//! The page: open in-memory SQLite databases in the browser and run the hive's stores on them,
//! reporting each step to the DOM.
//!
//! This is the storage substrate of a browser hive, not a hive: `big_hive` has no composition
//! that creates and opens documents yet, so what runs here is what a hive stands on. Each step
//! asserts its own outcome, so a failure is a panic (a page error) and never a quiet wrong answer.
//!
//! The page is read through `#status` (`running`, then `ok`) and `#steps`, a list that gains one
//! item per step that passed.

use std::sync::Arc;

use big_automata::ObjKey;
use big_automata::part_store::PartStoreRead;
use big_automata_sqlite::SqlitePartStore;
use sqlite_rs::Executor;
use sqlite_rs::Migration;
use sqlite_rs::MigrationState;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqliteDb;
use sqlite_rs::WebDb;

/// Every store of a hive's database: the migration table and the migrations it holds.
pub(crate) const SCHEMAS: [(&str, &[Migration<'static>]); 4] = [
    (big_hive::MIGRATION_TABLE, big_hive::MIGRATIONS),
    (keyline_sqlite::MIGRATION_TABLE, keyline_sqlite::MIGRATIONS),
    (keyhive_sqlite::MIGRATION_TABLE, keyhive_sqlite::MIGRATIONS),
    (
        big_automata_sqlite::MIGRATION_TABLE,
        big_automata_sqlite::MIGRATIONS,
    ),
];

fn document() -> web_sys::Document {
    web_sys::window()
        .expect("the host runs in a window")
        .document()
        .expect("a window has a document")
}

fn status(text: &str) {
    document()
        .get_element_by_id("status")
        .expect("the page has #status")
        .set_text_content(Some(text));
}

fn passed(step: &str) {
    let item = document()
        .create_element("li")
        .expect("an element is created");
    item.set_text_content(Some(step));
    document()
        .get_element_by_id("steps")
        .expect("the page has #steps")
        .append_child(&item)
        .expect("the list takes an item");
}

/// Bring `db` to the schema of all four stores. Applying again finds everything applied.
pub(crate) async fn migrate(db: &WebDb) {
    for (table, migrations) in SCHEMAS {
        db.apply_migrations(table, migrations)
            .await
            .expect("the schema applies");
    }
}

/// Open the database `name` and bring it to the schema of all four stores, twice (the second
/// run finds everything applied), then check the history says so.
async fn migrated(name: &str) -> WebDb {
    let db = WebDb::open_memory(name).expect("the database opens");
    for _ in 0..2 {
        migrate(&db).await;
    }
    for (table, migrations) in SCHEMAS {
        let status = db
            .migration_status(table, migrations)
            .await
            .expect("the history reads");
        assert!(
            status
                .iter()
                .all(|(_, state)| *state == MigrationState::Applied),
            "{table}: every migration applied"
        );
    }
    passed(&format!("migrated {name}"));
    db
}

async fn run() {
    let a = migrated("hive-a").await;
    let b = migrated("hive-b").await;

    // the hive's own part store, opened the way the hive opens it, answers for an unknown object
    let parts = SqlitePartStore::open(a.clone(), Arc::new(web_time::Instant::now))
        .await
        .expect("the part store opens");
    let states = parts
        .obj_states(&[ObjKey::new(b"nothing")])
        .await
        .expect("the part store reads");
    assert!(states[0].is_none(), "an unknown object has no state");
    passed("part store opened");

    // a committed write is read back by a snapshot, blob and all
    let blob = vec![0u8, 1, 2, 255];
    a.write(|tx| {
        let blob = blob.clone();
        Box::pin(async move {
            tx.execute_batch("CREATE TABLE smoke (k TEXT PRIMARY KEY, v BLOB NOT NULL)")?;
            tx.execute("INSERT INTO smoke (k, v) VALUES (?1, ?2)", ("one", blob))
                .await?;
            Ok::<_, sqlite_rs::SqlError>(())
        })
    })
    .await
    .expect("the write commits");
    let snapshot = a.begin_read().await.expect("a snapshot opens");
    let rows = snapshot
        .query("SELECT v FROM smoke WHERE k = ?1", ("one",))
        .await
        .expect("the snapshot reads");
    assert_eq!(rows.rows[0].get::<Vec<u8>>("v").expect("a blob"), blob);
    WebDb::end_read(snapshot).await.expect("the snapshot ends");
    passed("committed write read back");

    // a transaction dropped unfinished is rolled back, and frees the writer
    let tx = a.begin_write().await.expect("the writer opens");
    tx.execute(
        "INSERT INTO smoke (k, v) VALUES (?1, ?2)",
        ("two", vec![9u8]),
    )
    .await
    .expect("the insert runs");
    drop(tx);
    let snapshot = a.begin_read().await.expect("a snapshot opens");
    let count = snapshot
        .query("SELECT count(*) AS n FROM smoke", ())
        .await
        .expect("the snapshot reads");
    assert_eq!(count.rows[0].get::<i64>("n").expect("a count"), 1);
    WebDb::end_read(snapshot).await.expect("the snapshot ends");
    passed("rolled back on drop");

    // another database never saw the table
    let other = b.begin_read().await.expect("a snapshot opens");
    let tables = other
        .query(
            "SELECT count(*) AS n FROM sqlite_schema WHERE name = 'smoke'",
            (),
        )
        .await
        .expect("the snapshot reads");
    assert_eq!(tables.rows[0].get::<i64>("n").expect("a count"), 0);
    WebDb::end_read(other).await.expect("the snapshot ends");
    passed("databases are independent");

    // a name opened again finds the data
    let again = WebDb::open_memory("hive-a").expect("the name opens again");
    let snapshot = again.begin_read().await.expect("a snapshot opens");
    let rows = snapshot
        .query("SELECT count(*) AS n FROM smoke", ())
        .await
        .expect("the snapshot reads");
    assert_eq!(rows.rows[0].get::<i64>("n").expect("a count"), 1);
    WebDb::end_read(snapshot).await.expect("the snapshot ends");
    passed("reopened name shares data");

    status("ok");
}

/// The same module runs in the page and in its worker: a window means the page.
pub fn main() {
    console_error_panic_hook::set_once();
    if web_sys::window().is_some() {
        wasm_bindgen_futures::spawn_local(run());
    } else {
        wasm_bindgen_futures::spawn_local(crate::worker::serve());
    }
}
