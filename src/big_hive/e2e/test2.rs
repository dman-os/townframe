//! test2's behaviours, written natively against the hive. `big_repo`'s test2 suite drove its
//! nodes by hand, one `sync_*` call per step, and so could assert states between its rounds; the
//! hive runs its own rounds and pulls, so each test here states the behaviour and waits on a
//! public condition of the hive ([`BigHive::agent_access_on`], [`BigHive::keyhive_events_for`],
//! a read returning the value) for the outcome. `docs/scratch/test2-coverage.md` says which
//! test2 test each of these covers and which behaviours are still uncovered.

mod access_matrix;
mod capability;
mod cgka;
mod conn_lifecycle;
mod convergence;
mod edit_preconditions;
mod encryption;
mod facade_end;
mod facade_errors;
mod facade_lookups;
mod founding;
mod fragmentation;
mod frontier_epoch;
mod keyhive_rpc;
mod keyline_source;
mod ladder;
mod mesh;
mod multi_write;
mod notifications;
mod plan_atomic;
mod plan_census;
mod plan_memberships;
mod plan_multi_found;
mod restart;
mod revocation;
mod roster_census;
mod stress;
mod topologies;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::content::read;
use super::nodes::Node;
use super::nodes::link_over;
use super::nodes::until;
use super::rounds::Cuttable;
use crate::coordinator::PlanError;

/// Public key operations held locally, without requesting a sync or opening the document.
async fn cgka_digests(
    db: sqlite_rs::Database,
    doc: DocumentId,
) -> std::collections::BTreeSet<[u8; 32]> {
    use keyhive_sqlite::SqliteKeyhiveStore;
    use sqlite_rs::Database;
    use sqlite_rs::SqliteDb;

    let tx = db.begin_read().await.unwrap();
    let ops = SqliteKeyhiveStore::<crate::cipher::Ref, Database>::cgka_ops_in(&tx, doc)
        .await
        .unwrap();
    Database::end_read(tx).await.unwrap();
    ops.iter().map(|op| *op.digest().raw.as_bytes()).collect()
}

/// Try to write `value` at `key` of `doc`, which `node` holds.
async fn try_write(
    node: &Node,
    doc: DocumentId,
    key: &'static str,
    value: &'static str,
) -> Result<(), PlanError<std::convert::Infallible, std::convert::Infallible>> {
    let handle = node.get_doc(&doc).await.unwrap();
    handle
        .edit(crate::DocEdit::plain(move |tx| tx.put(ROOT, key, value)))
        .await
        .map(|_| ())
}

/// Write `value` at `key` of `doc`, which `node` holds.
async fn write(node: &Node, doc: DocumentId, key: &'static str, value: &'static str) {
    try_write(node, doc, key, value)
        .await
        .expect("the write commits");
}

/// Wait until `observer`'s own keyhive says `agent` holds `power` over `resource`, or nothing.
async fn until_power(
    observer: &Node,
    agent: Identifier,
    resource: impl Into<Identifier>,
    power: Option<Power>,
) {
    let resource = resource.into();
    until("the keyhive reports the power", async || {
        observer.agent_access_on(agent, resource).await == power
    })
    .await;
}

/// A document of `owner` with `title` written, which `member` holds `power` over and has read:
/// the two are connected, and the call returns when `member` reads the title.
async fn shared(owner: &Node, member: &Node, power: Power, title: &'static str) -> DocumentId {
    let doc = owner
        .create_doc()
        .await
        .expect("the owner founds a document");
    write(owner, doc, "title", title).await;
    owner
        .grant_doc_access(doc, member.local_peer_id(), power)
        .await
        .expect("the owner grants the member");
    assert_eq!(read(member, &doc, "title").await.as_deref(), Some(title));
    doc
}

/// Wait until every node of `nodes` reads `doc` at the same heads.
async fn until_converged(nodes: &[&Node], doc: DocumentId) {
    until(
        "every node reads the document at the same heads",
        async || {
            let mut all = Vec::new();
            for node in nodes {
                all.push(heads(node, doc).await);
            }
            all.windows(2).all(|pair| pair[0] == pair[1])
        },
    )
    .await;
}

/// How many keys the root of `node`'s copy of `doc` holds.
async fn key_count(node: &Node, doc: DocumentId) -> usize {
    let handle = node.get_doc(&doc).await.unwrap();
    handle
        .read(|doc| doc.keys(ROOT).count())
        .await
        .expect("a read")
}

/// Write one key per change to `doc`, which `node` holds, until its tree holds `fragments`
/// fragments (a change whose hash has a leading zero byte is a boundary, about one in 256), and
/// return how many changes that took. The metric is automerge's own and is no knob.
async fn write_until_fragments(node: &Node, doc: DocumentId, fragments: usize) -> usize {
    let handle = node.get_doc(&doc).await.unwrap();
    let mut written = 0_usize;
    while node.doc_head_state(&doc).await.unwrap().fragments < fragments {
        let key = format!("k{written}");
        handle
            .edit(crate::DocEdit::plain(move |tx| tx.put(ROOT, key, "v")))
            .await
            .expect("the write commits");
        written += 1;
        assert!(written < 50_000, "no change hashed to a boundary");
    }
    written
}

/// A link between two nodes that can be cut, which is how a test partitions them (the transport
/// dies, as a dead socket does, and both hives end the session) and then
/// [`heal`](Self::heal)s them with a fresh connection.
struct Wire<'a> {
    a: &'a Node,
    b: &'a Node,
    up: Option<(Cuttable, Cuttable)>,
}

impl<'a> Wire<'a> {
    async fn open(a: &'a Node, b: &'a Node) -> Self {
        let mut wire = Self { a, b, up: None };
        wire.heal().await;
        wire
    }

    /// Cut the transport and wait until both ends have dropped the session.
    async fn cut(&mut self) {
        let (ours, theirs) = self.up.take().expect("the wire is up");
        ours.cut();
        theirs.cut();
        let (a, b) = (self.a.local_peer_id(), self.b.local_peer_id());
        let (node_a, node_b) = (self.a.node(), self.b.node());
        until("both hives end the session", async || {
            !node_a.has_session(b) && !node_b.has_session(a)
        })
        .await;
    }

    /// Connect the two again, over a new transport.
    async fn heal(&mut self) {
        assert!(self.up.is_none(), "the wire is down");
        let (ours, theirs) = Cuttable::pair();
        link_over(self.a, self.b, ours.clone(), theirs.clone()).await;
        self.up = Some((ours, theirs));
    }
}

/// The string at `key` of the node's copy of `doc` as it is now, without waiting for anything to
/// arrive: `None` if the node does not hold the document or the key is not there.
async fn peek(node: &Node, doc: DocumentId, key: &'static str) -> Option<String> {
    let handle = node.get_doc(&doc).await.unwrap();
    if !handle.is_held().await {
        return None;
    }
    handle
        .read(move |doc| {
            doc.get(ROOT, key)
                .expect("a read of a key")
                .map(|(value, _)| value.into_string().expect("a string value"))
        })
        .await
        .expect("a read")
}

/// Whether any byte `node`'s database stores holds `needle`: every column of every table, so
/// that a plaintext left in a commit, a fragment, a keyhive row or anywhere else is found. The
/// scan is of the values as SQLite stores them (text and blobs).
async fn stored_anywhere(node: &Node, needle: &[u8]) -> bool {
    use sqlite_rs::Sql;
    use sqlite_rs::SqlValue;

    let db = node.db();
    let tables = crate::sqlite::queries::user_table_names(&db)
        .await
        .expect("the database lists its tables");
    for name in tables {
        let rows = Sql::new("SELECT * FROM ")
            .ident(&name)
            .query(&db)
            .await
            .expect("the database reads a table");
        for row in rows.rows {
            for value in row.into_values() {
                let found = match value {
                    SqlValue::Text(text) => text
                        .as_bytes()
                        .windows(needle.len())
                        .any(|window| window == needle),
                    SqlValue::Blob(bytes) => {
                        bytes.windows(needle.len()).any(|window| window == needle)
                    }
                    SqlValue::Null | SqlValue::Integer(_) | SqlValue::Real(_) => false,
                };
                if found {
                    return true;
                }
            }
        }
    }
    false
}

/// The heads of `node`'s copy of `doc`, sorted, once it reads at all (a read of a document that is
/// not yet readable here waits for it).
async fn heads(node: &Node, doc: DocumentId) -> Vec<automerge::ChangeHash> {
    let handle = node.get_doc(&doc).await.unwrap();
    let mut heads = handle
        .read(|doc| doc.get_heads())
        .await
        .expect("the node reads its own copy");
    heads.sort();
    heads
}
