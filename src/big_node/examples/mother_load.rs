#![recursion_limit = "256"]
//! Rough load figures for a mother node (a node with `accept_anchoring`), measured between two
//! real devices that only ever meet through it.
//!
//! ```text
//! mother_load <mother> latency <edits>             one note edited over and over
//! mother_load <mother> burst <drawers> <notes>     drawers of so many notes, pushed then pulled at once
//! mother_load <mother> fleet <drawers> <at once> <seconds>
//!                                                  set up some at once, all edited every second, then a restart
//! mother_load <mother> quota                       one drawer over its limit beside a healthy one
//! ```
//!
//! `<mother>` is `spawn`, which runs a mother in a child process over loopback, or the ticket of a
//! running one, dialed over the network (its restart and its holdings can't be observed, so those
//! figures are left out). `MOTHER_WRAP` prefixes the child's command, such as `taskset -c 0-3`.
//!
//! The devices share this process, so one clock times an edit from the start of the write on one
//! to its arrival in the other's datum index, which is when an app can read it. The participants
//! join by a hosted invite, exactly as two strangers would, and never hold each other's address:
//! [`Load::only_through_mother`] fails the run if they connect directly.

#![expect(
    clippy::disallowed_methods,
    clippy::print_stdout,
    reason = "two processes talk over stdin and stdout, on multi-thread runtimes with nothing else to do meanwhile"
)]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::io::BufRead as _;
use std::io::Write as _;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use big_cabinet::SchemaRegistration;
use big_cabinet::SchemaRegistrationGroup;
use big_cabinet::SchemaRepo;
use big_cabinet::index::DatumMembership;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::NodeTicket as NodeTicketDatum;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::doc::WriteReceipt;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::invite::KnownInviteNoticeTier;
use big_cabinet_core::invite::encode_b64url;
use big_node::BigNode;
use big_node::Bindings;
use big_node::Config;
use big_node::StopToken;
use big_node_core::peers::Direction;
use big_node_core::peers::NodeTicket;
use big_node_core::peers::PeersConfig;
use big_node_core::peers::parse_ticket;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStore;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use futures::StreamExt;
use secret_utils_rs::SecretStore;
use serde_json::json;
use service_utils_rs::RequestContext;
use sqlite_rs::SqliteRuntime;
use utils_rs::prelude::Timestamp;

const NOTE: &str = "org.example.note";
/// A note's text: about a paragraph.
const NOTE_BYTES: usize = 1024;
/// Nothing new for this long is reported as a stall instead of waited out.
const STALL: Duration = Duration::from_secs(90);
/// Device pairs the drawers of a fleet are spread over.
const PAIRS: usize = 4;
const HOUR_MS: i64 = 3_600_000;

fn key() -> DatumKey {
    format!("{NOTE}/main").parse().unwrap()
}

fn text(label: &str) -> serde_json::Value {
    json!({"$type": NOTE, "value": format!("{label} {}", "x".repeat(NOTE_BYTES))})
}

async fn boot(
    runtime: &SqliteRuntime,
    home: &Path,
    seed: [u8; 32],
    secrets: &Arc<SecretStore>,
    peers: PeersConfig,
) -> (BigNode, StopToken) {
    let bindings = Bindings::in_directory(runtime, home).await.unwrap();
    let schemas = SchemaRepo::open([SchemaRegistrationGroup::new(
        None,
        [SchemaRegistration::new(
            NOTE,
            json!({"lexicon": 1, "id": NOTE, "defs": {"main": {
                "type": "record", "key": "tid", "record": {
                    "type": "object",
                    "required": ["value"],
                    "properties": {"value": {"type": "string"}}
                }
            }}}),
        )],
        Vec::new(),
    )])
    .unwrap();
    BigNode::boot(Config {
        identity_seed: seed,
        hive: Default::default(),
        sql: bindings.sql,
        schemas: Arc::new(schemas),
        secrets: Arc::clone(secrets),
        index_concurrency: NonZeroUsize::new(2).unwrap(),
        blob_storage: bindings.blobs,
        listeners: Default::default(),
        peers: Some(peers),
        allow_slot_takeover: false,
        allow_host_loopback: false,
        upload_hold_grace: None,
    })
    .await
    .unwrap()
}

async fn secrets() -> Arc<SecretStore> {
    let keyring = keyring_core::mock::Store::new().unwrap() as Arc<keyring_core::CredentialStore>;
    Arc::new(SecretStore::boot_with_store(keyring).await.unwrap())
}

/// The child process: a mother that prints its ticket, then answers one line per command.
async fn mother(home: &Path) {
    let runtime = SqliteRuntime::new(Default::default());
    let secrets = secrets().await;
    let port = std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let start = async || {
        let peers = PeersConfig {
            accept_anchoring: true,
            loopback_only: true,
            listen_port: Some(port),
            ..Default::default()
        };
        boot(&runtime, home, [0x5a; 32], &secrets, peers).await
    };
    let (mut node, mut stop) = start().await;
    println!("{}", node.core.peers.as_ref().unwrap().ticket());
    let mut lines = std::io::stdin().lock().lines();
    while let Some(line) = tokio::task::block_in_place(|| lines.next()) {
        let line = line.unwrap();
        let mut words = line.split_whitespace();
        match words.next().unwrap() {
            // How many of the named documents have history here.
            "held" => {
                let mut held = 0;
                for doc in words {
                    let id = big_cabinet::hive::document_id(&doc.parse().unwrap()).unwrap();
                    let heads = node.core.hive.tree_heads(&id).await;
                    held += usize::from(heads.is_some_and(|heads| !heads.is_empty()));
                }
                println!("{held}");
            }
            "restart" => {
                drop(node);
                stop.stop().await.unwrap();
                (node, stop) = start().await;
                println!("up");
            }
            other => panic!("unknown command {other}"),
        }
    }
    drop(node);
    stop.stop().await.unwrap();
}

struct Child {
    process: std::process::Child,
    pipes: Mutex<(
        std::process::ChildStdin,
        std::io::Lines<std::io::BufReader<std::process::ChildStdout>>,
    )>,
    home: std::path::PathBuf,
}

impl Child {
    fn spawn(home: &Path) -> (Self, NodeTicket) {
        let wrap = std::env::var("MOTHER_WRAP").unwrap_or_default();
        let mut words = wrap.split_whitespace().map(std::ffi::OsString::from);
        let exe = std::env::current_exe().unwrap().into_os_string();
        let mut command = match words.next() {
            Some(program) => {
                let mut command = std::process::Command::new(program);
                command.args(words).arg(exe);
                command
            }
            None => std::process::Command::new(exe),
        };
        let mut process = command
            .arg("mother")
            .arg(home)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = std::io::BufReader::new(process.stdout.take().unwrap()).lines();
        let ticket = parse_ticket(&lines.next().unwrap().unwrap()).unwrap();
        let pipes = Mutex::new((process.stdin.take().unwrap(), lines));
        let home = home.to_owned();
        (
            Self {
                process,
                pipes,
                home,
            },
            ticket,
        )
    }

    fn ask(&self, line: &str) -> String {
        tokio::task::block_in_place(|| {
            let mut pipes = self.pipes.lock().unwrap();
            writeln!(pipes.0, "{line}").unwrap();
            pipes.1.next().unwrap().unwrap()
        })
    }

    fn usage(&self, label: &str) {
        let pid = self.process.id();
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        let memory = |field: &str| {
            let line = status.lines().find(|line| line.starts_with(field)).unwrap();
            line.split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u64>()
                .unwrap()
                / 1024
        };
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
        // utime and stime, in 10 ms ticks, counted from after the parenthesized name.
        let ticks: u64 = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .skip(11)
            .take(2)
            .map(|field| field.parse::<u64>().unwrap())
            .sum();
        println!(
            "MOTHER {label}: rss {} MB, peak {} MB, cpu {:.1} s, disk {} MB",
            memory("VmRSS:"),
            memory("VmHWM:"),
            ticks as f64 / 100.0,
            disk(&self.home) / (1 << 20),
        );
    }
}

fn disk(path: &Path) -> u64 {
    std::fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                disk(&entry.path())
            } else {
                meta.len()
            }
        })
        .sum()
}

/// When each state of each note reached a device's datum index.
#[derive(Default)]
struct Arrivals {
    /// By document, then by its heads.
    seen: Mutex<HashMap<DocId, HashMap<String, Instant>>>,
    moved: tokio::sync::Notify,
}

struct Device {
    node: BigNode,
    arrivals: Arc<Arrivals>,
}

impl Device {
    async fn boot(load: &Load, index: usize) -> Self {
        let peers = PeersConfig {
            loopback_only: load.child.is_some(),
            ..Default::default()
        };
        let home = load.scratch.path().join(format!("device-{index}"));
        let seed = rand::random();
        let (node, stop) = boot(&load.runtime, &home, seed, &secrets().await, peers).await;
        // The devices live until the process exits.
        std::mem::forget(stop);
        let arrivals = Arc::new(Arrivals::default());
        let sink = Arc::clone(&arrivals);
        let indexes = Arc::clone(&node.core.indexes);
        tokio::spawn(async move {
            let mut reader = indexes
                .datum_set
                .open(key().tag().clone(), 0)
                .await
                .unwrap();
            loop {
                let page = reader.next(RevisionReadLimits::default()).await.unwrap();
                let RevisionRead::Entries { entries, .. } = page else {
                    continue;
                };
                let now = Instant::now();
                let mut seen = sink.seen.lock().unwrap();
                for entry in entries {
                    if let Some(DatumMembership::Present { doc_heads, .. }) = entry.value {
                        seen.entry(entry.key.doc_id)
                            .or_default()
                            .entry(format!("{doc_heads:?}"))
                            .or_insert(now);
                    }
                }
                drop(seen);
                sink.moved.notify_waiters();
            }
        });
        Self { node, arrivals }
    }

    async fn capability(&self, scope: DocScope) -> CapId {
        self.node
            .core
            .docs
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(self.node.core.drawers_actor.capability).metadata(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .unwrap()
            .capability_id
    }

    /// Waits until this exact state has arrived, or `None` after [`STALL`].
    async fn arrival(&self, receipt: &WriteReceipt) -> Option<Instant> {
        let heads = format!("{:?}", receipt.heads);
        let wait = async {
            loop {
                let mut moved = std::pin::pin!(self.arrivals.moved.notified());
                moved.as_mut().enable();
                let at = self
                    .arrivals
                    .seen
                    .lock()
                    .unwrap()
                    .get(&receipt.doc_id)
                    .and_then(|states| states.get(&heads).copied());
                if let Some(at) = at {
                    return at;
                }
                moved.await;
            }
        };
        tokio::time::timeout(STALL, wait).await.ok()
    }

    fn arrived(&self, docs: &[WriteReceipt]) -> usize {
        let seen = self.arrivals.seen.lock().unwrap();
        docs.iter()
            .filter(|doc| seen.contains_key(&doc.doc_id))
            .count()
    }

    /// The note's text as an app on this device reads it.
    async fn read(&self, doc: &DocId) -> String {
        let capability = self
            .capability(DocScope {
                read: DocScope::read_all([doc.clone()]),
                ..DocScope::default()
            })
            .await;
        let read = self
            .node
            .core
            .docs
            .client
            .call(
                RequestContext::root(),
                ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: None,
                    optimistic: false,
                },
            )
            .await
            .unwrap();
        match &read.datums[&key()] {
            DatumRead::Accepted { value, .. } => value["value"].as_str().unwrap().to_owned(),
            other => panic!("the note is not settled: {other:?}"),
        }
    }
}

macro_rules! drawers {
    ($device:expr, $request:expr) => {{
        let core = &$device.node.core;
        core.drawers
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(core.authority.root).metadata(),
                $request,
            )
            .await
            .unwrap()
    }};
}

/// A drawer `alice` founded and writes, and the capability she writes it with.
struct Drawer {
    alice: Arc<Device>,
    bob: Arc<Device>,
    reference: DrawerRef,
    create: CapId,
}

struct Load {
    child: Option<Child>,
    ticket: NodeTicket,
    runtime: SqliteRuntime,
    scratch: tempfile::TempDir,
    commands: AtomicU64,
}

impl Load {
    fn start(mother: &str) -> Self {
        let scratch = tempfile::tempdir().unwrap();
        let (child, ticket) = if mother == "spawn" {
            let (child, ticket) = Child::spawn(&scratch.path().join("mother"));
            (Some(child), ticket)
        } else {
            (None, parse_ticket(mother).unwrap())
        };
        Self {
            child,
            ticket,
            runtime: SqliteRuntime::new(Default::default()),
            scratch,
            commands: AtomicU64::new(0),
        }
    }

    /// Ends the process with the devices still running: stopping them one by one measures
    /// nothing.
    fn end(self) -> ! {
        if let Some(mut child) = self.child {
            child.process.kill().unwrap();
            child.process.wait().unwrap();
        }
        self.scratch.close().unwrap();
        std::process::exit(0)
    }

    fn usage(&self, label: &str) {
        if let Some(child) = &self.child {
            child.usage(label);
        }
    }

    fn command(&self) -> CommandId {
        let ordinal = self.commands.fetch_add(1, Ordering::Relaxed);
        CommandId::try_from(format!("load-{ordinal}")).unwrap()
    }

    async fn pairs(&self, count: usize) -> Vec<(Arc<Device>, Arc<Device>)> {
        let mut pairs = Vec::new();
        for index in 0..count {
            pairs.push((
                Arc::new(Device::boot(self, index * 2).await),
                Arc::new(Device::boot(self, index * 2 + 1).await),
            ));
        }
        pairs
    }

    async fn drawer(&self, (alice, bob): &(Arc<Device>, Arc<Device>)) -> Drawer {
        let reference: DrawerRef = drawers!(
            alice,
            CreateDrawer {
                command: self.command(),
                capability: None,
                accepts: None,
            }
        );
        let create = alice
            .capability(DocScope {
                create: BTreeSet::from([format!("drawer {}", reference.drawer)]),
                ..DocScope::default()
            })
            .await;
        Drawer {
            alice: Arc::clone(alice),
            bob: Arc::clone(bob),
            reference,
            create,
        }
    }

    /// Alice asks the mother to host the drawer, and the mother accepts.
    async fn anchor(&self, drawer: &Drawer, limits: Limits) {
        let core = &drawer.alice.node.core;
        let introducer = core.realm_card(drawer.reference.drawer).await.unwrap();
        let request = RequestAnchoring {
            request: rand::random(),
            reference: drawer.reference.clone(),
            introducer: introducer.id().to_bytes(),
            expires_at_ms: Timestamp::now().as_millisecond() + 6 * HOUR_MS,
            limits,
        };
        let id = request.request;
        core.request_anchoring(self.ticket.clone(), request)
            .await
            .unwrap();
        core.wait_anchored(self.ticket.card.id().to_bytes(), id)
            .await
            .unwrap();
    }

    /// Bob joins by a hosted invite link, which Alice admits him from.
    async fn invite(&self, drawer: &Drawer) -> Join {
        let mut join = Join::default();
        let mut mark = Instant::now();
        let mut step = |label| {
            join.0.push((label, mark.elapsed()));
            mark = Instant::now();
        };
        let address = big_cabinet_core::dnode::DnodeAddress::iroh(
            iroh_tickets::endpoint::EndpointTicket::from(self.ticket.addr.clone()).to_string(),
        )
        .unwrap();
        let expires = Timestamp::now().as_millisecond() + HOUR_MS;
        let issued = drawers!(
            drawer.alice,
            IssueInvite {
                capability: None,
                drawer: drawer.reference.clone(),
                host: Some(NodeTicketDatum {
                    contact_card: encode_b64url(&self.ticket.card.to_bytes()),
                    addresses: vec![address.to_string()],
                    extra: Default::default(),
                }),
                grant_role: KnownInviteGrantRole::MemberEdit,
                notice: InviteNotice {
                    tier: KnownInviteNoticeTier::Detailed.into(),
                    title: Some("Load".into()),
                    summary: None,
                    extra: Default::default(),
                },
                expires_at: Some(Timestamp::from_millisecond(expires).unwrap()),
                base_url: None,
            }
        );
        step("issue");
        // The link is live once the mother holds the invite; opening it sooner waits, then fails.
        let mut attempts = 0;
        loop {
            attempts += 1;
            let core = &drawer.bob.node.core;
            let opened = core
                .drawers
                .client
                .call_with(
                    RequestContext::root(),
                    Authorization::identity(core.authority.root).metadata(),
                    OpenInvite {
                        capability: None,
                        invite_link: issued.invite_link.clone(),
                    },
                )
                .await;
            match opened {
                Ok(_) => break,
                Err(error) => assert!(attempts < 5, "the invite never opened: {error:?}"),
            }
        }
        step("open");
        let bid = drawers!(
            drawer.bob,
            SubmitInviteBid {
                capability: None,
                invite_link: issued.invite_link.clone(),
                display_name: Some("Bob".into()),
                identity: None,
            }
        );
        step("bid");
        loop {
            let listed = drawers!(
                drawer.alice,
                ListInvites {
                    capability: None,
                    drawer: drawer.reference.clone(),
                }
            );
            let pending = |view: &big_cabinet_core::drawer::service::InviteView| {
                view.pending_bids.iter().any(|b| b.bid_doc == bid.bid_doc)
            };
            if listed.invites.iter().any(pending) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        step("bid arrives");
        drawers!(
            drawer.alice,
            ManageInvite {
                capability: None,
                drawer: drawer.reference.clone(),
                action: InviteAction::AdmitBid {
                    invite_drawer: issued.invite_drawer.drawer,
                    invite_realm: bid.invite_realm.drawer,
                    grant_role: None,
                },
            }
        );
        step("admit");
        let held = async || {
            let drawers = &drawer.bob.node.core.drawers.drawers;
            let held = drawers.held_drawers().await.unwrap();
            held.iter().any(|d| d.drawer == drawer.reference.drawer)
        };
        while !held().await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        step("collect");
        join
    }

    async fn create(&self, drawer: &Drawer, label: &str) -> WriteReceipt {
        drawer
            .alice
            .node
            .core
            .docs
            .client
            .call(
                RequestContext::root(),
                CreateDoc {
                    capability: drawer.create,
                    command: self.command(),
                    placement: format!("drawer {}", drawer.reference.drawer),
                    datums: BTreeMap::from([(key(), text(label))]),
                },
            )
            .await
            .unwrap()
    }

    /// Creates `count` notes, eight at a time.
    async fn fill(&self, drawer: &Drawer, count: usize) -> Vec<WriteReceipt> {
        futures::stream::iter(0..count)
            .map(|n| async move { self.create(drawer, &format!("note {n}")).await })
            .buffer_unordered(8)
            .collect()
            .await
    }

    async fn edit(&self, drawer: &Drawer, write: CapId, doc: &DocId, label: &str) -> WriteReceipt {
        drawer
            .alice
            .node
            .core
            .docs
            .client
            .call(
                RequestContext::root(),
                WriteDatums {
                    capability: write,
                    command: Some(self.command()),
                    drawer: drawer.reference.drawer,
                    doc_id: doc.clone(),
                    mode: WriteMode::AtCurrent,
                    set: BTreeMap::from([(key(), text(label))]),
                    remove: BTreeSet::new(),
                },
            )
            .await
            .unwrap()
    }

    /// Alice edits one note until `until`, an edit starting no sooner than `every` after the last
    /// one and only once Bob has it. Then Bob's copy must read as the last edit.
    async fn edits(&self, drawer: &Drawer, every: Duration, count: usize, until: Instant) -> Edits {
        let note = self.create(drawer, "first").await;
        let mut edits = Edits::default();
        if drawer.bob.arrival(&note).await.is_none() {
            edits.lost += 1;
            return edits;
        }
        let write = drawer
            .alice
            .capability(DocScope {
                write: BTreeMap::from([(note.doc_id.clone(), DatumKinds::All)]),
                ..DocScope::default()
            })
            .await;
        for n in 0..count {
            let start = Instant::now();
            if start >= until {
                break;
            }
            let label = format!("edit {n}");
            let receipt = self.edit(drawer, write, &note.doc_id, &label).await;
            let written = start.elapsed();
            let Some(at) = drawer.bob.arrival(&receipt).await else {
                edits.lost += 1;
                break;
            };
            edits.writes.push(written);
            edits.arrivals.push(at - start);
            edits.at.push(at);
            if !drawer
                .bob
                .read(&note.doc_id)
                .await
                .starts_with(&format!("{label} "))
            {
                edits.lost += 1;
            }
            tokio::time::sleep_until((start + every).into()).await;
        }
        edits
    }

    /// The mother never dials, so an incoming session on a device could only be the other device.
    fn only_through_mother(&self, drawer: &Drawer) {
        for device in [&drawer.alice, &drawer.bob] {
            let pairs = device.node.core.peers.as_ref().unwrap().live_pairs();
            let pairs = pairs.borrow();
            assert!(!pairs.is_empty(), "a device lost the mother");
            assert!(
                pairs.values().all(|(d, _)| *d == Direction::Outgoing),
                "the devices are connected directly"
            );
        }
    }

    async fn latency(&self, count: usize) {
        let pairs = self.pairs(1).await;
        let started = Instant::now();
        let drawer = self.drawer(&pairs[0]).await;
        self.anchor(&drawer, WIDE).await;
        println!("ANCHOR a new drawer: {:.1?}", started.elapsed());
        let started = Instant::now();
        let join = self.invite(&drawer).await;
        println!("JOIN by invite link: {:.1?}", started.elapsed());
        Join::report(&[join], "of joining");
        let far = Instant::now() + Duration::from_secs(3600);
        let edits = self.edits(&drawer, Duration::ZERO, count, far).await;
        edits.report("one device to the other");
        self.only_through_mother(&drawer);
        self.usage("after latency");
    }

    async fn burst(&self, drawers: usize, each: usize) {
        let count = drawers * each;
        let pairs = &self.pairs(PAIRS.min(drawers)).await;
        let started = Instant::now();
        let filled: Vec<(Drawer, Vec<WriteReceipt>)> = futures::stream::iter(0..drawers)
            .map(|n| async move {
                let drawer = self.drawer(&pairs[n % pairs.len()]).await;
                let docs = self.fill(&drawer, each).await;
                (drawer, docs)
            })
            .buffer_unordered(8)
            .collect()
            .await;
        rate("WRITE offline", count, started.elapsed());

        let started = Instant::now();
        let anchored = filled.iter().map(|(drawer, _)| self.anchor(drawer, WIDE));
        futures::future::join_all(anchored).await;
        println!("ANCHOR {drawers} drawers: {:.1?}", started.elapsed());
        if let Some(child) = &self.child {
            let names: Vec<_> = filled
                .iter()
                .flat_map(|(_, docs)| docs.iter().map(|doc| doc.doc_id.to_string()))
                .collect();
            let ask = format!("held {}", names.join(" "));
            progress("PUSH to the mother", count, started, || {
                child.ask(&ask).parse().unwrap()
            })
            .await;
            child.usage("after the push");
        }

        let started = Instant::now();
        let joining = filled.iter().map(|(drawer, _)| self.invite(drawer));
        let joins = futures::future::join_all(joining).await;
        println!("JOIN {drawers} drawers: {:.1?}", started.elapsed());
        Join::report(&joins, "of joining, median");
        progress("PULL by the other devices", count, started, || {
            filled
                .iter()
                .map(|(drawer, docs)| drawer.bob.arrived(docs))
                .sum()
        })
        .await;
        // What a full drawer does to the next edit.
        let far = Instant::now() + Duration::from_secs(3600);
        let edits = self.edits(&filled[0].0, Duration::ZERO, 20, far).await;
        edits.report(&format!("in a drawer of {each}"));
        for (drawer, _) in &filled {
            self.only_through_mother(drawer);
        }
        self.usage("after the pull");
    }

    async fn fleet(&self, count: usize, at_once: usize, seconds: u64) {
        let pairs = self.pairs(PAIRS.min(count)).await;
        self.usage("before any drawer");
        let started = Instant::now();
        let limits = Limits {
            bytes: 1 << 20,
            objects: 64,
            concurrent: 1,
        };
        let pairs = &pairs;
        let (drawers, joins): (Vec<Drawer>, Vec<Join>) = futures::stream::iter(0..count)
            .map(|n| async move {
                let drawer = self.drawer(&pairs[n % pairs.len()]).await;
                self.anchor(&drawer, limits).await;
                let join = self.invite(&drawer).await;
                println!("{:.0?} drawer {n}: {}", started.elapsed(), join.steps());
                (drawer, join)
            })
            .buffer_unordered(at_once)
            .collect()
            .await;
        rate("OPEN shared drawers", count, started.elapsed());
        Join::report(&joins, "of joining, median");
        self.usage(&format!("with {count} drawers"));

        let second = Duration::from_secs(1);
        let run = async |seconds: u64| {
            let until = Instant::now() + Duration::from_secs(seconds);
            let runs = drawers
                .iter()
                .map(|drawer| self.edits(drawer, second, usize::MAX, until));
            futures::future::join_all(runs).await
        };
        let total = Edits::sum(run(seconds).await);
        total.report(&format!("{count} drawers at once"));
        println!(
            "RATE {:.0} edits/s delivered",
            total.arrivals.len() as f64 / seconds as f64
        );
        self.usage("after the edits");

        if let Some(child) = &self.child {
            let restart = async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let down = Instant::now();
                assert_eq!(child.ask("restart"), "up");
                (down, Instant::now())
            };
            let (runs, (down, up)) = tokio::join!(run(seconds.max(60)), restart);
            let mut back: Vec<_> = runs
                .iter()
                .filter_map(|edits| edits.at.iter().find(|at| **at > up))
                .map(|at| *at - up)
                .collect();
            back.sort_unstable();
            println!("RESTART the mother was down {:.1?}", up - down);
            println!(
                "RECOVER {}/{count} drawers, median {:.1?}, last {:.1?} after it was up",
                back.len(),
                at(&back, 50),
                at(&back, 100)
            );
            Edits::sum(runs).report("across the restart");
            self.usage("after the restart");
        }
        drawers
            .iter()
            .for_each(|drawer| self.only_through_mother(drawer));
    }

    async fn quota(&self) {
        let pairs = self.pairs(2).await;
        let (small, healthy) = (self.drawer(&pairs[0]).await, self.drawer(&pairs[1]).await);
        let limits = Limits {
            bytes: 1 << 20,
            objects: 32,
            concurrent: 1,
        };
        self.anchor(&small, limits).await;
        self.anchor(&healthy, limits).await;
        self.invite(&small).await;
        self.invite(&healthy).await;
        let far = Instant::now() + Duration::from_secs(3600);
        let before = self.edits(&healthy, Duration::ZERO, 50, far).await;
        before.report("neighbour before");
        let docs = self.fill(&small, 200).await;
        let during = self.edits(&healthy, Duration::ZERO, 50, far).await;
        during.report("neighbour while the other is over");
        println!(
            "QUOTA limit 32 objects, wrote {}, the other device got {}",
            docs.len(),
            small.bob.arrived(&docs)
        );
    }
}

/// How long each step of joining by invite link took, in order.
#[derive(Default)]
struct Join(Vec<(&'static str, Duration)>);

impl Join {
    fn steps(&self) -> String {
        let steps = self
            .0
            .iter()
            .map(|(step, took)| format!("{step} {took:.1?}"));
        steps.collect::<Vec<_>>().join(", ")
    }

    /// The median of each step over several joins.
    fn report(joins: &[Self], label: &str) {
        let steps = joins[0].0.iter().enumerate().map(|(n, (step, _))| {
            let mut took: Vec<_> = joins.iter().map(|join| join.0[n].1).collect();
            took.sort_unstable();
            format!("{step} {:.1?}", at(&took, 50))
        });
        println!("STEPS {label}: {}", steps.collect::<Vec<_>>().join(", "));
    }
}

const WIDE: Limits = Limits {
    bytes: 128 << 20,
    objects: 100_000,
    concurrent: 16,
};

#[derive(Default)]
struct Edits {
    writes: Vec<Duration>,
    arrivals: Vec<Duration>,
    at: Vec<Instant>,
    lost: usize,
}

impl Edits {
    fn sum(runs: Vec<Self>) -> Self {
        runs.into_iter().fold(Self::default(), |mut sum, run| {
            sum.writes.extend(run.writes);
            sum.arrivals.extend(run.arrivals);
            sum.lost += run.lost;
            sum
        })
    }

    fn report(&self, label: &str) {
        let (mut writes, mut arrivals) = (self.writes.clone(), self.arrivals.clone());
        writes.sort_unstable();
        arrivals.sort_unstable();
        println!(
            "LATENCY {label}: p50 {:.0?} p95 {:.0?} max {:.0?} ({} edits, {} lost; the local write is p50 {:.0?})",
            at(&arrivals, 50),
            at(&arrivals, 95),
            at(&arrivals, 100),
            arrivals.len(),
            self.lost,
            at(&writes, 50),
        );
    }
}

fn at(sorted: &[Duration], percent: usize) -> Duration {
    let last = sorted.len().saturating_sub(1);
    sorted
        .get(last * percent / 100)
        .copied()
        .unwrap_or_default()
}

fn rate(label: &str, count: usize, took: Duration) {
    let per = count as f64 / took.as_secs_f64();
    println!("{label}: {count} in {took:.1?}, {per:.1}/s");
}

/// Reports when `done` reaches `count`, or how far it got once it stops moving.
async fn progress(label: &str, count: usize, started: Instant, done: impl Fn() -> usize) {
    let (mut best, mut moved) = (0, Instant::now());
    loop {
        let now = done();
        if now == count {
            return rate(label, count, started.elapsed());
        }
        if now > best {
            (best, moved) = (now, Instant::now());
        } else if moved.elapsed() > STALL {
            println!(
                "{label}: STALLED at {best} of {count} after {:.1?}",
                moved - started
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::main]
async fn main() {
    utils_rs::tracing::setup_tracing_at("error").unwrap();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let number = |text: &str| text.parse::<usize>().expect("a number");
    match args[..] {
        ["mother", home] => mother(Path::new(home)).await,
        [host, ref scenario @ ..] => {
            let load = Load::start(host);
            match *scenario {
                ["latency", edits] => load.latency(number(edits)).await,
                ["burst", drawers, notes] => load.burst(number(drawers), number(notes)).await,
                ["fleet", drawers, at_once, seconds] => {
                    load.fleet(number(drawers), number(at_once), number(seconds) as u64)
                        .await;
                }
                ["quota"] => load.quota().await,
                _ => panic!("unknown scenario {scenario:?}"),
            }
            load.end();
        }
        _ => panic!("usage: mother_load <spawn|ticket> latency|burst|fleet|quota ..."),
    }
}
