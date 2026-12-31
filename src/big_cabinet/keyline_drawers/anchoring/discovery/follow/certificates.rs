//! Independent, level-triggered certificate walk. Its output is leases and
//! dial reasons in memory, so each start pairs a fresh baseline with a new
//! snapshot instead of persisting a cursor past effects that died on exit.
use std::time::Duration;

use big_automata::kit::Instant;
use big_automata::kit::calls::Pool;
use big_automata::kit::walk::Batch;
use big_automata::kit::walk::CallId;
use big_automata::kit::walk::Command;
use big_automata::kit::walk::Config;
use big_automata::kit::walk::Done;
use big_automata::kit::walk::Page;
use big_automata::kit::walk::Start;
use big_automata::kit::walk::Walk;
use big_hive::certificates::Touched;

use super::*;

pub(super) async fn snapshot(hive: &Hive) -> Walk<Identifier> {
    let start = hive.certificates_after(0, 1).await.head;
    Walk::new(
        Start::At(start),
        Config {
            limit: NonZeroUsize::new(128).unwrap(),
            window: 1,
            max_jobs: 128,
            batch: Batch {
                max_jobs: 128,
                max_rows: 128,
            },
            min_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(30),
        },
    )
}

enum Outcome {
    Page(CallId, Page<Identifier>),
    Grants(
        Vec<(CallId, Identifier)>,
        BTreeMap<Identifier, Vec<Delegated>>,
    ),
}

// Combine the run commands from one flush into one Keyline read. A batch of
// related role changes should also trigger at most one reopen per drawer.
async fn execute(hive: &Hive, commands: Vec<Command<Identifier>>) -> Outcome {
    let mut jobs = Vec::new();
    for command in commands {
        match command {
            Command::Read { call, after, limit } => {
                // A one-page window never overlaps reading with the page's jobs.
                let page = hive.certificates_after(after, limit.get()).await;
                let through = page.through(limit.get());
                let jobs = page
                    .entries
                    .into_iter()
                    .filter_map(|entry| match entry.touched {
                        Touched::Delegation { subject, .. } => Some(subject),
                        Touched::Revocation { subject, .. } => subject,
                    })
                    .collect();
                return Outcome::Page(call, Page { through, jobs });
            }
            Command::Run { call, key, .. } => jobs.push((call, key)),
        }
    }
    let subjects = jobs.iter().map(|(_, key)| *key).collect::<Vec<_>>();
    Outcome::Grants(jobs, hive.delegations_about(&subjects).await)
}

impl Discovery {
    pub(super) async fn certificates(
        &mut self,
        drawers: &KeylineDrawers,
        walk: &mut Walk<Identifier>,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        let hive = drawers.hive();
        let head = hive.certificates_after(walk.durable(), 1).await.head;
        walk.head(head);
        let mut calls = Pool::default();
        while walk.durable() < head {
            let mut commands = Vec::new();
            walk.flush(Instant::now(), &mut commands);
            assert!(
                !commands.is_empty(),
                "a one-page walk owes a read or its jobs"
            );
            calls.extend([execute(hive, commands)]);
            match calls.next().await {
                Outcome::Page(call, page) => walk.page(call, page),
                Outcome::Grants(jobs, mut grants) => {
                    for (call, _) in jobs {
                        walk.job_done(
                            call,
                            Done {
                                rows: 1,
                                more: false,
                            },
                        );
                    }
                    while let Some(batch) = walk.next_batch() {
                        let subjects = batch
                            .jobs
                            .iter()
                            .map(|job| (job.key, grants.remove(&job.key).unwrap()))
                            .collect();
                        self.changed(drawers, subjects, dirty).await?;
                        self.settle(drawers, std::mem::take(dirty)).await?;
                        walk.settled(batch);
                    }
                }
            }
        }
        Ok(())
    }

    async fn changed(
        &mut self,
        drawers: &KeylineDrawers,
        grants: BTreeMap<Identifier, Vec<Delegated>>,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        let mut roles: Drawers = grants
            .keys()
            .filter_map(|key| self.roles.get(key))
            .flatten()
            .copied()
            .collect();
        for edge in grants.values().flatten() {
            roles.extend(
                self.roles
                    .get(&edge.audience)
                    .into_iter()
                    .flatten()
                    .filter(|id| {
                        !self.views.contains_key(id) && id.to_bytes() == edge.audience.to_bytes()
                    }),
            );
        }
        for id in roles {
            self.refresh(drawers, id, dirty).await?;
        }
        let mut changed = BTreeMap::<DrawerId, BTreeSet<DocId>>::new();
        for (subject, edges) in grants {
            // A device added or revoked on a proxy moves all its offers. Keep
            // watching invalid offers too: its proof can arrive after the data.
            if let Some(docs) = self.proxies.get(&subject) {
                for (id, doc) in docs {
                    changed.entry(*id).or_default().insert(doc.clone());
                }
            }
            let doc = crate::hive::doc_id(DocumentId::from(subject));
            let mut affected = self.docs.get(&doc).cloned().unwrap_or_default();
            for edge in &edges {
                if let Some(ids) = self.roles.get(&edge.audience) {
                    affected.extend(ids.iter().filter(|id| {
                        self.views
                            .get(id)
                            .is_some_and(|v| v.scope.shared == edge.audience)
                    }));
                }
            }
            if affected.is_empty() {
                continue;
            }
            for id in affected {
                if self.supply(drawers, id, &doc, &edges).await {
                    changed.entry(id).or_default().insert(doc.clone());
                } else {
                    dirty.entry(id).or_default();
                }
            }
            // The address value needn't change when its authority does.
            self.references(drawers, DatumRefQuery::TargetDoc(doc), dirty)
                .await?;
        }
        for (id, mut docs) in changed {
            docs.retain(|doc| self.views[&id].supplies.contains_key(doc));
            self.candidates(drawers, id, docs, dirty).await?;
        }
        Ok(())
    }
}
