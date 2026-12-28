use std::collections::VecDeque;

use super::*;
use crate::live_revision_watch::LiveRevisionWatch;

#[derive(Debug, thiserror::Error)]
#[error("script exhausted")]
struct ScriptError;

struct ScriptedStore {
    reads: VecDeque<RevisionRead<u64, u64>>,
}

struct ScriptedReader {
    reads: VecDeque<RevisionRead<u64, u64>>,
}

#[async_trait]
impl RevisionedStoreReader<u64, u64, ScriptError> for ScriptedReader {
    async fn next(
        &mut self,
        _limits: RevisionReadLimits,
    ) -> Result<RevisionRead<u64, u64>, ScriptError> {
        self.reads.pop_front().ok_or(ScriptError)
    }
}

#[async_trait]
impl RevisionedStore for ScriptedStore {
    type Revision = u64;
    type Entry = u64;
    type Selector = ();
    type Error = ScriptError;
    type Reader<'a>
        = ScriptedReader
    where
        Self: 'a;

    async fn latest_revision(&self) -> Result<Self::Revision, Self::Error> {
        Ok(0)
    }

    async fn open<'a>(
        &'a self,
        (): Self::Selector,
        _after: u64,
    ) -> Result<Self::Reader<'a>, Self::Error> {
        Ok(ScriptedReader {
            reads: self.reads.clone(),
        })
    }
}

#[test]
fn preserves_atomic_batches_empty_progress_and_live_tail() {
    futures::executor::block_on(async {
        let store = ScriptedStore {
            reads: VecDeque::from([
                RevisionRead::Entries {
                    revision: 3,
                    entries: vec![1, 2],
                },
                RevisionRead::Entries {
                    revision: 4,
                    entries: Vec::new(),
                },
                RevisionRead::ReplayComplete { through: 4 },
                RevisionRead::Entries {
                    revision: 5,
                    entries: vec![3],
                },
            ]),
        };
        let mut reader = store.open((), 0).await.unwrap();
        assert_eq!(
            reader
                .next(RevisionReadLimits {
                    max_entries: NonZeroUsize::new(1).expect("literal is non-zero"),
                })
                .await
                .unwrap(),
            RevisionRead::Entries {
                revision: 3,
                entries: vec![1, 2]
            }
        );
        assert_eq!(
            reader.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::Entries {
                revision: 4,
                entries: Vec::new()
            }
        );
        assert_eq!(
            reader.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::ReplayComplete { through: 4 }
        );
        assert_eq!(
            reader.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::Entries {
                revision: 5,
                entries: vec![3]
            }
        );
    });
}

#[test]
fn live_watch_hides_initial_replay_boundary() {
    futures::executor::block_on(async {
        let store = ScriptedStore {
            reads: VecDeque::from([
                RevisionRead::Entries {
                    revision: 2,
                    entries: vec![7],
                },
                RevisionRead::ReplayComplete { through: 2 },
                RevisionRead::Entries {
                    revision: 3,
                    entries: vec![8],
                },
            ]),
        };
        let store_ref = &store;
        let mut watch =
            LiveRevisionWatch::open(
                &store,
                |after| async move { store_ref.open((), after).await },
            )
            .await
            .unwrap();
        assert_eq!(
            watch.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::Entries {
                revision: 2,
                entries: vec![7]
            }
        );
        assert_eq!(
            watch.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::Entries {
                revision: 3,
                entries: vec![8]
            }
        );
    });
}

struct FrontierScriptReader {
    reads: VecDeque<crate::keyed_frontier::FrontierRead<u64, u64>>,
}

#[async_trait]
impl crate::keyed_frontier::KeyedFrontierReader<u64, u64> for FrontierScriptReader {
    async fn next(
        &mut self,
        _limits: crate::keyed_frontier::FrontierReadLimits,
    ) -> Result<crate::keyed_frontier::FrontierRead<u64, u64>, KeyedFrontierError> {
        self.reads.pop_front().ok_or_else(|| {
            KeyedFrontierError::Backend(Box::new(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "script exhausted",
            )))
        })
    }
}

#[test]
fn keyed_adapter_groups_entries_and_preserves_progress() {
    futures::executor::block_on(async {
        let mut reader = KeyedFrontierRevisionReader {
            inner: Box::new(FrontierScriptReader {
                reads: VecDeque::from([
                    crate::keyed_frontier::FrontierRead::Entries {
                        entries: vec![
                            FrontierEntry {
                                key: 1,
                                revision: 3,
                                value: Some(10),
                            },
                            FrontierEntry {
                                key: 2,
                                revision: 3,
                                value: Some(20),
                            },
                        ],
                        through: 3,
                    },
                    crate::keyed_frontier::FrontierRead::Entries {
                        entries: vec![FrontierEntry {
                            key: 3,
                            revision: 4,
                            value: Some(30),
                        }],
                        through: 5,
                    },
                    crate::keyed_frontier::FrontierRead::ReplayComplete { through: 5 },
                    crate::keyed_frontier::FrontierRead::Entries {
                        entries: vec![FrontierEntry {
                            key: 4,
                            revision: 6,
                            value: Some(40),
                        }],
                        through: 6,
                    },
                ]),
            }),
            pending: VecDeque::new(),
            pending_progress: None,
            replay_complete_seen: false,
        };
        let RevisionRead::Entries { revision, entries } =
            reader.next(RevisionReadLimits::default()).await.unwrap()
        else {
            panic!("expected grouped entries");
        };
        assert_eq!(revision, 3);
        assert_eq!(entries.len(), 2);
        assert_eq!(
            reader.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::Entries {
                revision: 4,
                entries: vec![FrontierEntry {
                    key: 3,
                    revision: 4,
                    value: Some(30)
                }],
            }
        );
        assert_eq!(
            reader.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::Entries {
                revision: 5,
                entries: Vec::new(),
            }
        );
        assert_eq!(
            reader.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::ReplayComplete { through: 5 }
        );
        assert!(matches!(
            reader.next(RevisionReadLimits::default()).await.unwrap(),
            RevisionRead::Entries { revision: 6, .. }
        ));
    });
}
