//! The browse workflow as one value and one pure transition.
//!
//! Everything the panel shows is a [`State`], and [`State::next`] is the only thing that changes
//! one: a press or an answer from the node goes in as an [`Event`], and what has to be asked of
//! the node comes out as [`Effect`]s. No transition touches a signal, a task or the node, so the
//! whole workflow is tested here without one.
use crate::protocol::ForgeReadError;
use crate::protocol::PullRequestChange;
use crate::protocol::PullRequestSummary;
use crate::protocol::RepoLocator;
use clay_dioxus_kit::Status;
use clay_mdk::ClientError;
use clay_mdk::method_core::ContextError;

/// The repository intxt opens on: the one this MVP is dogfooded against. The field is the
/// reader's to change; nothing is remembered across a reload, because browsing records nothing.
pub(crate) const DEFAULT_REPO: &str = "dman-os/townframe";

/// How many open changes one page of the listing asks for.
pub(crate) const LIST_PAGE: u16 = 30;

/// Only these display strings reach the panel. A transport or domain error can carry an
/// untrusted reply body, so neither its Display nor its Debug form is suitable for the view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Notice {
    pub(crate) status: Status,
    pub(crate) title: &'static str,
    pub(crate) message: &'static str,
}

impl Notice {
    const fn new(status: Status, title: &'static str, message: &'static str) -> Self {
        Self {
            status,
            title,
            message,
        }
    }

    /// Intxt declares this read and the operator has not granted it. It is not a denial:
    /// granting it is all that is missing.
    pub(crate) const NOT_GRANTED: Self = Self::new(
        Status::Warning,
        "Not granted yet",
        "Intxt has not been granted this read. Grant it in Settings, under Node access, then refresh.",
    );
    /// The forge service holds no network grant, so intxt's own grant is not what is missing.
    pub(crate) const SERVICE_NOT_GRANTED: Self = Self::new(
        Status::Warning,
        "Forge access not granted",
        "The forge service on this device has no network grant. Grant it in Settings, under Node access, then refresh.",
    );
    /// The forge itself would not serve this to an anonymous reader.
    pub(crate) const REFUSED: Self = Self::new(
        Status::Danger,
        "Access denied",
        "The forge would not serve this read. A private repository needs a signed-in forge account.",
    );
    pub(crate) const UNAVAILABLE: Self = Self::new(
        Status::Warning,
        "Forge unavailable",
        "The forge could not be reached. Nothing was read; refresh to try again.",
    );
    pub(crate) const NODE_UNAVAILABLE: Self = Self::new(
        Status::Warning,
        "Node unavailable",
        "This device's node did not answer the read. The forge service may not be installed here; refresh to try again.",
    );
    pub(crate) const RATE_LIMITED: Self = Self::new(
        Status::Warning,
        "Rate limited",
        "The forge's rate limit for this device is spent. It resets later; nothing was read.",
    );
    pub(crate) const NOT_FOUND: Self = Self::new(
        Status::Info,
        "Change not found",
        "That change is no longer there.",
    );
    /// The change's head moved while it was being read: no pages came back, and what is shown
    /// is not one revision.
    pub(crate) const MOVED: Self = Self::new(
        Status::Info,
        "This change was updated",
        "Someone pushed while it was being read. Refresh to read the current revision.",
    );
    pub(crate) const BAD_REPO: Self = Self::new(
        Status::Warning,
        "Not a repository",
        "Type the repository as owner/name, for example dman-os/townframe.",
    );
    /// This build links the in-process MDK, which has no node transport. No request was sent,
    /// so this is neither an empty answer nor a decision about grants.
    #[cfg_attr(target_os = "wasi", expect(dead_code))]
    pub(crate) const NO_TRANSPORT: Self = Self::new(
        Status::Warning,
        "Node unavailable",
        "This version of intxt has no node connection.",
    );
    pub(crate) const FAILED: Self = Self::new(
        Status::Warning,
        "That did not work",
        "The read could not be completed. Refresh to try again.",
    );

    /// The one notice a failed read is shown as. A missing grant names the cartridge that lacks
    /// it, which is not always the caller: intxt's own ungranted read and the forge service's
    /// ungranted network access are two different things to grant.
    pub(crate) fn of(error: ClientError<ForgeReadError>) -> Self {
        match error {
            ClientError::Transport { .. } => Self::NODE_UNAVAILABLE,
            ClientError::Method(ForgeReadError::Context(ContextError::MissingAuthority {
                cartridge,
                ..
            })) => {
                if cartridge.rsplit('/').next() == Some(micro_intxt_manifest::ID) {
                    Self::NOT_GRANTED
                } else {
                    Self::SERVICE_NOT_GRANTED
                }
            }
            ClientError::Method(ForgeReadError::NotFound) => Self::NOT_FOUND,
            ClientError::Method(
                ForgeReadError::AuthenticationRequired | ForgeReadError::Forbidden { .. },
            ) => Self::REFUSED,
            ClientError::Method(ForgeReadError::RateLimited { .. }) => Self::RATE_LIMITED,
            ClientError::Method(ForgeReadError::Moved { .. }) => Self::MOVED,
            ClientError::Method(
                ForgeReadError::Unavailable | ForgeReadError::Upstream { .. },
            ) => Self::UNAVAILABLE,
            ClientError::Method(_) => Self::FAILED,
        }
    }
}

/// The change opened from the listing.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Open {
    pub(crate) number: u64,
    /// What the row said, shown while the read is out.
    pub(crate) title: String,
    /// The node's answer, once it has come.
    pub(crate) read: Option<Result<PullRequestChange, Notice>>,
}

/// The read the panel waits for, with the visit that asked for it: an answer is taken only by
/// the read that is still out, so a superseded request cannot write over the newer one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Out {
    List { visit: u64 },
    Read { visit: u64, number: u64 },
}

/// Everything the panel shows.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct State {
    /// The repository path the field holds, which is not yet what the listing answers for.
    pub(crate) repo: String,
    /// The repository the listing is of, once one has been asked for.
    pub(crate) listed: Option<String>,
    /// The open changes of `listed` as last answered; `None` while the first listing is out.
    pub(crate) listing: Option<Result<Vec<PullRequestSummary>, Notice>>,
    pub(crate) open: Option<Open>,
    /// The read that is out, if any.
    pub(crate) out: Option<Out>,
    /// What the last press said, when it is not already in `listing` or `open`.
    pub(crate) notice: Option<Notice>,
    /// Counts the reads asked for.
    pub(crate) visit: u64,
}

impl State {
    /// The panel as it opens: nothing read yet.
    pub(crate) fn initial() -> Self {
        Self {
            repo: DEFAULT_REPO.to_owned(),
            listed: None,
            listing: None,
            open: None,
            out: None,
            notice: None,
            visit: 0,
        }
    }

    /// Whether a read is out, which is when the controls do nothing.
    pub(crate) fn busy(&self) -> bool {
        self.out.is_some()
    }

    pub(crate) fn next(mut self, event: Event) -> (Self, Vec<Effect>) {
        let mut effects = Vec::new();
        match event {
            Event::Repo(path) => self.repo = path,
            Event::Refresh => {
                // A path the service would refuse is refused here, so the panel says what is
                // wrong instead of sending a request that can only come back as invalid input.
                let Some(repo) = locator(&self.repo) else {
                    self.notice = Some(Notice::BAD_REPO);
                    return (self, effects);
                };
                self.notice = None;
                self.visit += 1;
                self.out = Some(Out::List { visit: self.visit });
                effects.push(Effect::List {
                    visit: self.visit,
                    repo,
                });
            }
            Event::Listed { visit, repo, page } => {
                if self.out != Some(Out::List { visit }) {
                    return (self, effects);
                }
                self.out = None;
                self.listed = Some(repo);
                self.listing = Some(page.map(|page| page.items));
            }
            Event::Open(number) => {
                let Some(Ok(items)) = &self.listing else {
                    return (self, effects);
                };
                let Some(row) = items.iter().find(|row| row.number == number) else {
                    return (self, effects);
                };
                let Some(repo) = self.listed.as_deref().and_then(locator) else {
                    return (self, effects);
                };
                let title = row.title.clone();
                self.open = Some(Open {
                    number,
                    title,
                    read: None,
                });
                self.notice = None;
                self.visit += 1;
                self.out = Some(Out::Read {
                    visit: self.visit,
                    number,
                });
                effects.push(Effect::Read {
                    visit: self.visit,
                    repo,
                    number,
                });
            }
            Event::Read {
                visit,
                number,
                change,
            } => {
                if self.out != Some(Out::Read { visit, number }) {
                    return (self, effects);
                }
                self.out = None;
                if let Some(open) = self.open.as_mut() {
                    open.read = Some(*change);
                }
            }
            Event::Back => {
                self.open = None;
                // The read of the change leaves with it: its answer has nowhere to land.
                if matches!(self.out, Some(Out::Read { .. })) {
                    self.out = None;
                }
            }
        }
        (self, effects)
    }
}

/// A press or an answer.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Event {
    /// The repository field now holds this path.
    Repo(String),
    /// Ask for the open changes of the repository the field holds.
    Refresh,
    Listed {
        visit: u64,
        repo: String,
        page: Result<crate::protocol::SummaryPage, Notice>,
    },
    /// Open the change with this number in the listing.
    Open(u64),
    Read {
        visit: u64,
        number: u64,
        /// The answer, boxed: a whole change is far larger than any other event.
        change: Box<Result<PullRequestChange, Notice>>,
    },
    /// Leave the open change.
    Back,
}

/// What a transition asks of the node.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Effect {
    List { visit: u64, repo: RepoLocator },
    Read {
        visit: u64,
        repo: RepoLocator,
        number: u64,
    },
}

/// The locator of a repository path as the forge service admits it: `owner/name`, where the
/// owner is letters, digits and inner hyphens, and the name may also carry dots and
/// underscores. Anything else is refused here rather than sent.
pub(crate) fn locator(path: &str) -> Option<RepoLocator> {
    let path = path.trim();
    let (owner, name) = path.split_once('/')?;
    let owner_ok = !owner.is_empty()
        && !owner.starts_with('-')
        && !owner.ends_with('-')
        && owner
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-');
    let name_ok = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-');
    (owner_ok && name_ok).then(|| RepoLocator::github(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Branch;
    use crate::protocol::Head;
    use crate::protocol::PullState;
    use crate::protocol::Repo;
    use crate::protocol::SummaryPage;

    const OWN: &str = "did:web:device.dayframe.example/dayframe.intxt";

    fn repo() -> Repo {
        Repo {
            forge: "github".into(),
            instance: "github.com".into(),
            path: DEFAULT_REPO.into(),
            id: "943015181".into(),
        }
    }

    fn summary(number: u64) -> PullRequestSummary {
        PullRequestSummary {
            repo: repo(),
            number,
            title: format!("Change {number}"),
            state: PullState::Open,
            draft: false,
            head: Head {
                name: "intxt".into(),
                sha: "36a97982cc47861bfdc8b4249edf1fcff059a246".into(),
                repo: None,
            },
            base: Branch {
                name: "main".into(),
                sha: "2de3b1b1cb30ad905e19e6c4c870d4e7defe9aa6".into(),
            },
            author: Some("someone".into()),
            url: None,
            created_at: None,
            updated_at: None,
        }
    }

    fn listed(state: State, items: &[u64]) -> State {
        let (state, effects) = state.next(Event::Refresh);
        assert_eq!(effects.len(), 1, "a refresh asks for one listing");
        let Effect::List { visit, repo } = effects[0].clone() else {
            panic!("a refresh lists");
        };
        let (state, effects) = state.next(Event::Listed {
            visit,
            repo: repo.path,
            page: Ok(SummaryPage {
                items: items.iter().copied().map(summary).collect(),
                cursor: None,
            }),
        });
        assert!(effects.is_empty(), "an answer asks for nothing");
        state
    }

    #[test]
    fn a_refresh_asks_for_the_open_changes_of_the_repository_the_field_holds() {
        let (state, effects) = State::initial().next(Event::Refresh);
        assert!(state.busy());
        assert_eq!(state.listing, None);
        assert_eq!(
            effects,
            [Effect::List {
                visit: 1,
                repo: RepoLocator::github(DEFAULT_REPO),
            }]
        );
    }

    #[test]
    fn a_listing_is_kept_under_the_repository_it_answers_for() {
        let state = listed(State::initial(), &[563]);
        assert_eq!(state.listed.as_deref(), Some(DEFAULT_REPO));
        assert_eq!(state.listing, Some(Ok(vec![summary(563)])));
        assert!(!state.busy());

        // Typing another repository changes the field and nothing else: the listing on screen is
        // still the one of the repository it names, until a refresh asks for the new one.
        let (typed, effects) = state.next(Event::Repo("dman-os/other".into()));
        assert!(effects.is_empty());
        assert_eq!(typed.repo, "dman-os/other");
        assert_eq!(typed.listed.as_deref(), Some(DEFAULT_REPO));
        assert_eq!(typed.listing, Some(Ok(vec![summary(563)])));
    }

    #[test]
    fn an_answer_to_a_read_nobody_waits_for_is_dropped() {
        let (state, effects) = State::initial().next(Event::Refresh);
        let Effect::List { visit, repo } = effects[0].clone() else {
            panic!("a refresh lists");
        };
        let (state, _) = state.next(Event::Refresh);
        let stale = Event::Listed {
            visit,
            repo: repo.path.clone(),
            page: Ok(SummaryPage {
                items: vec![summary(563)],
                cursor: None,
            }),
        };
        let (state, effects) = state.next(stale);
        assert!(effects.is_empty());
        assert_eq!(state.listing, None, "the first listing was asked for twice");
        assert!(state.busy(), "and the second is still out");
    }

    #[test]
    fn an_invalid_repository_path_is_a_notice_and_no_request() {
        for path in ["", "townframe", "/townframe", "dman-os/", "dman-os/a/b", "-x/y"] {
            let (state, _) = State::initial().next(Event::Repo(path.into()));
            let (state, effects) = state.next(Event::Refresh);
            assert!(effects.is_empty(), "{path:?} is not a repository");
            assert_eq!(state.notice, Some(Notice::BAD_REPO), "{path:?}");
            assert!(!state.busy());
        }
        // The owner is letters, digits and inner hyphens; the name may also carry dots and
        // underscores, as the service's own grammar admits.
        for path in ["dman-os/townframe", " a/b ", "a1/c_d-e.rs", "a1/b2"] {
            assert!(locator(path).is_some(), "{path:?} is a repository path");
        }
        assert!(locator("a.b/c").is_none(), "an owner carries no dots");
    }

    #[test]
    fn opening_a_change_asks_for_that_change_of_the_listed_repository() {
        let state = listed(State::initial(), &[563, 564]);
        let (state, effects) = state.next(Event::Open(563));
        assert!(state.busy());
        assert_eq!(
            state.open,
            Some(Open {
                number: 563,
                title: "Change 563".into(),
                read: None,
            })
        );
        assert_eq!(
            effects,
            [Effect::Read {
                visit: 2,
                repo: RepoLocator::github(DEFAULT_REPO),
                number: 563,
            }]
        );
    }

    #[test]
    fn a_change_the_listing_does_not_hold_cannot_be_opened() {
        let state = listed(State::initial(), &[563]);
        let (state, effects) = state.next(Event::Open(999));
        assert!(effects.is_empty());
        assert_eq!(state.open, None);
    }

    #[test]
    fn a_read_answer_for_another_change_is_dropped() {
        let state = listed(State::initial(), &[563, 564]);
        let (state, _) = state.next(Event::Open(563));
        let (state, effects) = state.next(Event::Open(564));
        let Effect::Read { visit, number, .. } = effects[0].clone() else {
            panic!("opening a change reads it");
        };
        assert_eq!(number, 564);
        let (state, _) = state.next(Event::Read {
            visit: visit - 1,
            number: 563,
            change: Box::new(Err(Notice::NOT_FOUND)),
        });
        assert_eq!(
            state.open.as_ref().unwrap().read, None,
            "the answer to the read of 563 is not the answer for 564"
        );
        let (state, effects) = state.next(Event::Read {
            visit,
            number: 564,
            change: Box::new(Err(Notice::NOT_FOUND)),
        });
        assert!(effects.is_empty());
        assert_eq!(
            state.open.as_ref().unwrap().read,
            Some(Err(Notice::NOT_FOUND))
        );
        assert!(!state.busy());
    }

    #[test]
    fn back_leaves_the_change_and_keeps_the_listing() {
        let state = listed(State::initial(), &[563]);
        let (state, _) = state.next(Event::Open(563));
        let (state, effects) = state.next(Event::Back);
        assert!(effects.is_empty());
        assert_eq!(state.open, None);
        assert_eq!(state.listing, Some(Ok(vec![summary(563)])));
    }

    #[test]
    fn back_while_the_change_is_being_read_leaves_nothing_for_its_answer() {
        let state = listed(State::initial(), &[563]);
        let (state, effects) = state.next(Event::Open(563));
        let Effect::Read { visit, number, .. } = effects[0].clone() else {
            panic!("opening a change reads it");
        };
        let (state, _) = state.next(Event::Back);
        assert!(!state.busy());
        let (state, _) = state.next(Event::Read {
            visit,
            number,
            change: Box::new(Err(Notice::NOT_FOUND)),
        });
        assert_eq!(state.open, None);
        assert_eq!(state.notice, None, "an answer to a read nobody waits for says nothing");
    }

    #[test]
    fn a_listing_with_no_open_changes_is_an_answer() {
        let state = listed(State::initial(), &[]);
        assert_eq!(state.listing, Some(Ok(Vec::new())));
        assert_eq!(state.notice, None);
    }

    #[test]
    fn a_failed_listing_is_kept_as_the_notice_it_is_shown_as() {
        let (state, effects) = State::initial().next(Event::Refresh);
        let Effect::List { visit, repo } = effects[0].clone() else {
            panic!("a refresh lists");
        };
        let (state, _) = state.next(Event::Listed {
            visit,
            repo: repo.path,
            page: Err(Notice::NOT_GRANTED),
        });
        assert_eq!(state.listing, Some(Err(Notice::NOT_GRANTED)));
        assert!(!state.busy());
    }

    #[test]
    fn every_failure_is_shown_as_the_notice_it_is() {
        let of = Notice::of;
        let method = |error: ForgeReadError| ClientError::Method(error);
        assert_eq!(
            of(method(ForgeReadError::Context(
                ContextError::MissingAuthority {
                    cartridge: OWN.into(),
                    permbind: "listPullRequests".into(),
                    request: None,
                }
            ))),
            Notice::NOT_GRANTED
        );
        assert_eq!(
            of(method(ForgeReadError::Context(
                ContextError::MissingAuthority {
                    cartridge: "did:web:device.dayframe.example/forges".into(),
                    permbind: "github".into(),
                    request: None,
                }
            ))),
            Notice::SERVICE_NOT_GRANTED
        );
        assert_eq!(of(method(ForgeReadError::NotFound)), Notice::NOT_FOUND);
        assert_eq!(
            of(method(ForgeReadError::AuthenticationRequired)),
            Notice::REFUSED
        );
        assert_eq!(
            of(method(ForgeReadError::Forbidden {
                reason: "no".into()
            })),
            Notice::REFUSED
        );
        assert_eq!(
            of(method(ForgeReadError::RateLimited { reset_at: None })),
            Notice::RATE_LIMITED
        );
        assert_eq!(
            of(method(ForgeReadError::Moved { head: "abc".into() })),
            Notice::MOVED
        );
        assert_eq!(of(method(ForgeReadError::Unavailable)), Notice::UNAVAILABLE);
        assert_eq!(
            of(method(ForgeReadError::Upstream {
                status: 502,
                message: "bad gateway".into()
            })),
            Notice::UNAVAILABLE
        );
        assert_eq!(
            of(method(ForgeReadError::InvalidCursor)),
            Notice::FAILED
        );
        assert_eq!(
            of(ClientError::Transport {
                message: "HTTP 404: UnknownMethod".into(),
                outcome_unknown: false,
            }),
            Notice::NODE_UNAVAILABLE
        );
    }
}
