//! The browse workflow as one value and one pure transition.
//!
//! Everything the panel shows is a [`State`], and [`State::next`] is the only thing that changes
//! one: a press or an answer from the node goes in as an [`Event`], and what has to be asked of
//! the node comes out as [`Effect`]s. No transition touches a signal, a task or the node, so the
//! whole workflow is tested here without one.
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::drawer::service::DrawersError;
use clay_dioxus_kit::Status;
use clay_mdk::ClientError;
use clay_mdk::method_core::ContextError;

use crate::protocol::ForgeReadError;
use crate::protocol::PullRequestChange;
use crate::protocol::PullRequestSummary;
use crate::protocol::RepoLocator;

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

    /// Intxt declares this forge read and the operator has not granted it. It is not a denial:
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
    /// A Cabinet read the session reader needs is not granted, or no drawer is: the node answers
    /// both as missing authority. Most readers see this first, because following an invitation
    /// joins the drawer and grants intxt nothing. It names what Node access lists for reading
    /// sessions, and nothing of the forge, whose grants this does not need.
    pub(crate) const READER_NOT_GRANTED: Self = Self::new(
        Status::Warning,
        "Not granted yet",
        "Open Settings, then Node access. Under dayframe.intxt, grant the three intxt reads and the one drawer you joined. Then come back and refresh.",
    );
    /// The node refused a Cabinet read this device holds no right to make.
    pub(crate) const DENIED: Self = Self::new(
        Status::Danger,
        "Access denied",
        "This device is not allowed to read that content.",
    );
    /// A drawer lists a document whose content has not reached this node yet.
    pub(crate) const NOT_HERE_YET: Self = Self::new(
        Status::Info,
        "Not on this device yet",
        "This content is listed in the drawer and its data has not arrived yet.",
    );
    /// The node did not answer a Cabinet read.
    pub(crate) const READER_UNAVAILABLE: Self = Self::new(
        Status::Warning,
        "Node unavailable",
        "This device's node did not answer the read. Refresh to try again.",
    );
    /// An addressed intxt came from a link whose document or datum is not a Cabinet address.
    pub(crate) const BAD_ADDRESS: Self = Self::new(
        Status::Warning,
        "Not an intxt address",
        "This link does not name an intxt document. Open the intxt from a shared drawer instead.",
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
            ClientError::Method(ForgeReadError::Unavailable | ForgeReadError::Upstream { .. }) => {
                Self::UNAVAILABLE
            }
            ClientError::Method(_) => Self::FAILED,
        }
    }
}

impl From<ClientError<DrawersError>> for Notice {
    fn from(error: ClientError<DrawersError>) -> Self {
        match error {
            ClientError::Transport { .. } => Self::READER_UNAVAILABLE,
            ClientError::Method(DrawersError::Context(ContextError::MissingAuthority {
                ..
            })) => Self::READER_NOT_GRANTED,
            ClientError::Method(DrawersError::Denied) => Self::DENIED,
            ClientError::Method(DrawersError::UnknownDrawer(_)) => Self::NOT_HERE_YET,
            ClientError::Method(_) => Self::FAILED,
        }
    }
}

impl From<ClientError<DocsError>> for Notice {
    fn from(error: ClientError<DocsError>) -> Self {
        match error {
            ClientError::Transport { .. } => Self::READER_UNAVAILABLE,
            ClientError::Method(DocsError::Context(ContextError::MissingAuthority { .. })) => {
                Self::READER_NOT_GRANTED
            }
            ClientError::Method(DocsError::Denied) => Self::DENIED,
            ClientError::Method(DocsError::DocNotFound { .. } | DocsError::UnknownHeads { .. }) => {
                Self::NOT_HERE_YET
            }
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
    List {
        visit: u64,
        repo: RepoLocator,
    },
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
        && owner.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
    let name_ok = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-');
    (owner_ok && name_ok).then(|| RepoLocator::github(path))
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod tests;
