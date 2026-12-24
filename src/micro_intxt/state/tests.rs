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
    for path in [
        "",
        "townframe",
        "/townframe",
        "dman-os/",
        "dman-os/a/b",
        "-x/y",
    ] {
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
        state.open.as_ref().unwrap().read,
        None,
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
    assert_eq!(
        state.notice, None,
        "an answer to a read nobody waits for says nothing"
    );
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
fn a_cabinet_read_that_is_not_granted_is_the_readers_own_notice() {
    let missing = |permbind: &str| ContextError::MissingAuthority {
        cartridge: OWN.into(),
        permbind: permbind.into(),
        request: None,
    };
    // The method and the drawer are granted apart, and either one missing says to grant both.
    for permbind in ["listDrawers", "drawers"] {
        let error = ClientError::Method(DrawersError::Context(missing(permbind)));
        assert_eq!(Notice::from(error), Notice::READER_NOT_GRANTED);
    }
    for permbind in ["readDatums", "listDatums", "drawers"] {
        let error = ClientError::Method(DocsError::Context(missing(permbind)));
        assert_eq!(Notice::from(error), Notice::READER_NOT_GRANTED);
    }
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
    assert_eq!(of(method(ForgeReadError::InvalidCursor)), Notice::FAILED);
    assert_eq!(
        of(ClientError::Transport {
            message: "HTTP 404: UnknownMethod".into(),
            outcome_unknown: false,
        }),
        Notice::NODE_UNAVAILABLE
    );
}
