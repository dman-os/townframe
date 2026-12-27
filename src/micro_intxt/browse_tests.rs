use dioxus_core::VirtualDom;
use dioxus_storm::Storm;

use super::*;
use crate::protocol::Branch;
use crate::protocol::ChangeStats;
use crate::protocol::Checks;
use crate::protocol::ChecksState;
use crate::protocol::Commit;
use crate::protocol::CommitPage;
use crate::protocol::FileChange;
use crate::protocol::FilePage;
use crate::protocol::FileStatus;
use crate::protocol::Head;
use crate::protocol::PatchState;
use crate::protocol::PullRequestChange;
use crate::protocol::Repo;
use crate::protocol::SummaryPage;
use crate::state::DEFAULT_REPO;

const HEAD_SHA: &str = "36a97982cc47861bfdc8b4249edf1fcff059a246";
const BASE_SHA: &str = "2de3b1b1cb30ad905e19e6c4c870d4e7defe9aa6";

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
            sha: HEAD_SHA.into(),
            repo: None,
        },
        base: Branch {
            name: "main".into(),
            sha: BASE_SHA.into(),
        },
        author: Some("someone".into()),
        url: None,
        created_at: None,
        updated_at: None,
    }
}

fn change() -> PullRequestChange {
    PullRequestChange {
        pull_request: PullRequest {
            repo: repo(),
            number: 563,
            title: "Change 563".into(),
            state: PullState::Open,
            draft: false,
            head: Head {
                name: "intxt".into(),
                sha: HEAD_SHA.into(),
                repo: None,
            },
            base: Branch {
                name: "main".into(),
                sha: BASE_SHA.into(),
            },
            author: Some("someone".into()),
            url: None,
            created_at: None,
            updated_at: None,
            body: Some("The body of the change.".into()),
            closed_at: None,
            merged_at: None,
            stats: Some(ChangeStats {
                additions: Some(2),
                deletions: Some(0),
                changed_files: Some(1),
                commits: Some(1),
            }),
            checks: Some(Checks {
                state: ChecksState::Success,
                total: Some(3),
                failed: Some(0),
                url: None,
            }),
            warnings: vec!["The forge omitted one patch.".into()],
        },
        commits: CommitPage {
            items: vec![Commit {
                sha: "1ab8882007201cbcb5e282e58af80bb01918e93c".into(),
                message: "Add the actors".into(),
                parents: vec![BASE_SHA.into()],
                author: None,
                url: None,
            }],
            cursor: None,
        },
        files: FilePage {
            items: vec![FileChange {
                path: "docs/adrs/022-authority-actors-capabilities-and-grants.md".into(),
                previous_path: None,
                status: FileStatus::Modified,
                additions: Some(2),
                deletions: Some(0),
                sha: None,
                patch_state: PatchState::Inline,
                patch: Some("@@ -117,6 +117,8 @@\n grants\n".into()),
            }],
            cursor: Some("https://api.github.com/next".into()),
        },
    }
}

fn panel(initially: State) -> Element {
    rsx! { Browse { initially } }
}

/// The panel as it first draws `state`, before any task of it ran.
fn html(state: State) -> String {
    let mut dom = VirtualDom::new_with_props(panel, state);
    dom.rebuild_in_place();
    dioxus_ssr::render(&dom)
}

fn listing(items: &[u64]) -> State {
    let mut state = State::initial();
    state.listed = Some(DEFAULT_REPO.into());
    state.listing = Some(Ok(items.iter().copied().map(summary).collect()));
    state
}

fn opened(read: Option<Result<PullRequestChange, Notice>>) -> State {
    let mut state = listing(&[563]);
    state.open = Some(Open {
        number: 563,
        title: "Change 563".into(),
        read,
    });
    state
}

#[test]
fn the_listing_shows_one_row_per_open_change() {
    let page = html(listing(&[563, 564]));
    assert!(
        page.contains("Change 563") && page.contains("Change 564"),
        "{page}"
    );
    assert!(page.contains("aria-label=\"Open change 563\""), "{page}");
    assert!(page.contains("part=\"intxt-changes\""), "{page}");
    assert_eq!(page.matches("part=\"intxt-change\"").count(), 2, "{page}");
    assert!(page.contains("Opened by someone"), "{page}");
    assert!(page.contains("intxt into main"), "{page}");
    assert!(!page.contains("Back"), "{page}");
}

#[test]
fn an_empty_listing_says_so_and_offers_nothing_to_open() {
    let page = html(listing(&[]));
    assert!(
        page.contains("No open changes in dman-os/townframe."),
        "{page}"
    );
    assert!(!page.contains("aria-label=\"Open change"), "{page}");
}

#[test]
fn a_listing_still_being_read_says_so() {
    let page = html(State::initial());
    assert!(
        page.contains("Reading the open changes of the repository"),
        "{page}"
    );
}

#[test]
fn a_denied_listing_is_shown_as_the_notice_it_is() {
    let mut state = State::initial();
    state.listing = Some(Err(Notice::NOT_GRANTED));
    let page = html(state);
    assert!(page.contains("Not granted yet"), "{page}");
    assert!(
        page.contains("Grant it in Settings, under Node access"),
        "{page}"
    );
    assert!(!page.contains("No open changes"), "{page}");

    let mut service = State::initial();
    service.listing = Some(Err(Notice::SERVICE_NOT_GRANTED));
    let page = html(service);
    assert!(page.contains("Forge access not granted"), "{page}");
    assert!(page.contains("no network grant"), "{page}");
}

#[test]
fn an_unavailable_listing_is_shown_as_its_own_notice() {
    let mut state = State::initial();
    state.listing = Some(Err(Notice::UNAVAILABLE));
    let page = html(state);
    assert!(page.contains("Forge unavailable"), "{page}");
    assert!(!page.contains("Not granted yet"), "{page}");

    let mut node = State::initial();
    node.listing = Some(Err(Notice::NODE_UNAVAILABLE));
    assert!(html(node).contains("Node unavailable"));
}

#[test]
fn an_open_change_shows_what_the_forge_says_about_it() {
    let page = html(opened(Some(Ok(change()))));
    assert!(page.contains("Change 563"), "{page}");
    assert!(page.contains("Opened by someone"), "{page}");
    assert!(
        page.contains("intxt (36a9798) into main (2de3b1b)"),
        "{page}"
    );
    assert!(page.contains("1 commit · 1+ files"), "{page}");
    assert!(page.contains("The forge omitted one patch."), "{page}");
    assert!(page.contains("The body of the change."), "{page}");
    assert!(page.contains("Checks: success (0 of 3 failed)"), "{page}");
    assert!(page.contains("Back"), "{page}");
}

#[test]
fn a_change_being_read_and_one_that_could_not_be_read_say_so() {
    let page = html(opened(None));
    assert!(page.contains("Reading change #563"), "{page}");
    let page = html(opened(Some(Err(Notice::MOVED))));
    assert!(page.contains("This change was updated"), "{page}");
    assert!(!page.contains("The body of the change."), "{page}");
}

#[test]
fn a_notice_from_the_field_is_shown_over_the_listing() {
    let mut state = listing(&[563]);
    state.notice = Some(Notice::BAD_REPO);
    let page = html(state);
    assert!(page.contains("Not a repository"), "{page}");
    assert!(page.contains("Change 563"), "{page}");
}

#[test]
fn the_panel_survives_any_order_of_events() {
    let mut state = State::initial();
    for event in [
        Event::Refresh,
        Event::Repo("dman-os/other".into()),
        Event::Refresh,
        Event::Listed {
            visit: 2,
            repo: "dman-os/other".into(),
            page: Ok(SummaryPage {
                items: vec![summary(563)],
                cursor: None,
            }),
        },
        Event::Open(563),
        Event::Back,
        Event::Read {
            visit: 3,
            number: 563,
            change: Box::new(Ok(change())),
        },
    ] {
        state = state.next(event).0;
    }
    for state in [state, listing(&[563]), opened(Some(Ok(change())))] {
        Storm::with_props(panel, state).run_seeds(0..16);
    }
}
