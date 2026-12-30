//! People, sharing, join-request review, and the "Join a drawer" sheet.
//!
//! All state here is drawn from [`State`] and changed by dispatching [`Event`]s; live updates come
//! from the host's `DrawerFeeds`, `MemberFeeds`, and `InviteFeeds` with no manual refresh controls.

use big_cabinet_core::anchoring::Identity;
use big_cabinet_core::anchoring::IdentityMethod;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteBidView;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::drawer::service::MemberEntry;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::invite::InviteDocStatus;
use big_cabinet_core::invite::InviteGrantRole;
use big_cabinet_core::invite::InviteRecordStatus;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::profile::VerificationStatus;
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonSize;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Chip;
use clay_dioxus_kit::Status;
use dioxus::prelude::*;

use crate::browser::micro::Browser;
use crate::browser::route::Destination;
use crate::browser::state::Event;
use crate::browser::state::InvitesLoad;
use crate::browser::state::JoinAs;
use crate::browser::state::Load;
use crate::browser::state::Opened;
use crate::browser::state::PendingRequest;
use crate::browser::state::PeopleView;
use crate::browser::state::State;
use crate::browser::view::Shell;
use crate::browser::view::drawer_name;
use crate::browser::view::plural;
use crate::browser::view::short;
use crate::browser::view::use_state;

pub(super) fn join_sheet(browser: Browser) -> Element {
    rsx! { JoinSheet { browser } }
}

pub(super) fn invite_sheet(browser: Browser) -> Element {
    rsx! { InviteSheet { browser } }
}

pub(super) fn requests_sheet(browser: Browser) -> Element {
    rsx! { RequestsSheet { browser } }
}

/// The People tab of a drawer's page.
#[component]
pub(super) fn PeopleTab(browser: Browser, state: State, drawer: DrawerId) -> Element {
    let members = state.members_for(drawer);
    let invites = state.invites_for(drawer);
    let can_manage = state.can_manage_drawer(drawer);
    let pending = state.pending_requests_for(drawer);

    match state.people.view.clone() {
        PeopleView::Overview => rsx! {
            PeopleOverview {
                browser,
                state,
                drawer,
                members,
                invites,
                can_manage,
                pending,
            }
        },
        PeopleView::BidDetail {
            invite_drawer,
            invite_realm,
        } => rsx! {
            BidDetailView {
                browser,
                state,
                drawer,
                pending,
                invite_drawer,
                invite_realm,
            }
        },
        PeopleView::MemberDetail { proxy } => rsx! {
            MemberDetailView {
                browser,
                state,
                drawer,
                members,
                can_manage,
                proxy,
            }
        },
    }
}

#[component]
fn PeopleOverview(
    browser: Browser,
    state: State,
    drawer: DrawerId,
    members: Load<std::rc::Rc<[MemberEntry]>>,
    invites: InvitesLoad,
    can_manage: bool,
    pending: Vec<PendingRequest>,
) -> Element {
    let open_invite_count = match &invites {
        InvitesLoad::Ready(list) => list
            .iter()
            .filter(|invite| invite.status == InviteRecordStatus::Open)
            .count(),
        _ => 0,
    };

    let mothers: Vec<_> = members
        .ready()
        .into_iter()
        .flat_map(|list| list.iter())
        .filter(|entry| entry.standing == MemberStanding::Relay)
        .cloned()
        .collect();
    rsx! {
        if let Some(error) = &state.people.error {
            Alert { status: Status::Danger, title: "Couldn't update access", "{error}" }
        }

        if can_manage && !pending.is_empty() {
            section { "part": "people-section", "aria-label": "Join requests",
                div { "part": "people-section-head",
                    span { "Join requests" }
                    Chip { label: format!("{}", pending.len()), status: Some(Status::Info) }
                }
                div { "part": "people-list",
                    for req in pending {
                        PendingRequestRow {
                            key: "{req.invite_drawer}-{req.bid.invite_realm}",
                            browser: browser.clone(),
                            request: req,
                            busy: state.people.busy,
                            show_drawer: false,
                        }
                    }
                }
            }
        }

        section { "part": "people-section", "aria-label": "Members",
            div { "part": "people-section-head",
                span { "Members" }
                if can_manage {
                    Button {
                        variant: ButtonVariant::Outline,
                        size: ButtonSize::Sm,
                        onclick: {
                            let browser = browser.clone();
                            move |()| browser.dispatch(Event::OpenInviteSheet)
                        },
                        if open_invite_count > 0 {
                            "Invite links ({open_invite_count})"
                        } else {
                            "Invite someone"
                        }
                    }
                }
            }
            match members {
                Load::Loading => rsx! { p { role: "status", "Loading people…" } },
                Load::Failed(error) => rsx! {
                    Alert { status: Status::Warning, title: "People unavailable", "{error}" }
                },
                Load::Ready(list) => {
                    let mut active: Vec<MemberEntry> = list
                        .iter()
                        .filter(|entry| !matches!(entry.standing, MemberStanding::None | MemberStanding::Relay))
                        .cloned()
                        .collect();
                    active.sort_by_key(|entry| {
                        (
                            standing_rank(entry.standing),
                            entry.display_name.clone().unwrap_or_default(),
                            entry.proxy,
                        )
                    });
                    let former: Vec<MemberEntry> = list
                        .iter()
                        .filter(|entry| entry.standing == MemberStanding::None)
                        .cloned()
                        .collect();
                    rsx! {
                        if active.is_empty() {
                            p { role: "status", "No active members yet." }
                        } else {
                            div { "part": "people-list",
                                for member in active {
                                    MemberRow {
                                        key: "{member.proxy}",
                                        browser: browser.clone(),
                                        member,
                                    }
                                }
                            }
                        }
                        if !former.is_empty() {
                            div { "part": "people-section",
                                div { "part": "people-section-head",
                                    span { "Removed" }
                                }
                                div { "part": "people-list",
                                    for member in former {
                                        MemberRow {
                                            key: "former-{member.proxy}",
                                            browser: browser.clone(),
                                            member,
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        if !mothers.is_empty() {
            section { "part": "people-section", "aria-label": "Mother nodes",
                div { "part": "people-section-head", span { "Mother nodes" } }
                div { "part": "people-list",
                    for member in mothers {
                        MemberRow { key: "{member.proxy}", browser: browser.clone(), member }
                    }
                }
            }
        }
    }
}

#[component]
fn PendingRequestRow(
    browser: Browser,
    request: PendingRequest,
    busy: bool,
    show_drawer: bool,
) -> Element {
    let name = bid_name(&request.bid);
    let did = bid_did(&request.bid);
    let detail = match &did {
        Some(did) => format!("{} · {}", did, grant_role_label(&request.grant_role)),
        None => format!(
            "{} · {}",
            short(request.bid.offered_group),
            grant_role_label(&request.grant_role)
        ),
    };
    let drawer = request.drawer;
    let invite_drawer = request.invite_drawer;
    let invite_realm = request.bid.invite_realm;
    rsx! {
        div { "part": "people-row",
            IdentityGlyph { did: did.clone() }
            div { "part": "people-main",
                if show_drawer {
                    span { "part": "people-name", "{name}" }
                    span { "part": "drawers-detail", "{detail}" }
                } else {
                    button {
                        r#type: "button",
                        "part": "people-row-button",
                        style: "border: none; padding: 0; background: transparent;",
                        "aria-label": "Inspect request from {name}",
                        onclick: {
                            let browser = browser.clone();
                            move |_| {
                                browser.dispatch(Event::PeopleOpenBid {
                                    invite_drawer,
                                    invite_realm,
                                });
                            }
                        },
                        div { "part": "people-main",
                            span { "part": "people-name", "{name}" }
                            span { "part": "drawers-detail", "{detail}" }
                        }
                    }
                }
            }
            if request.bid.verification == VerificationStatus::Verified {
                Chip { label: "Verified", status: Status::Success }
            }
            div { "part": "drawers-actions",
                Button {
                    size: ButtonSize::Sm,
                    disabled: busy || !request.can_admit,
                    label: "Admit {name}",
                    onclick: {
                        let browser = browser.clone();
                        move |()| {
                            browser.dispatch(Event::ManageInvite {
                                drawer,
                                action: InviteAction::AdmitBid {
                                    invite_drawer,
                                    invite_realm,
                                    grant_role: None,
                                },
                            });
                        }
                    },
                    "Admit"
                }
                Button {
                    variant: ButtonVariant::Ghost,
                    size: ButtonSize::Sm,
                    disabled: busy,
                    label: "Decline {name}",
                    onclick: {
                        let browser = browser.clone();
                        move |()| {
                            browser.dispatch(Event::ManageInvite {
                                drawer,
                                action: InviteAction::RejectBid {
                                    invite_drawer,
                                    invite_realm,
                                },
                            });
                        }
                    },
                    "Decline"
                }
            }
        }
    }
}

#[component]
fn MemberRow(browser: Browser, member: MemberEntry) -> Element {
    let name = member_name(&member);
    let secondary = member
        .identity_did
        .clone()
        .unwrap_or_else(|| short(member.proxy));
    let proxy = member.proxy;
    let role = member_standing_label(member.standing);
    rsx! {
        button {
            r#type: "button",
            "part": "people-row-button",
            "aria-label": "View {name}",
            onclick: move |_| browser.dispatch(Event::PeopleOpenMember(proxy)),
            IdentityGlyph { did: member.identity_did.clone() }
            div { "part": "people-main",
                span { "part": "people-name", "{name}" }
                // Someone with no name goes by their key, which is all there is to say of them.
                if member.standing == MemberStanding::Relay {
                    span { "part": "drawers-detail", "Stores encrypted data · No read access" }
                } else if secondary != name {
                    span { "part": "drawers-detail", "{secondary}" }
                }
            }
            if member.verification == VerificationStatus::Verified {
                Chip { label: "Verified", status: Status::Success }
            }
            Chip {
                label: role,
                status: (member.standing == MemberStanding::None).then_some(Status::Warning),
            }
        }
    }
}

/// Adaptive sheet that makes invite links for the drawer that is open and lists the ones it has.
#[component]
fn InviteSheet(browser: Browser) -> Element {
    let state = use_state(&browser);
    let Opened::At(at) = &state.opened else {
        return rsx! { p { role: "status", "No drawer is open." } };
    };
    let drawer = at.drawer();
    let can_edit = state.can_grant(drawer, KnownInviteGrantRole::Curator);
    let can_read = state.can_grant(drawer, KnownInviteGrantRole::MemberRead);
    rsx! {
        Shell { state: "invite", title: "Invite someone".to_owned(),
            if let Some(error) = &state.people.error {
                Alert { status: Status::Danger, title: "Couldn't update invite links", "{error}" }
            }

            if can_edit || can_read {
                CreateInviteCard {
                    browser: browser.clone(),
                    grant_role: state.people.grant_role,
                    can_edit,
                    can_read,
                    invite_title: state.people.invite_title.clone(),
                    invite_note: state.people.invite_note.clone(),
                    creating_invite: state.people.creating_invite.is_some(),
                    drawer,
                }
            }

            if let Some(issued) = state.people.created_invite.as_ref().filter(|_| state.can_manage_drawer(drawer)) {
                IssuedInviteCard {
                    browser: browser.clone(),
                    link: issued
                        .invite_url
                        .as_deref()
                        .unwrap_or(&issued.invite_link)
                        .to_owned(),
                    copied: state.people.copied_invite,
                }
            }

            ActiveInviteLinks {
                browser,
                drawer,
                invites: state.invites_for(drawer),
                busy: state.people.busy,
            }
        }
    }
}

#[component]
fn CreateInviteCard(
    browser: Browser,
    grant_role: KnownInviteGrantRole,
    can_edit: bool,
    can_read: bool,
    invite_title: String,
    invite_note: String,
    creating_invite: bool,
    drawer: DrawerId,
) -> Element {
    let edit_selected = can_edit && grant_role == KnownInviteGrantRole::Curator;
    let read_selected = can_read && grant_role == KnownInviteGrantRole::MemberRead;
    rsx! {
        div { "part": "people-card",
            div { "part": "people-section-head",
                span { "Create an invite link" }
            }
            div { "part": "drawers-actions", role: "group", "aria-label": "Access level",
                Button {
                    variant: ButtonVariant::Outline,
                    size: ButtonSize::Sm,
                    pressed: Some(edit_selected),
                    disabled: !can_edit,
                    onclick: {
                        let browser = browser.clone();
                        move |()| browser.dispatch(Event::SetInviteRole(KnownInviteGrantRole::Curator))
                    },
                    "Can edit"
                }
                Button {
                    variant: ButtonVariant::Outline,
                    size: ButtonSize::Sm,
                    pressed: Some(read_selected),
                    disabled: !can_read,
                    onclick: {
                        let browser = browser.clone();
                        move |()| browser.dispatch(Event::SetInviteRole(KnownInviteGrantRole::MemberRead))
                    },
                    "Can read"
                }
            }
            label { "part": "people-field-label",
                span { "Title for recipients (optional)" }
                input {
                    "part": "people-input",
                    r#type: "text",
                    value: "{invite_title}",
                    oninput: {
                        let browser = browser.clone();
                        move |event| browser.dispatch(Event::SetInviteTitle(event.value()))
                    },
                }
            }
            label { "part": "people-field-label",
                span { "Note for recipients (optional)" }
                input {
                    "part": "people-input",
                    r#type: "text",
                    placeholder: "e.g. Project notes",
                    value: "{invite_note}",
                    oninput: {
                        let browser = browser.clone();
                        move |event| browser.dispatch(Event::SetInviteNote(event.value()))
                    },
                }
            }
            div { "part": "drawers-actions",
                Button {
                    disabled: creating_invite || !(edit_selected || read_selected),
                    onclick: {
                        let browser = browser.clone();
                        move |()| browser.dispatch(Event::CreateInvite { drawer })
                    },
                    if creating_invite {
                        "Creating link…"
                    } else {
                        "Create invite link"
                    }
                }
            }
        }
    }
}

#[component]
fn IssuedInviteCard(browser: Browser, link: String, copied: bool) -> Element {
    rsx! {
        div { "part": "people-card",
            div { "part": "people-section-head",
                span { "Shareable link" }
            }
            input {
                "part": "people-input",
                "data-kind": "mono",
                r#type: "text",
                readonly: true,
                "aria-label": "Generated invite link",
                value: "{link}",
            }
            div { "part": "drawers-actions",
                Button {
                    variant: ButtonVariant::Outline,
                    size: ButtonSize::Sm,
                    onclick: move |()| browser.dispatch(Event::CopyInviteLink),
                    if copied { "Copied" } else { "Copy link" }
                }
            }
            p { "part": "drawers-detail",
                "Share this link privately. Anyone with it can ask to join; you approve each request."
            }
        }
    }
}

#[component]
fn ActiveInviteLinks(
    browser: Browser,
    drawer: DrawerId,
    invites: InvitesLoad,
    busy: bool,
) -> Element {
    rsx! {
        section { "part": "people-section", "aria-label": "Active invite links",
            div { "part": "people-section-head",
                span { "Active links" }
            }
            match invites {
                InvitesLoad::Loading => rsx! { p { role: "status", "Loading invite links…" } },
                InvitesLoad::NotManager => rsx! {
                    p { role: "status", "Only drawer managers can manage invite links." }
                },
                InvitesLoad::Failed(error) => rsx! {
                    Alert { status: Status::Warning, title: "Links unavailable", "{error}" }
                },
                InvitesLoad::Ready(list) => {
                    let active: Vec<InviteView> = list
                        .iter()
                        .filter(|invite| invite.status == InviteRecordStatus::Open)
                        .cloned()
                        .collect();
                    let closed: Vec<InviteView> = list
                        .iter()
                        .filter(|invite| invite.status != InviteRecordStatus::Open)
                        .cloned()
                        .collect();
                    rsx! {
                        if active.is_empty() {
                            p { role: "status", "No active invite links yet." }
                        } else {
                            div { "part": "people-list",
                                for invite in active {
                                    InviteRow {
                                        key: "{invite.invite_drawer}",
                                        browser: browser.clone(),
                                        drawer,
                                        invite,
                                        busy,
                                    }
                                }
                            }
                        }
                        if !closed.is_empty() {
                            div { "part": "people-section",
                                div { "part": "people-section-head",
                                    span { "Closed links" }
                                }
                                div { "part": "people-list",
                                    for invite in closed {
                                        InviteRow {
                                            key: "closed-{invite.invite_drawer}",
                                            browser: browser.clone(),
                                            drawer,
                                            invite,
                                            busy,
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn InviteRow(browser: Browser, drawer: DrawerId, invite: InviteView, busy: bool) -> Element {
    let open = invite.status == InviteRecordStatus::Open;
    let role = grant_role_label(&invite.grant_role);
    let invite_drawer = invite.invite_drawer;
    let mut detail = format!(
        "{} admitted · {} waiting",
        invite.admitted_count,
        invite.pending_bids.len()
    );
    if let Some(expiry) = invite.expires_at.filter(|_| open) {
        detail = format!("{detail} · until {}", expiry.strftime("%Y-%m-%d"));
    }
    rsx! {
        div { "part": "people-row",
            div { "part": "people-main",
                span { "part": "people-name", "{role} · {short(invite_drawer)}" }
                span { "part": "drawers-detail", "{detail}" }
            }
            if open {
                Button {
                    variant: ButtonVariant::Ghost,
                    size: ButtonSize::Sm,
                    disabled: busy,
                    label: "Close invite {short(invite_drawer)}",
                    onclick: move |()| {
                        browser.dispatch(Event::ManageInvite {
                            drawer,
                            action: InviteAction::Close { invite_drawer },
                        });
                    },
                    "Close link"
                }
            } else {
                Chip { label: invite_status_label(&invite.status) }
            }
        }
    }
}

#[component]
fn BidDetailView(
    browser: Browser,
    state: State,
    drawer: DrawerId,
    pending: Vec<PendingRequest>,
    invite_drawer: DrawerId,
    invite_realm: DrawerId,
) -> Element {
    let found = pending
        .into_iter()
        .find(|req| req.invite_drawer == invite_drawer && req.bid.invite_realm == invite_realm);
    rsx! {
        div { "part": "drawers-actions",
            Button {
                variant: ButtonVariant::Ghost,
                size: ButtonSize::Sm,
                onclick: {
                    let browser = browser.clone();
                    move |()| browser.dispatch(Event::PeopleBack)
                },
                "Back to People"
            }
        }
        if let Some(error) = &state.people.error {
            Alert { status: Status::Danger, title: "Couldn't decide request", "{error}" }
        }
        match found {
            None => rsx! { p { role: "status", "This join request is no longer pending." } },
            Some(req) => {
                let name = bid_name(&req.bid);
                let did = bid_did(&req.bid);
                let offered_group = req.bid.offered_group;
                rsx! {
                    div { "part": "people-card",
                        div { "part": "people-row", style: "border: none; padding: 0;",
                            IdentityGlyph { did: did.clone() }
                            div { "part": "people-main",
                                span { "part": "people-name", "{name}" }
                                span { "part": "drawers-detail", "{grant_role_label(&req.grant_role)}" }
                            }
                        }
                        dl { "part": "drawers-facts",
                            if let Some(did) = &did {
                                div {
                                    dt { "Identity" }
                                    dd { "{did}" }
                                }
                            }
                            div {
                                dt { "Profile" }
                                dd { {verification_label(req.bid.verification, state.people.fetching.contains(&offered_group))} }
                            }
                            div {
                                dt { "Offered key" }
                                dd { "{req.bid.offered_group}" }
                            }
                            div {
                                dt { "Access level" }
                                dd { "{grant_role_label(&req.grant_role)}" }
                            }
                        }
                        if req.bid.verification == VerificationStatus::Unavailable
                            && !state.people.fetching.contains(&offered_group)
                        {
                            div { "part": "drawers-actions",
                                Button {
                                    variant: ButtonVariant::Outline,
                                    size: ButtonSize::Sm,
                                    onclick: {
                                        let browser = browser.clone();
                                        move |()| {
                                            browser.dispatch(Event::FetchProfile {
                                                drawer,
                                                proxy: offered_group,
                                            });
                                        }
                                    },
                                    "Fetch profile"
                                }
                            }
                        }
                        div { "part": "drawers-actions",
                            Button {
                                disabled: state.people.busy || !req.can_admit,
                                onclick: {
                                    let browser = browser.clone();
                                    move |()| {
                                        browser.dispatch(Event::ManageInvite {
                                            drawer,
                                            action: InviteAction::AdmitBid {
                                                invite_drawer,
                                                invite_realm,
                                                grant_role: None,
                                            },
                                        });
                                    }
                                },
                                "Admit"
                            }
                            Button {
                                variant: ButtonVariant::Destructive,
                                disabled: state.people.busy,
                                onclick: {
                                    let browser = browser.clone();
                                    move |()| {
                                        browser.dispatch(Event::ManageInvite {
                                            drawer,
                                            action: InviteAction::RejectBid {
                                                invite_drawer,
                                                invite_realm,
                                            },
                                        });
                                    }
                                },
                                "Decline"
                            }
                        }
                    }
                }
            }
        }
    }
}

#[component]
fn MemberDetailView(
    browser: Browser,
    state: State,
    drawer: DrawerId,
    members: Load<std::rc::Rc<[MemberEntry]>>,
    can_manage: bool,
    proxy: big_cabinet_core::drawer::service::PrincipalKey,
) -> Element {
    let found = members
        .ready()
        .and_then(|list| list.iter().find(|entry| entry.proxy == proxy).cloned());
    rsx! {
        div { "part": "drawers-actions",
            Button {
                variant: ButtonVariant::Ghost,
                size: ButtonSize::Sm,
                onclick: {
                    let browser = browser.clone();
                    move |()| browser.dispatch(Event::PeopleBack)
                },
                "Back to People"
            }
        }
        if let Some(error) = &state.people.error {
            Alert { status: Status::Danger, title: "Couldn't update member", "{error}" }
        }
        match found {
            None => rsx! { p { role: "status", "This person is not listed in this drawer." } },
            Some(member) => {
                let name = member_name(&member);
                let standing = member.standing;
                let removable = state.can_remove(drawer, standing);
                rsx! {
                    div { "part": "people-card",
                        div { "part": "people-row", style: "border: none; padding: 0;",
                            IdentityGlyph { did: member.identity_did.clone() }
                            div { "part": "people-main",
                                span { "part": "people-name", "{name}" }
                                span { "part": "drawers-detail", "{member_standing_label(standing)}" }
                            }
                        }
                        dl { "part": "drawers-facts",
                            if let Some(did) = &member.identity_did {
                                div {
                                    dt { "Identity" }
                                    dd { "{did}" }
                                }
                            }
                            div {
                                dt { "Profile" }
                                dd { {verification_label(member.verification, state.people.fetching.contains(&proxy))} }
                            }
                            div {
                                dt { "Member key" }
                                dd { "{member.proxy}" }
                            }
                        }
                        if member.verification == VerificationStatus::Unavailable
                            && can_manage
                            && !state.people.fetching.contains(&proxy)
                        {
                            div { "part": "drawers-actions",
                                Button {
                                    variant: ButtonVariant::Outline,
                                    size: ButtonSize::Sm,
                                    onclick: {
                                        let browser = browser.clone();
                                        move |()| {
                                            browser.dispatch(Event::FetchProfile {
                                                drawer,
                                                proxy,
                                            });
                                        }
                                    },
                                    "Fetch profile"
                                }
                            }
                        }
                        if standing == MemberStanding::Relay {
                            p { "part": "drawers-detail", "Stores encrypted data · No read access" }
                            {super::hosting::details(&browser, &state, drawer, Some(proxy))}
                        }
                        if removable {
                            div { "part": "drawers-actions",
                                Button {
                                    variant: ButtonVariant::Destructive,
                                    disabled: state.people.busy,
                                    onclick: {
                                        let browser = browser.clone();
                                        move |()| {
                                            browser.dispatch(Event::RemoveMember {
                                                drawer,
                                                who: proxy,
                                                standing,
                                            });
                                        }
                                    },
                                    if state.people.busy {
                                        "Removing…"
                                    } else {
                                        "Remove from drawer"
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Adaptive sheet for opening an invite link and manually requesting to join a drawer.
#[component]
fn JoinSheet(browser: Browser) -> Element {
    let state = use_state(&browser);
    let join = &state.join;

    rsx! {
        Shell { state: "join", title: "Join a drawer".to_owned(),
            if let Some(_submitted) = &join.submitted {
                Alert { status: Status::Success, title: "Request sent",
                    p { "Waiting for a drawer manager to approve your request. Once admitted, the drawer appears in your list automatically." }
                }
                div { "part": "drawers-actions",
                    Button {
                        variant: ButtonVariant::Outline,
                        onclick: {
                            let browser = browser.clone();
                            move |()| browser.dispatch(Event::ResetJoin)
                        },
                        "Join another drawer"
                    }
                }
            } else {
                label { "part": "people-field-label",
                    span { "Invite link" }
                    input {
                        "part": "people-input",
                        "data-kind": "mono",
                        r#type: "text",
                        "aria-label": "Invite link",
                        placeholder: "Paste an invite link…",
                        readonly: join.opening || join.submitting,
                        value: "{join.link}",
                        oninput: {
                            let browser = browser.clone();
                            move |event| browser.dispatch(Event::JoinLinkTyped(event.value()))
                        },
                    }
                }
                div { "part": "drawers-actions",
                    Button {
                        variant: ButtonVariant::Outline,
                        disabled: join.opening || join.submitting || join.link.trim().is_empty(),
                        onclick: {
                            let browser = browser.clone();
                            move |()| browser.dispatch(Event::PreviewInvite)
                        },
                        if join.opening { "Opening…" } else { "Open link" }
                    }
                }

                if join.opening {
                    p { role: "status", "Checking invite link…" }
                }

                if let Some(error) = &join.error {
                    Alert { status: Status::Danger, title: "Couldn't send request", "{error}" }
                }

                if let Some(preview) = &join.preview {
                    match preview {
                        Err(error) => rsx! {
                            Alert { status: Status::Warning, title: "Couldn't open invite", "{error}" }
                        },
                        Ok(opened) => {
                            let title = opened
                                .invite
                                .notice
                                .title
                                .clone()
                                .unwrap_or_else(|| "Shared drawer".to_owned());
                            let summary = opened.invite.notice.summary.clone();
                            let open = opened.invite.status == InviteDocStatus::Open;
                            rsx! {
                                div { "part": "people-card",
                                    div { "part": "people-section-head",
                                        span { "Invitation preview" }
                                        Chip {
                                            label: if open { "Open" } else { "Closed" },
                                            status: (!open).then_some(Status::Warning),
                                        }
                                    }
                                    span { "part": "people-name", "{title}" }
                                    if let Some(summary) = summary {
                                        p { "part": "drawers-detail", "{summary}" }
                                    }
                                    if open {
                                        JoinName {
                                            browser: browser.clone(),
                                            profile: state.profile_name().map(str::to_owned),
                                            join_as: join.join_as,
                                            name: join.display_name.clone(),
                                            busy: join.submitting,
                                        }
                                        div { "part": "drawers-actions",
                                            Button {
                                                disabled: join.submitting,
                                                onclick: {
                                                    let browser = browser.clone();
                                                    move |()| browser.dispatch(Event::SubmitJoinBid)
                                                },
                                                if join.submitting {
                                                    "Sending request…"
                                                } else {
                                                    "Request to join"
                                                }
                                            }
                                        }
                                    } else {
                                        p { "part": "drawers-detail", "This invite link is no longer accepting join requests." }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Whom the request is from: this node's own profile, or a name for this drawer alone.
#[component]
fn JoinName(
    browser: Browser,
    profile: Option<String>,
    join_as: JoinAs,
    name: String,
    busy: bool,
) -> Element {
    let own = join_as == JoinAs::Profile;
    let choice = |to: JoinAs, label: &'static str| {
        let browser = browser.clone();
        rsx! {
            Button {
                variant: ButtonVariant::Outline,
                size: ButtonSize::Sm,
                pressed: Some(join_as == to),
                disabled: busy,
                onclick: move |()| browser.dispatch(Event::JoinAs(to)),
                "{label}"
            }
        }
    };
    rsx! {
        div { "part": "drawers-actions", role: "group", "aria-label": "Join as",
            {choice(JoinAs::Profile, "My profile")}
            {choice(JoinAs::Stated, "Just a name")}
        }
        if let Some(profile) = profile.filter(|_| own) {
            p { "part": "people-name", "Joining as {profile}" }
        } else {
            label { "part": "people-field-label",
                span { "Your name (optional)" }
                input {
                    "part": "people-input",
                    r#type: "text",
                    "aria-label": "Your name",
                    placeholder: "How they'll see you",
                    readonly: busy,
                    value: "{name}",
                    oninput: {
                        let browser = browser.clone();
                        move |event| browser.dispatch(Event::JoinNameTyped(event.value()))
                    },
                }
            }
        }
        p { "part": "drawers-detail",
            if own {
                "Your profile has its own key, so managers can check that it's you. Whoever manages two of your drawers can tell you're the same person."
            } else {
                "Managers see this name for this drawer only, and nothing proves it."
            }
        }
    }
}

/// How far a name is proven, as it is told to a manager.
fn verification_label(status: VerificationStatus, fetching: bool) -> &'static str {
    match status {
        VerificationStatus::Verified => "Verified. The profile's key signed for this person",
        VerificationStatus::ProfileOnly | VerificationStatus::Claimed => "Not verified",
        VerificationStatus::Invalid => "Not valid. This profile isn't this person's",
        VerificationStatus::Unavailable if fetching => "Fetching…",
        VerificationStatus::Unavailable => "Couldn't be read yet",
        VerificationStatus::NotPresented => "None selected",
    }
}

/// Adaptive sheet showing pending join requests across every drawer this device manages.
#[component]
fn RequestsSheet(browser: Browser) -> Element {
    let state = use_state(&browser);
    let requests = state.all_pending_requests();
    rsx! {
        Shell { state: "requests", title: "Join requests".to_owned(),
            if let Some(error) = &state.people.error {
                Alert { status: Status::Danger, title: "Couldn't decide request", "{error}" }
            }
            if requests.is_empty() {
                p { role: "status", "No pending join requests." }
            } else {
                div { "part": "people-list",
                    for req in requests {
                        div {
                            key: "all-{req.drawer}-{req.invite_drawer}-{req.bid.invite_realm}",
                            "part": "people-section",
                            div { "part": "people-section-head",
                                span {
                                    {drawer_name(state.drawer(req.drawer), req.drawer)}
                                }
                                Button {
                                    variant: ButtonVariant::Ghost,
                                    size: ButtonSize::Sm,
                                    onclick: {
                                        let browser = browser.clone();
                                        let drawer = req.drawer;
                                        move |()| {
                                            browser.show_place(Destination::Drawer(drawer));
                                        }
                                    },
                                    "Open drawer"
                                }
                            }
                            PendingRequestRow {
                                browser: browser.clone(),
                                request: req,
                                busy: state.people.busy,
                                show_drawer: true,
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Leading identity/DID-kind glyph slot, sized consistently for future presence indicators.
#[component]
fn IdentityGlyph(did: Option<String>) -> Element {
    let kind = did_kind(did.as_deref());
    rsx! {
        span {
            "part": "people-glyph",
            "data-kind": kind,
            "aria-hidden": "true",
            match kind {
                "did-web" => rsx! {
                    svg { width: "16", height: "16", view_box: "0 0 24 24", fill: "none", stroke: "currentColor", stroke_width: "2",
                        circle { cx: "12", cy: "12", r: "9" }
                        path { d: "M3 12h18M12 3a14 14 0 0 1 0 18M12 3a14 14 0 0 0 0 18" }
                    }
                },
                "did-plc" | "did" => rsx! {
                    svg { width: "16", height: "16", view_box: "0 0 24 24", fill: "none", stroke: "currentColor", stroke_width: "2",
                        path { d: "M12 3l7 4v5c0 4.5-3 7.5-7 9-4-1.5-7-4.5-7-9V7l7-4z" }
                        path { d: "M9 12l2 2 4-4" }
                    }
                },
                "did-key" => rsx! {
                    svg { width: "16", height: "16", view_box: "0 0 24 24", fill: "none", stroke: "currentColor", stroke_width: "2",
                        circle { cx: "8", cy: "12", r: "4" }
                        path { d: "M12 12h9M18 12v3M21 12v2" }
                    }
                },
                _ => rsx! {
                    svg { width: "16", height: "16", view_box: "0 0 24 24", fill: "none", stroke: "currentColor", stroke_width: "2",
                        circle { cx: "12", cy: "8", r: "4" }
                        path { d: "M4 20c1.5-3.5 4.5-5 8-5s6.5 1.5 8 5" }
                    }
                },
            }
        }
    }
}

fn did_kind(did: Option<&str>) -> &'static str {
    match did {
        Some(value) if value.starts_with("did:web:") => "did-web",
        Some(value) if value.starts_with("did:plc:") => "did-plc",
        Some(value) if value.starts_with("did:key:") => "did-key",
        Some(_) => "did",
        None => "person",
    }
}

fn bid_name(bid: &InviteBidView) -> String {
    bid.display_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map_or_else(|| short(bid.offered_group), str::to_owned)
}

fn bid_did(bid: &InviteBidView) -> Option<String> {
    match bid
        .identity
        .as_ref()
        .map(|identity: &Identity| &identity.method)
    {
        Some(IdentityMethod::Did(did)) => Some(did.did.clone()),
        _ => None,
    }
}

fn member_name(member: &MemberEntry) -> String {
    member
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map_or_else(|| short(member.proxy), str::to_owned)
}

fn standing_rank(standing: MemberStanding) -> u8 {
    match standing {
        MemberStanding::Owner => 0,
        MemberStanding::MemberManager => 1,
        MemberStanding::Curator => 2,
        MemberStanding::MemberEdit => 3,
        MemberStanding::MemberRead => 4,
        MemberStanding::Relay => 5,
        MemberStanding::None => 6,
    }
}

#[test]
fn hosting_standing_is_not_a_transport_relay_or_an_agreement() {
    assert_eq!(member_standing_label(MemberStanding::Relay), "Mother node");
    assert_eq!(member_standing_label(MemberStanding::None), "Removed");
}

fn member_standing_label(standing: MemberStanding) -> &'static str {
    match standing {
        MemberStanding::Owner => "Owner",
        MemberStanding::MemberManager => "Manager",
        MemberStanding::Curator | MemberStanding::MemberEdit => "Can edit",
        MemberStanding::MemberRead => "Can read",
        MemberStanding::Relay => "Mother node",
        MemberStanding::None => "Removed",
    }
}

fn grant_role_label(role: &InviteGrantRole) -> &'static str {
    match role.known() {
        Some(KnownInviteGrantRole::MemberRead) => "Can read",
        Some(KnownInviteGrantRole::MemberEdit | KnownInviteGrantRole::Curator) => "Can edit",
        Some(KnownInviteGrantRole::MemberManager) => "Manager",
        Some(KnownInviteGrantRole::Relay) => "Mother node",
        None => "Member",
    }
}

fn invite_status_label(status: &InviteRecordStatus) -> &'static str {
    match status {
        InviteRecordStatus::Open => "Open",
        InviteRecordStatus::Closed => "Closed",
        InviteRecordStatus::Expired => "Expired",
        InviteRecordStatus::Unknown(_) => "Inactive",
    }
}

pub(super) fn requests_summary(count: usize) -> String {
    format!("{} waiting", plural(count, "join request"))
}
