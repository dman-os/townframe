//! The trusted shell's read-only view of drawer hosting.
use std::time::Duration;

use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::anchoring::Status;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::views::Standing;
use big_dispatch_core::node::ListAnchorships;
use dioxus::prelude::*;
use jiff::Timestamp;

use super::micro::Browser;
use super::state::State;
use super::view::short;

/// A display label for this device's request, shared with Settings. A mother's drawer
/// identity is its admitted proxy, not the node principal that answered the request.
pub fn request_status(
    record: &Anchorship,
    drawer: &DrawerRef,
    member: Option<GroupKey>,
) -> Option<&'static str> {
    if record.side != Side::Requester
        || record.drawer != *drawer
        || member.is_some() && record.member != member
    {
        return None;
    }
    Some(match record.status {
        Status::Ended => "Ended",
        Status::Unknown(_) => "Unknown",
        _ if record.expires_at <= Timestamp::now() => "Expired",
        Status::Requested => "Requested",
        Status::Active => "Active",
    })
}

/// Members see the same live standing as People, never another device's private terms.
pub(super) fn details(
    browser: &Browser,
    state: &State,
    drawer: &DrawerRef,
    member: Option<GroupKey>,
) -> Element {
    let Some(view) = state
        .drawer(drawer)
        .filter(|v| !v.realm_default && v.standing != Standing::Lapsed)
    else {
        return rsx! {};
    };
    let members = state.members_for(drawer.drawer);
    let mothers = members
        .ready()
        .into_iter()
        .flat_map(|list| list.iter())
        .filter(|m| m.standing == MemberStanding::Relay);
    // A key change retires the previous request task and its signal together, including
    // when switching between different members or descriptors of the same drawer.
    let key = format!("{}:{}:{member:?}", drawer.drawer, drawer.descriptor);
    rsx! {
        if member.is_none() {
            dl { "part": "drawers-facts",
                for mother in mothers {
                    div { key: "{mother.proxy}",
                        dt { "Mother node" }
                        dd { "{short(mother.proxy)} · Stores encrypted data · No read access" }
                    }
                }
            }
        }
        if view.standing == Standing::Owner {
            Agreements { key: "{key}", browser: browser.clone(), drawer: drawer.clone(), member }
        }
    }
}

#[derive(PartialEq)]
struct Agreement {
    identity: String,
    status: &'static str,
    expiry: String,
    limits: String,
}

impl Agreement {
    fn for_request(
        record: &Anchorship,
        drawer: &DrawerRef,
        member: Option<GroupKey>,
    ) -> Option<Self> {
        let status = request_status(record, drawer, member)?;
        let limits = record.limits;
        let size = if limits.bytes.is_multiple_of(1 << 20) {
            format!("{} MiB", limits.bytes >> 20)
        } else {
            format!("{} bytes", limits.bytes)
        };
        Some(Self {
            identity: short(record.member.unwrap_or(record.counterparty)),
            status,
            expiry: record.expires_at.strftime("%Y-%m-%d %H:%M UTC").to_string(),
            limits: format!(
                "{size} · {} objects · {} concurrent",
                limits.objects, limits.concurrent
            ),
        })
    }
}

#[component]
fn Agreements(browser: Browser, drawer: DrawerRef, member: Option<GroupKey>) -> Element {
    let mut state = use_signal(|| None);
    use_future(move || {
        let session = browser.session().clone();
        let drawer = drawer.clone();
        async move {
            loop {
                let next = session
                    .operator()
                    .call(ListAnchorships {})
                    .await
                    .map(|reply| {
                        reply
                            .anchorships
                            .iter()
                            .filter_map(|entry| {
                                Agreement::for_request(&entry.anchorship, &drawer, member)
                            })
                            .collect::<Vec<_>>()
                    })
                    .map_err(|_| ());
                let changed = state.peek().as_ref() != Some(&next);
                if changed {
                    state.set(Some(next));
                }
                (session.sleep)(Duration::from_secs(3)).await;
            }
        }
    });
    let current = state.read();
    match current.as_ref() {
        None => rsx! { p { role: "status", "Checking hosting…" } },
        Some(Err(())) => {
            rsx! { p { role: "status", "Hosting details unavailable. Trying again…" } }
        }
        Some(Ok(rows)) if rows.is_empty() => rsx! {
            p { "part": "drawers-detail", "No agreement requested on this device." }
        },
        Some(Ok(rows)) => rsx! {
            for row in rows {
                dl { "part": "drawers-facts",
                    div { dt { "Hosting agreement · {row.identity}" } dd { "{row.status}" } }
                    div { dt { "Expires" } dd { "{row.expiry}" } }
                    div {
                        dt { if row.status == "Active" { "Reserved limits" } else { "Requested limits" } }
                        dd { "{row.limits}" }
                    }
                }
            }
            p { "part": "drawers-detail", "Active means hosting was accepted, not that each edit has arrived." }
        },
    }
}

#[cfg(test)]
mod tests {
    use big_cabinet_core::DocId;
    use big_cabinet_core::anchoring::Limits;
    use big_cabinet_core::drawer::node::DrawerId;

    use super::*;

    #[test]
    fn hosting_requires_an_exact_local_request_and_never_displays_unknown_wire_text() {
        let drawer = DrawerRef {
            drawer: DrawerId::new(GroupKey([1; 32])),
            descriptor: DocId::new([2; 32]),
        };
        let member = GroupKey([3; 32]);
        let mut record = Anchorship {
            side: Side::Requester,
            contact: None,
            nodes: vec![],
            counterparty: GroupKey([4; 32]),
            drawer: drawer.clone(),
            member: Some(member),
            status: Status::Active,
            limits: Limits {
                bytes: 17,
                objects: 18,
                concurrent: 2,
            },
            requested_at: Timestamp::UNIX_EPOCH,
            expires_at: Timestamp::MAX,
            introducer: GroupKey([5; 32]),
            device_card: Some("private".into()),
            extra: Default::default(),
        };
        assert_eq!(
            request_status(&record, &drawer, Some(member)),
            Some("Active")
        );
        assert_eq!(
            request_status(&record, &drawer, Some(record.counterparty)),
            None
        );
        record.expires_at = "2099-02-03T16:40:00Z".parse().unwrap();
        let display = Agreement::for_request(&record, &drawer, Some(member)).unwrap();
        assert_eq!(display.identity, short(member));
        assert_eq!(display.limits, "17 bytes · 18 objects · 2 concurrent");
        assert_eq!(display.expiry, "2099-02-03 16:40 UTC");
        let mut other = drawer.clone();
        other.descriptor = DocId::new([6; 32]);
        assert_eq!(request_status(&record, &other, None), None);
        record.side = Side::Host;
        assert_eq!(request_status(&record, &drawer, None), None);
        record.side = Side::Requester;
        record.status = Status::Requested;
        record.member = None;
        assert_eq!(request_status(&record, &drawer, None), Some("Requested"));
        assert_eq!(request_status(&record, &drawer, Some(member)), None);
        record.expires_at = Timestamp::UNIX_EPOCH;
        assert_eq!(request_status(&record, &drawer, None), Some("Expired"));
        record.status = Status::Ended;
        assert_eq!(request_status(&record, &drawer, None), Some("Ended"));
        record.status = Status::Unknown("private".into());
        assert_eq!(request_status(&record, &drawer, None), Some("Unknown"));
    }
}
