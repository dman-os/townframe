//! What the shell does with one document on purpose: list what it holds, read one value, write a
//! note. A board does none of this.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::rc::Rc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dmeta::Uuid7;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::CreateDoc;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::ListDatums;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::doc::WriteDatums;
use big_cabinet_core::doc::WriteMode;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::ChangeMembers;
use big_cabinet_core::drawer::service::ChangeProfile;
use big_cabinet_core::drawer::service::CreateDrawer;
use big_cabinet_core::drawer::service::DescribeProfile;
use big_cabinet_core::drawer::service::DismissDrawer;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::FetchProfile;
use big_cabinet_core::drawer::service::HostScope;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::MemberChange;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::service::MintHostCapability;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::OwnProfile;
use big_cabinet_core::drawer::service::PrincipalKey;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::InviteNoticeTier;
use big_cabinet_core::invite::KnownInviteGrantRole;
use clay_cabinet::RowKey;
use daytxt_views::Note;
use serde_json::Value;
use service_core_rs::ClientError;

use crate::browser::BrowseError;
use crate::browser::Session;
use crate::browser::session::Visit;
use crate::browser::session::node;
use crate::browser::state::Bidder;

/// A document at one set of heads: every datum it holds and its version, and the value of the one
/// that was asked for, if one was.
#[derive(Debug, Clone, PartialEq)]
pub struct DocumentRead {
    pub heads: Vec<ChangeHash>,
    pub datums: BTreeMap<DatumKey, DatumVersion>,
    pub value: Option<DatumRead>,
}

/// The kind of datum the shell writes and edits.
pub fn note_kind() -> DatumTag {
    DatumTag::new(Note::ID).expect("a datum id is a datum tag")
}

/// Where a note the shell creates keeps its text.
pub fn main_note() -> DatumKey {
    DatumKey::from_text(Note::ID, "main").expect("a well-formed datum key")
}

/// `text` in place of the text of `over`, a note as it was read. Whatever else the stored note
/// carries stays, a field this build does not know among it.
pub fn note_value(text: &str, over: Option<&Value>) -> Value {
    let mut value = over
        .cloned()
        .unwrap_or_else(|| serde_json::json!({ "$type": Note::ID }));
    value["value"] = text.into();
    value
}

/// The text of `value`, if it is a note.
pub fn note_text(value: &Value) -> Option<String> {
    serde_json::from_value::<Note>(value.clone())
        .ok()
        .map(|note| note.value)
}

/// What a list calls a note: the first line of its text that has anything on it.
fn first_line(value: &Value) -> Option<Rc<str>> {
    let text = note_text(value)?;
    let line = text.lines().map(str::trim).find(|line| !line.is_empty())?;
    Some(line.chars().take(TITLE_CHARS).collect::<String>().into())
}

/// More than a row shows on the widest window, and little enough that a note written as one long
/// line does not put its whole text in every row.
const TITLE_CHARS: usize = 120;

impl Visit {
    /// The titles of `notes`. A note that cannot be read has none: its row shows its id, and
    /// opening it says what is wrong.
    pub(super) async fn titles(
        &self,
        notes: BTreeMap<DocId, BTreeSet<DatumKey>>,
    ) -> BTreeMap<RowKey, Option<Rc<str>>> {
        let reads = notes.into_iter().map(|(doc, keys)| async move {
            let read = self
                .operator()
                .call(ReadDatums {
                    capability: self.capability(),
                    doc_id: doc.clone(),
                    at: At::Current,
                    datums: Some(keys.clone()),
                    optimistic: false,
                })
                .await;
            let mut datums = read.map_or_else(|_| BTreeMap::new(), |read| read.datums);
            keys.into_iter()
                .map(|key| {
                    let title = match datums.remove(&key) {
                        Some(DatumRead::Accepted { value, .. }) => first_line(&value),
                        _ => None,
                    };
                    ((doc.clone(), key), title)
                })
                .collect::<Vec<_>>()
        });
        futures::future::join_all(reads)
            .await
            .into_iter()
            .flatten()
            .collect()
    }
}

impl Session {
    /// A docs handle that reaches one drawer and nothing else.
    pub(super) async fn docs_handle(
        &self,
        drawer: DrawerId,
        reach: DrawerReach,
    ) -> Result<CapId, BrowseError> {
        let handle = self
            .operator()
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    // The docs service names a drawer by its node's key, spelled as a document id.
                    drawers: [(DocId::new(drawer.node().0), reach)].into(),
                    ..DocScope::default()
                },
            })
            .await
            .map_err(node)?;
        Ok(handle.capability_id)
    }

    /// Lists what `doc` holds and, with a `key`, reads that one value at the same heads.
    ///
    /// The handle reaches `drawer` alone, so a document the drawer does not list is refused however
    /// else the operator could reach it.
    pub async fn document(
        &self,
        drawer: DrawerId,
        doc: &DocId,
        key: Option<&DatumKey>,
        at: At,
    ) -> Result<DocumentRead, BrowseError> {
        let capability = self
            .docs_handle(
                drawer,
                DrawerReach {
                    access: DrawerAccess::Read,
                    read: DatumKinds::All,
                    write: DatumKinds::Only(BTreeSet::new()),
                },
            )
            .await?;
        let listing = self
            .operator()
            .call(ListDatums {
                capability,
                doc_id: doc.clone(),
                at,
                with_authors: false,
            })
            .await
            .map_err(docs)?;
        let value = match key {
            None => None,
            Some(key) => self
                .operator()
                .call(ReadDatums {
                    capability,
                    doc_id: doc.clone(),
                    // The heads that were listed: a write between the two calls would otherwise put
                    // one version's value beside another's.
                    at: At::Heads(listing.heads.clone()),
                    datums: Some([key.clone()].into()),
                    optimistic: false,
                })
                .await
                .map_err(docs)?
                .datums
                .remove(key),
        };
        Ok(DocumentRead {
            heads: listing.heads,
            datums: listing.datums,
            value,
        })
    }

    /// Founds a drawer that takes every kind of document.
    pub async fn create_drawer(&self) -> Result<DrawerId, BrowseError> {
        let created = self
            .operator()
            .call(CreateDrawer {
                capability: None,
                command: fresh_command("drawer"),
                accepts: None,
            })
            .await
            .map_err(drawers_err)?;
        self.invalidate_drawers();
        Ok(created.drawer)
    }

    /// Creates a new, empty owned document in `drawer`.
    pub async fn put_document(&self, drawer: DrawerId) -> Result<DocId, BrowseError> {
        let placement = format!("owned {}", DocId::new(drawer.node().0));
        let handle = self
            .operator()
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    create: [placement.clone()].into(),
                    ..DocScope::default()
                },
            })
            .await
            .map_err(node)?;
        let receipt = self
            .operator()
            .call(CreateDoc {
                capability: handle.capability_id,
                command: fresh_command("doc"),
                placement,
                datums: BTreeMap::new(),
            })
            .await
            .map_err(docs)?;
        self.invalidate_drawers();
        Ok(receipt.doc_id)
    }

    /// Writes `value` as `key` of `doc`, as long as the datum is still at `base`: the default version
    /// for one that does not exist yet. The handle it uses reaches that one kind of datum. [`BrowseError::Conflict`] otherwise, with
    /// nothing written.
    pub async fn write_datum(
        &self,
        drawer: DrawerId,
        doc: &DocId,
        key: &DatumKey,
        value: Value,
        base: DatumVersion,
    ) -> Result<(), BrowseError> {
        let kind = DatumKinds::Only([key.tag().clone()].into());
        let capability = self
            .docs_handle(
                drawer,
                DrawerReach {
                    access: DrawerAccess::Write,
                    read: kind.clone(),
                    write: kind,
                },
            )
            .await?;
        self.operator()
            .call(WriteDatums {
                capability,
                command: None,
                drawer,
                doc_id: doc.clone(),
                mode: WriteMode::IfDatumsUnchanged {
                    datums: [(key.clone(), base)].into(),
                },
                set: [(key.clone(), value)].into(),
                remove: BTreeSet::new(),
            })
            .await
            .map_err(docs)?;
        Ok(())
    }

    /// A drawer-service handle narrowed to one drawer and one access level.
    async fn host_handle(
        &self,
        drawer: DrawerId,
        access: DrawerAccess,
    ) -> Result<CapId, BrowseError> {
        let handle = self
            .operator()
            .call(MintHostCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: HostScope {
                    drawers: [(drawer, access)].into(),
                    create: false,
                    drawer_steward: false,
                },
            })
            .await
            .map_err(drawers_err)?;
        Ok(handle.capability_id)
    }

    /// Dismisses a drawer the operator no longer stands in.
    pub async fn dismiss_drawer(&self, drawer: DrawerId) -> Result<(), BrowseError> {
        let capability = self.host_handle(drawer, DrawerAccess::Write).await?;
        self.operator()
            .call(DismissDrawer { capability, drawer })
            .await
            .map_err(drawers_err)?;
        self.invalidate_drawers();
        Ok(())
    }

    /// Removes `who` from the Keyline role matching their current `standing` in `drawer`.
    pub async fn remove_member(
        &self,
        drawer: DrawerId,
        who: PrincipalKey,
        standing: MemberStanding,
    ) -> Result<(), BrowseError> {
        let change = match standing {
            MemberStanding::MemberRead | MemberStanding::MemberEdit => {
                MemberChange::RemoveMember { who }
            }
            MemberStanding::Curator => MemberChange::RemoveCurator { who },
            MemberStanding::MemberManager => MemberChange::RemoveMemberManager { who },
            MemberStanding::Relay => MemberChange::RemoveRelay { who },
            MemberStanding::Owner | MemberStanding::None => return Err(BrowseError::Denied),
        };
        let capability = self.host_handle(drawer, DrawerAccess::Admin).await?;
        self.operator()
            .call(ChangeMembers {
                capability,
                drawer,
                change,
            })
            .await
            .map_err(drawers_err)?;
        self.invalidate_members(drawer);
        self.invalidate_drawers();
        Ok(())
    }

    /// Issues a reusable invite link for `drawer`.
    pub async fn issue_invite(
        &self,
        drawer: DrawerId,
        grant_role: KnownInviteGrantRole,
        title: Option<String>,
        summary: Option<String>,
        base_url: Option<String>,
    ) -> Result<IssuedInvite, BrowseError> {
        let tier = if summary.is_some() {
            InviteNoticeTier::Detailed
        } else if title.is_some() {
            InviteNoticeTier::Titled
        } else {
            InviteNoticeTier::Minimal
        };
        let issued = self
            .operator()
            .call(IssueInvite {
                capability: None,
                drawer,
                grant_role,
                notice: InviteNotice {
                    tier,
                    title,
                    summary,
                    extra: Default::default(),
                },
                expires_at: None,
                base_url,
                host: None,
            })
            .await
            .map_err(drawers_err)?;
        self.invalidate_invites(drawer);
        Ok(issued)
    }

    /// Fetches the read-only preview of an invite link without submitting a bid.
    pub async fn open_invite(&self, invite_link: String) -> Result<OpenedInvite, BrowseError> {
        self.operator()
            .call(OpenInvite {
                capability: None,
                invite_link,
            })
            .await
            .map_err(drawers_err)
    }

    /// The profile of this node's own person, if it has made one.
    pub async fn own_profile(&self) -> Result<Option<OwnProfile>, BrowseError> {
        let described = self
            .operator()
            .call(DescribeProfile { capability: None })
            .await
            .map_err(drawers_err)?;
        Ok(described.profile)
    }

    /// Bring the profile that `proxy` presented to `drawer` here, which can take a minute.
    pub async fn fetch_profile(
        &self,
        drawer: DrawerId,
        proxy: PrincipalKey,
    ) -> Result<(), BrowseError> {
        self.operator()
            .call(FetchProfile {
                capability: None,
                drawer,
                proxy,
            })
            .await
            .map_err(drawers_err)?;
        self.invalidate_invites(drawer);
        self.invalidate_members(drawer);
        Ok(())
    }

    /// Submits a join request (bid) for an invite link.
    pub async fn submit_invite_bid(
        &self,
        invite_link: String,
        bidder: Bidder,
    ) -> Result<SubmittedInviteBid, BrowseError> {
        let (present_profile, display_name) = match bidder {
            Bidder::Stated { name } => (false, name),
            Bidder::Profile { name } => {
                if name.is_some() {
                    self.operator()
                        .call(ChangeProfile {
                            capability: None,
                            display_name: name,
                            description: None,
                        })
                        .await
                        .map_err(drawers_err)?;
                }
                (true, None)
            }
        };
        let submitted = self
            .operator()
            .call(SubmitInviteBid {
                present_profile,
                capability: None,
                invite_link,
                display_name,
                identity: None,
            })
            .await
            .map_err(drawers_err)?;
        self.invalidate_drawers();
        Ok(submitted)
    }

    /// Admits or declines a pending bid, or closes an invite link.
    pub async fn manage_invite(
        &self,
        drawer: DrawerId,
        action: InviteAction,
    ) -> Result<(), BrowseError> {
        self.operator()
            .call(ManageInvite {
                capability: None,
                drawer,
                action,
            })
            .await
            .map_err(drawers_err)?;
        self.invalidate_invites(drawer);
        self.invalidate_members(drawer);
        self.invalidate_drawers();
        Ok(())
    }
}

pub(super) fn fresh_command(prefix: &str) -> CommandId {
    CommandId::try_from(format!("{prefix}-{}", Uuid7::new()))
        .expect("a uuid7 command id fits within 256 bytes")
}

/// The docs service's refusals that say something of their own to a reader.
pub(super) fn docs(error: ClientError<DocsError>) -> BrowseError {
    match error {
        ClientError::Method(DocsError::Denied) => BrowseError::Denied,
        ClientError::Method(DocsError::DocNotFound { .. }) => BrowseError::NotHere,
        ClientError::Method(DocsError::Conflict { .. }) => BrowseError::Conflict,
        other => node(other),
    }
}

/// The drawers service's refusals mapped to browser errors.
pub(super) fn drawers_err(error: ClientError<DrawersError>) -> BrowseError {
    match error {
        ClientError::Method(DrawersError::Denied) => BrowseError::Denied,
        ClientError::Method(DrawersError::UnknownDrawer(_)) => BrowseError::UnknownDrawer,
        other => node(other),
    }
}
