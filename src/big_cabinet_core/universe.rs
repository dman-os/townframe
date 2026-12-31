use std::sync::LazyLock;

use crate::anchoring;
use crate::datum::Declaration;
use crate::datum::Universe;
use crate::dmeta::BranchPath;
use crate::dmeta::Dmeta;
use crate::doc_ticket::DocTicket;
use crate::doc_ticket::PrekeyBundleAccess;
use crate::dpath::DpathClaim;
use crate::drawer::DocItem;
use crate::drawer::Drawer;
use crate::drawer::DrawerChildEntry;
use crate::drawer::DrawerDocEntry;
use crate::drawer::DrawerEntryRemoval;
use crate::drawer::DrawerItem;
use crate::drawer::DrawerMetaDoc;
use crate::drawer::DrawerRoster;
use crate::drawer::DrawerRosterShard;
use crate::drawer::DrawerSuccessor;
use crate::drawer::GoneChange;
use crate::drawer::KnownDrawerEntry;
use crate::drawer::NoShare;
use crate::drawer::PutChange;
use crate::drawer::SelfDocLayout;
use crate::drawer::ShareGrant;
use crate::drawer::SingleGroupLayout;
use crate::drawer::node::DrawerDescriptor;
use crate::invite::Invite;
use crate::invite::InviteAdmission;
use crate::invite::InviteBid;
use crate::invite::InviteRecord;
use crate::profile::DidKeyAttestation;
use crate::profile::Profile;
use crate::text::TextDatum;

/// The datums Cabinet itself maintains. A schema repository registers them before any embedder's,
/// so an embedder cannot shadow one.
pub static UNIVERSE: LazyLock<Universe> = LazyLock::new(|| {
    Universe::collect([
        Declaration::of::<Dmeta>().expect("dmeta is a well-formed datum declaration"),
        Declaration::of::<BranchPath>().expect("branch is a well-formed datum declaration"),
        Declaration::of::<DpathClaim>().expect("dpath is a well-formed datum declaration"),
        Declaration::of::<Drawer>().expect("drawer is a well-formed datum declaration"),
        // A published union's members are carried as their own lexicons at admission, whether or
        // not the union is open.
        Declaration::of::<SelfDocLayout>()
            .expect("self-doc layout is a well-formed member declaration"),
        Declaration::of::<SingleGroupLayout>()
            .expect("single-group layout is a well-formed member declaration"),
        Declaration::of::<DrawerRoster>()
            .expect("drawer roster is a well-formed datum declaration"),
        Declaration::of::<DrawerRosterShard>()
            .expect("drawer roster shard is a well-formed datum declaration"),
        Declaration::of::<DrawerDocEntry>()
            .expect("drawer doc entry is a well-formed datum declaration"),
        Declaration::of::<DrawerChildEntry>()
            .expect("drawer child entry is a well-formed datum declaration"),
        Declaration::of::<DrawerEntryRemoval>()
            .expect("drawer entry removal is a well-formed datum declaration"),
        Declaration::of::<DrawerMetaDoc>()
            .expect("drawer meta doc is a well-formed datum declaration"),
        Declaration::of::<KnownDrawerEntry>()
            .expect("known drawer entry is a well-formed datum declaration"),
        Declaration::of::<DrawerDescriptor>()
            .expect("drawer descriptor is a well-formed datum declaration"),
        Declaration::of::<DrawerSuccessor>()
            .expect("drawer successor is a well-formed datum declaration"),
        // The collection API's service-union members. The unions themselves are service types, not
        // stored datums, but a published union's refs must be NSIDs, so each member publishes its
        // own lexicon under the entries authority (see `drawer::entries::MEMBER_AUTHORITY`).
        Declaration::of::<DocItem>().expect("doc item is a well-formed member declaration"),
        Declaration::of::<DrawerItem>().expect("drawer item is a well-formed member declaration"),
        Declaration::of::<NoShare>().expect("no share is a well-formed member declaration"),
        Declaration::of::<ShareGrant>().expect("share grant is a well-formed member declaration"),
        Declaration::of::<PutChange>().expect("put change is a well-formed member declaration"),
        Declaration::of::<GoneChange>().expect("gone change is a well-formed member declaration"),
        Declaration::of::<Invite>().expect("invite is a well-formed datum declaration"),
        Declaration::of::<InviteBid>().expect("invite bid is a well-formed datum declaration"),
        Declaration::of::<InviteRecord>()
            .expect("invite record is a well-formed datum declaration"),
        Declaration::of::<InviteAdmission>()
            .expect("invite admission is a well-formed datum declaration"),
        Declaration::of::<Profile>().expect("profile is a well-formed datum declaration"),
        Declaration::of::<TextDatum>().expect("text is a well-formed datum declaration"),
        Declaration::of::<DidKeyAttestation>()
            .expect("did:key attestation is a well-formed member declaration"),
        Declaration::of::<DocTicket>().expect("doc ticket is a well-formed datum declaration"),
        Declaration::of::<PrekeyBundleAccess>()
            .expect("prekey bundle access is a well-formed member declaration"),
        Declaration::of::<anchoring::DrawerAnchor>()
            .expect("drawer anchor is a well-formed datum declaration"),
        Declaration::of::<anchoring::NodeTicket>()
            .expect("node ticket is a well-formed datum declaration"),
        Declaration::of::<anchoring::Identity>()
            .expect("identity is a well-formed datum declaration"),
        Declaration::of::<anchoring::Did>().expect("DID is a well-formed member declaration"),
        Declaration::of::<anchoring::DrawerMember>()
            .expect("drawer member is a well-formed datum declaration"),
        Declaration::of::<anchoring::Contact>()
            .expect("contact is a well-formed datum declaration"),
        Declaration::of::<anchoring::AnchorOffer>()
            .expect("anchor offer is a well-formed datum declaration"),
        Declaration::of::<anchoring::Anchorship>()
            .expect("anchorship is a well-formed datum declaration"),
    ])
});
