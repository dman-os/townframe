//! The requests the Lab sends as a guest, for the node methods whose request the host binds a
//! capability to.
//!
//! A guest holds no capability: its host binds the micro's live handle to each call, and its
//! egress refuses a request that names one. So each form here is the node's request without that
//! one field, answering and failing as the original does. A method whose `capability`
//! is optional can also be sent as its own type with `capability: None`.
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use clay_mdk::method_core::Method;
use clay_mdk::method_core::XrpcMethod;
use serde::Deserialize;
use serde::Serialize;

macro_rules! guest_forms {
    ($(
        $(#[$doc:meta])*
        $name:ident for $original:ty { $($(#[$field_meta:meta])* $field:ident: $ty:ty,)* }
    )*) => { $(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(rename_all = "camelCase")]
        pub(super) struct $name {
            $($(#[$field_meta])* pub(super) $field: $ty,)*
        }

        impl Method for $name {
            type Output = <$original as Method>::Output;
            type Error = <$original as Method>::Error;
            const XRPC: XrpcMethod = <$original as Method>::XRPC;
        }
    )* };
}

guest_forms! {
    /// Founds a document at `placement` holding `datums`: the owner's new note.
    CreateDoc for doc::CreateDoc {
        command: doc::CommandId,
        placement: String,
        datums: BTreeMap<DatumKey, serde_json::Value>,
    }

    ChangeMembers for service::ChangeMembers {
        drawer: DrawerRef,
        #[serde(flatten)]
        change: service::MemberChange,
    }

    /// Who is in `drawer`. Declared for the operator to grant; no panel of the Lab asks it yet.
    #[cfg_attr(not(test), expect(dead_code))]
    ListMembers for service::ListMembers {
        #[serde(flatten)]
        drawer: DrawerRef,
    }

    DismissDrawer for service::DismissDrawer {
        drawer: DrawerId,
    }

    WriteDatums for doc::WriteDatums {
        drawer: DrawerId,
        doc_id: DocId,
        mode: doc::WriteMode,
        set: BTreeMap<DatumKey, serde_json::Value>,
    }

    ReadDatums for doc::ReadDatums {
        doc_id: DocId,
        at: doc::At,
        datums: BTreeSet<DatumKey>,
    }

    PollDatums for doc::PollDatums {
        predicate: Predicate,
        datums: DatumSelection,
        after: u64,
        hold_ms: u32,
    }
}
