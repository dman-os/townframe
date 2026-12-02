//! One router per node (ADR 033 §4): the built-in services claim their declared operations
//! without collisions, and the node info operation is answered through dispatch. The half that
//! invokes a nodule operation beside a built-in one is `dispatch_nodules.rs`.

use super::*;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::WriteReceipt;
use big_dispatch_core::DispatchError;
use big_dispatch_core::DispatchScope;
use big_dispatch_core::MintDispatchCapability;
use big_nodule_core::protocol::NoduleRecord;
use method_core::ByteBody;
use method_core::Method;
use service_utils_rs::ClientError;

/// The operator's root capability narrowed to a dispatch handle that covers `scope` only.
pub(super) async fn narrowed(node: &BigNode, scope: DispatchScope) -> Authorization {
    let operator = Authorization::identity(node.authority.root);
    let capability = node
        .dispatch
        .client
        .call_with(
            RequestContext::root(),
            operator.metadata(),
            MintDispatchCapability {
                capability: None,
                scope,
                rights: Rights::USE | Rights::NARROW,
                subject: None,
            },
        )
        .await
        .unwrap();
    Authorization {
        authority: capability.capability_id,
        signer: operator.signer,
    }
}

pub(super) fn operations(nsids: &[&str]) -> DispatchScope {
    DispatchScope {
        operations: nsids.iter().map(|nsid| (*nsid).to_owned()).collect(),
        ..Default::default()
    }
}

#[tokio::test]
async fn the_built_in_services_claim_their_declared_operations_without_collisions() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let sql = runtime.ephemeral(&[]).unwrap();
    let (node, stop) = BigNode::boot(config(
        Arc::clone(&secrets),
        sql,
    ))
    .await
    .unwrap();
    let router = &node.dispatch.router;
    for (provider_id, expected) in [
        ("builtin:docs", CreateDoc::XRPC.nsid),
        ("builtin:docs", ReadDatums::XRPC.nsid),
        (
            "builtin:drawers",
            big_cabinet_core::drawer::service::CreateDrawer::XRPC.nsid,
        ),
        ("builtin:blobs", big_blobs_core::PutBlob::XRPC.nsid),
        (
            "builtin:authority",
            big_cabinet_core::authority::OpenActor::XRPC.nsid,
        ),
        (
            "builtin:cartridges",
            big_cartridges_core::protocol::PublishCartridgeVersion::XRPC.nsid,
        ),
        (
            "builtin:nodules",
            big_cartridges_core::protocol::InstallCartridge::XRPC.nsid,
        ),
        ("builtin:node", crate::GET_NODE_INFO),
    ] {
        let claimed = router.operations_of(provider_id);
        assert!(
            claimed.iter().any(|nsid| nsid == expected),
            "{provider_id} does not claim {expected}: {claimed:?}"
        );
        // A claim shared with another provider would make the NSID ambiguous: unroutable.
        for nsid in claimed {
            assert_eq!(router.claimants(&nsid), [provider_id], "{nsid}");
        }
    }
    // The methods that introduce authority or manage nodules carry the privileged declaration into
    // their routes, and those that only narrow what the caller presents do not: a nodule's scope,
    // which never holds privilege, reaches exactly the second kind.
    {
        use big_cabinet_core::authority as authority_methods;
        use big_cartridges_core::protocol as cartridge_methods;
        use big_nodule_core::protocol as nodule_methods;
        for (nsid, privileged) in [
            (authority_methods::OpenActor::XRPC.nsid, false),
            (authority_methods::MintCapability::XRPC.nsid, true),
            (authority_methods::AttenuateCapability::XRPC.nsid, false),
            (authority_methods::RetractCapability::XRPC.nsid, false),
            (cartridge_methods::InstallCartridge::XRPC.nsid, true),
            (cartridge_methods::SetCartridgeEnabled::XRPC.nsid, true),
            (cartridge_methods::UninstallCartridge::XRPC.nsid, true),
            (cartridge_methods::SetCartridgeGrant::XRPC.nsid, true),
            (cartridge_methods::ClearCartridgeConfig::XRPC.nsid, true),
            (cartridge_methods::ListCartridgeInstalls::XRPC.nsid, false),
            // Filing a request and awaiting its answer are a cartridge's own and reachable by its
            // routines; answering and listing the answers are the operator's.
            (cartridge_methods::RequestCartridgeGrant::XRPC.nsid, false),
            (
                cartridge_methods::AwaitCartridgeGrantRequest::XRPC.nsid,
                false,
            ),
            (
                cartridge_methods::ListCartridgeGrantRequests::XRPC.nsid,
                true,
            ),
            (
                cartridge_methods::AnswerCartridgeGrantRequest::XRPC.nsid,
                true,
            ),
            (cartridge_methods::ListCartridgeGrants::XRPC.nsid, true),
            (cartridge_methods::AwaitCartridgeGrants::XRPC.nsid, true),
            (cartridge_methods::ResolveCartridgePin::XRPC.nsid, true),
            (nodule_methods::SetNoduleDevTakeover::XRPC.nsid, true),
            (nodule_methods::ListNodules::XRPC.nsid, false),
            (nodule_methods::MintNoduleCapability::XRPC.nsid, false),
            (big_blobs_core::PutBlob::XRPC.nsid, false),
        ] {
            assert_eq!(
                router
                    .resolve(nsid)
                    .unwrap_or_else(|error| panic!("{nsid}: {error:?}"))
                    .privileged,
                privileged,
                "{nsid}"
            );
        }
    }
    shutdown(node, stop).await;
}

#[tokio::test]
async fn get_node_info_reports_the_default_drawer() {
    let secrets = secrets().await;
    let runtime = Arc::new(SqliteRuntime::new(Default::default()));
    let (node, stop) = BigNode::boot(config(
        Arc::clone(&secrets),
        runtime.ephemeral(&[]).unwrap(),
    ))
    .await
    .unwrap();
    let output = node
        .dispatch
        .client
        .call_with(
            RequestContext::root(),
            Authorization::identity(node.authority.root).metadata(),
            big_dispatch_core::Invoke::json(crate::GET_NODE_INFO, json!({}), Default::default()),
        )
        .await
        .unwrap();
    let info: crate::NodeInfo = serde_json::from_value(output.body.into_json()).unwrap();

    assert_eq!(
        info.default_drawer,
        node.drawers.node_default_drawer().await.unwrap()
    );
    shutdown(node, stop).await;
}

