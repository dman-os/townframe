//! Fixture setup uses the operator's XRPC client. Calls being tested go through the
//! micro's own egress, never through this transport.

use big_blobs_core::BlobsScope;
use big_blobs_core::MintBlobsCapability;
use big_blobs_core::PutBlob;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::doc::ReadDatums;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::config::Component;
use big_cartridges_core::config::GrantBody;
use big_cartridges_core::config::GrantKey;
use big_cartridges_core::protocol::GetCartridge;
use big_cartridges_core::protocol::InstallCartridge;
use big_cartridges_core::protocol::PublishCartridgeVersion;
use big_cartridges_core::protocol::SetCartridgeEnabled;
use big_cartridges_core::protocol::SetCartridgeGrant;
use big_cartridges_core::registry::version_key;
use big_cartridges_core::registry::version_pin;
use big_cartridges_core::test_support::FixtureCartridge;
use method_core::ByteBody;
use method_core::Unary;
use service_client_core_rs::Client;
use service_client_core_rs::xrpc::Xrpc;
use service_core_rs::Body;
use service_core_rs::Envelope;
use service_core_rs::RequestContext;

use crate::NodeComposition;
use crate::OperatorTransport;

pub(super) struct Operator(Client<Xrpc<OperatorTransport>>);

impl Operator {
    pub(super) fn of(composition: &NodeComposition) -> Self {
        Self(Client::new(Xrpc(composition.operator_transport())))
    }

    async fn call<M: Unary>(&self, request: M) -> M::Output {
        self.0.call(RequestContext::root(), request).await.unwrap()
    }

    /// Stage and attempt to publish a fixture, returning the registry response without unwrapping.
    pub(super) async fn try_publish_micro(
        &self,
        fixture: FixtureCartridge,
    ) -> Result<(), service_core_rs::ClientError<big_cartridges_core::protocol::CartridgesError>>
    {
        let put = self
            .call(MintBlobsCapability {
                capability: None,
                scope: BlobsScope {
                    put: true,
                    ..BlobsScope::default()
                },
                rights: Rights::USE,
                subject: None,
            })
            .await
            .capability_id;
        for bytes in fixture.blobs.values() {
            self.0
                .call_with_metadata(
                    Envelope::new(RequestContext::root(), PutBlob { capability: put })
                        .with_body(Body::Bytes(ByteBody::from_bytes(bytes.to_vec()))),
                )
                .await
                .unwrap();
        }
        let staged = self.call(fixture.stage_request()).await;
        self.0
            .call(
                RequestContext::root(),
                PublishCartridgeVersion {
                    envelope: fixture.publishable(staged),
                },
            )
            .await
            .map(|_| ())
    }

    /// Stage and publish the signed fixture, then pin the published version at its actual heads.
    pub(super) async fn install_micro(&self, fixture: FixtureCartridge) -> CartridgeId {
        let id = fixture.resolved.cartridge.id.clone();
        let version = fixture.resolved.cartridge.version.clone();
        let put = self
            .call(MintBlobsCapability {
                capability: None,
                scope: BlobsScope {
                    put: true,
                    ..BlobsScope::default()
                },
                rights: Rights::USE,
                subject: None,
            })
            .await
            .capability_id;
        for bytes in fixture.blobs.values() {
            self.0
                .call_with_metadata(
                    Envelope::new(RequestContext::root(), PutBlob { capability: put })
                        .with_body(Body::Bytes(ByteBody::from_bytes(bytes.to_vec()))),
                )
                .await
                .unwrap();
        }
        let staged = self.call(fixture.stage_request()).await;
        self.call(PublishCartridgeVersion {
            envelope: fixture.publishable(staged),
        })
        .await;
        let doc_id = self.call(GetCartridge { id: id.clone() }).await.doc_id;
        let key = version_key(&version);
        let capability = self
            .call(MintDocCapability {
                capability: None,
                scope: DocScope {
                    read: [(doc_id.clone(), DatumKinds::Only([key.tag().clone()].into()))].into(),
                    ..DocScope::default()
                },
                rights: Rights::USE,
                subject: None,
            })
            .await
            .capability_id;
        let read = self
            .call(ReadDatums {
                capability,
                doc_id: doc_id.clone(),
                datums: Some([key].into()),
                at: At::Current,
                optimistic: false,
            })
            .await;
        self.call(InstallCartridge {
            cartridge: version_pin(doc_id, &version, read.heads),
        })
        .await;
        self.set_micro_enabled(&id, true).await;
        id
    }

    pub(super) async fn set_micro_enabled(&self, id: &CartridgeId, enabled: bool) {
        self.call(SetCartridgeEnabled {
            cartridge_id: id.clone(),
            component: Component::Micro,
            enabled,
        })
        .await;
    }

    pub(super) async fn grant(&self, id: &CartridgeId, grant: GrantKey, value: Option<GrantBody>) {
        self.call(SetCartridgeGrant {
            cartridge_id: id.clone(),
            grant,
            value,
        })
        .await;
    }
}
