use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use clay_dioxus::NativeComponents;
use clay_guest_session::capabilities::RowAttachment;
use clay_guest_session::collections::bytes_registrations;
use clay_host::CollectionContract;
use clay_host::ConfiguredMicro;
use clay_host::Host;
use clay_host::MicroState;
use clay_host::Supervisor;
use clay_mdk::LexRef;
use clay_mdk::host::BoundCollection;
use clay_mdk::host::CollectionBindings;
use clay_mdk::host::CollectionRegistry;
use clay_mdk::host::ReplicaId;
use clay_mdk::host::Resources;
use clay_mdk::host::factory;
use micro_settings_manifest::SECTIONS;

use super::*;

// The greeting field clamps what the viewer types. A cut through a multi-byte character panicked
// the browser build's event listener (found by Bombadil typing "🀃|Ä0RｒbE…" into the field).
#[test]
fn a_long_greeting_is_clamped_to_characters_not_bytes() {
    // Byte 120 falls inside a four-byte character, where `String::truncate(120)` panics.
    let mut greeting = format!("x{}", "🀃".repeat(200));
    view::clamp_greeting(&mut greeting);
    assert_eq!(greeting.chars().count(), 120);
    let mut short = "kept".to_owned();
    view::clamp_greeting(&mut short);
    assert_eq!(short, "kept");
}

// The manifest is wire data (ADR 015 §9); the snapshot follows the current shape so identity,
// publication, or ACL drift is a reviewable diff.
#[test]
fn manifest_wire_shape_is_reviewable() {
    insta::assert_yaml_snapshot!(sidecar());
}

#[tokio::test(flavor = "current_thread")]
async fn the_sample_section_lives_exactly_as_long_as_its_incarnation() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let host = Host::new();
            let id = clay_host::MicroId::from(&clay_mdk::MicroId::local(ID));
            let manifest = manifest();
            let mut schemas = clay_mdk::host::ValueSchemas::default();
            schemas
                .admit(&micro_settings_manifest::manifest().schemas)
                .unwrap();
            let resources = Resources::new(
                NativeComponents::new(&host),
                DocumentService::new(16),
                CollectionRegistry::new(ReplicaId::from_bytes([1; ReplicaId::LEN])),
                std::sync::Arc::new(schemas),
                [(id.clone(), &manifest)],
            );
            let sections = bytes_registrations(NonZeroUsize::new(64).unwrap(), [0, 0]);
            resources
                .collections
                .declare(
                    CollectionContract {
                        id: LexRef::literal(SECTIONS),
                        key_schema: LexRef::literal(micro_settings_manifest::SECTION_KEY_SCHEMA),
                        value_schema: LexRef::literal(
                            micro_settings_manifest::SECTION_VALUE_SCHEMA,
                        ),
                    },
                    sections.clone(),
                )
                .unwrap();
            resources.documents.mock_documents().bind_config(
                CONFIG_NAME.into(),
                "sample-config".into(),
                "main".into(),
            );
            seed_mock_defaults(&resources.documents);
            let sample = ConfiguredMicro {
                identity: id.clone(),
                eager: true,
                enabled: true,
                requirements: BTreeMap::new(),
                unresolved_bindings: Vec::new(),
                factory: factory(
                    resources,
                    clay_mdk::MicroId::local(ID),
                    manifest,
                    CollectionBindings::new([(
                        SECTIONS_BINDING.to_owned(),
                        BoundCollection::write(clay_mdk::CollectionId::minted_for(
                            &LexRef::literal(SECTIONS),
                        )),
                    )]),
                    activate,
                ),
            };
            let supervisor = Supervisor::new(host.clone(), [sample]);
            let mut key = Vec::new();
            ciborium::into_writer(ID, &mut key).unwrap();

            assert!(sections.get(&key).is_none());
            assert!(supervisor.reconcile().await.is_empty());
            let row = sections.get(&key).unwrap().value.unwrap();
            let section: Section = ciborium::from_reader(row.body.as_slice()).unwrap();
            assert_eq!(section.title, "Sample micro");
            assert_eq!(section.detail, Link::at(0));
            // The row persists where to find the presentation, never a live reference.
            let [RowAttachment::Endpoint(detail)] = row.attachments.as_slice() else {
                panic!("the runtime row attaches its presentation's endpoint");
            };
            assert_eq!(detail.micro, id);
            assert_eq!(detail.publication, DETAIL);

            supervisor.disable(&id).await.unwrap();
            assert_eq!(supervisor.state(&id), MicroState::Disabled);
            assert!(sections.get(&key).is_none());
            host.close();
        })
        .await;
}
