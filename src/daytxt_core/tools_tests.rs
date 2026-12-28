use std::sync::Arc;

use clay_host::MicroState;
use clay_mdk::Collection;
use clay_mdk::CollectionId;
use clay_mdk::ComponentDecl;
use clay_mdk::LexRef;
use clay_mdk::ManifestBuilder;
use clay_mdk::Necessity;
use clay_mdk::Sidecar;
use micro_settings_manifest as settings;
use micro_shell_manifest::ShellPanels;

use super::*;
use crate::CompositionRuntime;
use crate::tests::served;
use crate::tests::settle;
use crate::tests::shell_micro;

const SETTINGS: &str = "org.example.dayframe.settings.open.v1";
const CABINET: &str = "org.example.dayframe.cabinet.open.v1";

fn installed(sidecar: Sidecar) -> InstalledMicro {
    let manifest = sidecar.manifest.clone();
    InstalledMicro {
        enabled_on_admission: true,
        ..InstalledMicro::new(
            MicroId::local(&sidecar.id),
            sidecar,
            move |id, resources, bindings| {
                clay_mdk::host::factory(resources, id, manifest, bindings, |_| async {
                    panic!("resolving a tool must not activate it")
                })
            },
        )
    }
}

// Reproduce just the panel declarations, without a guest engine or a Cabinet node.
fn panel<P: ComponentDecl>(name: &str) -> InstalledMicro {
    let manifest = ManifestBuilder::new()
        .view::<P>()
        .writes::<ShellPanels>("panels", Necessity::Required)
        .contributes::<ShellPanels>("panel", name, |at| Panel {
            title: name.into(),
            sockets: vec![Socket::List],
            content: at.own::<P>(),
            details: None,
            home: false,
        })
        .build();
    installed(Sidecar::new(name, 1, manifest))
}

struct Library;
impl ComponentDecl for Library {
    const NAME: &'static str = crate::browser::THEMES_VIEW;
}

struct Document;
impl ComponentDecl for Document {
    const NAME: &'static str = crate::browser::DOCUMENTS_VIEW;
}

#[test]
fn only_trusted_installs_offer_contracts_even_with_matching_names_and_claims() {
    let mut foreign = installed(settings::sidecar());
    foreign.id = MicroId::installed("did:example:elsewhere", settings::ID).unwrap();
    let mut claimant = panel::<Library>("dayframe.slides");
    if let Endpoint::View { implements, .. } = claimant
        .sidecar
        .manifest
        .endpoints
        .get_mut(crate::browser::THEMES_VIEW)
        .unwrap()
    {
        *implements = Some(clay_mdk::Nsid::literal(THEMES));
    }
    let tools = Tools::new(&[foreign, claimant]);
    assert_eq!(tools.address(settings::ID), None);
    assert_eq!(tools.address("dayframe.slides"), None);
    assert!(
        tools
            .resolve(SETTINGS, &[])
            .unwrap_err()
            .contains("installed")
    );
    assert!(
        tools
            .resolve(THEMES, &[])
            .unwrap_err()
            .contains("installed")
    );
}

#[test]
fn missing_ambiguous_or_incompatible_declarations_do_not_offer_a_tool() {
    let settings = || installed(settings::sidecar());
    let duplicate = Tools::new(&[settings(), settings()]);
    assert_eq!(duplicate.address(settings::ID), None);
    assert!(
        duplicate
            .resolve(SETTINGS, &[])
            .unwrap_err()
            .contains("ambiguous")
    );

    let incompatible = |micro| {
        let tools = Tools::new(&[micro]);
        assert_eq!(tools.address(settings::ID), None);
        assert!(
            tools
                .resolve(SETTINGS, &[])
                .unwrap_err()
                .contains("incompatible")
        );
    };
    let mut micro = settings();
    micro.sidecar.manifest.contributions.clear();
    incompatible(micro);
    let mut micro = settings();
    micro.sidecar.manifest.contributions[0].value["sockets"] = serde_json::json!(["sheet"]);
    incompatible(micro);
    let mut micro = settings();
    micro.sidecar.manifest.contributions[0].links[0].endpoint = settings::SECTION.into();
    incompatible(micro);
    let mut micro = settings();
    micro.sidecar.manifest.contributions[0].binding = settings::SECTIONS_BINDING.into();
    incompatible(micro);
    let mut micro = settings();
    let endpoint = micro
        .sidecar
        .manifest
        .endpoints
        .get_mut(settings::LIST)
        .unwrap();
    let Endpoint::View { props, .. } = endpoint else {
        unreachable!()
    };
    *props = Some(LexRef::literal(settings::SECTION_VALUE_SCHEMA));
    incompatible(micro);
    let mut micro = settings();
    micro.sidecar.manifest.endpoints.insert(
        settings::LIST.into(),
        Endpoint::Method {
            nsid: clay_mdk::Nsid::literal(SETTINGS),
        },
    );
    incompatible(micro);
}

async fn runtime(others: Vec<InstalledMicro>) -> CompositionRuntime {
    let mut catalog = vec![shell_micro(), installed(settings::sidecar())];
    catalog.extend(others);
    let runtime = CompositionRuntime::new(Arc::new(clay_store::MemoryStore::new()), catalog)
        .await
        .unwrap();
    assert!(
        runtime.installation_errors.is_empty(),
        "{:?}",
        runtime.installation_errors
    );
    runtime
}

fn registrations(runtime: &CompositionRuntime) -> crate::BytesRegistrations {
    let collection = CollectionId::minted_for(&LexRef::literal(micro_shell_manifest::PANELS));
    runtime.collection(&collection).unwrap()
}

async fn observe(runtime: &CompositionRuntime) -> Collection<String, Panel> {
    let (mut panels, feed) = Collection::observe(
        &runtime.host,
        runtime.shell(),
        runtime.supervisor.activator(),
        runtime.inputs(),
        &registrations(runtime),
    )
    .unwrap();
    tokio::task::spawn_local(feed);
    while !panels.is_bootstrapped() {
        panels.changed().await.unwrap();
    }
    panels
}

#[tokio::test]
async fn a_non_theme_datum_address_resolves_to_the_generic_document_tool() {
    use big_cabinet_core::DatumKey;
    use big_cabinet_core::DatumPin;
    use big_cabinet_core::DatumReference;
    use big_cabinet_core::DocId;
    use big_cabinet_core::Location as CabinetLocation;
    use big_cabinet_core::ReferenceDocId;
    use big_cabinet_core::datum::DatumMember;
    use big_cabinet_core::datum::Extra;
    use daytxt_views::Theme;
    use daytxt_views::location::DatumLocation;
    use daytxt_views::location::Location;

    fn datum_address(key: DatumKey) -> String {
        let doc = DocId::new([7; 32]);
        let reference = DatumReference::new(ReferenceDocId::Concrete(doc), key);
        Location::Datum(DatumLocation {
            subject: DatumPin::new(CabinetLocation::new(reference, None).unwrap()),
            through: None,
            extra: Extra::default(),
        })
        .fragment()
        .unwrap()
    }

    let runtime = runtime(vec![
        panel::<Library>(crate::browser::THEMES_ID),
        panel::<Document>(crate::browser::DOCUMENTS_ID),
    ])
    .await;
    assert_eq!(
        runtime.tools.address(crate::browser::DOCUMENTS_ID),
        Some(tool_address(DOCUMENT))
    );
    served(&runtime, async {
        let panels = observe(&runtime).await;
        let rows = panels.rows().unwrap();
        assert_eq!(
            runtime.tools.resolve(DOCUMENT, &rows).unwrap(),
            crate::browser::DOCUMENTS_ID
        );
        let resolve = |key: DatumKey| {
            crate::browser::locations(runtime.clone())
                .0
                .resolve(&datum_address(key), &rows)
                .unwrap()
        };
        // Theme addresses keep their own panel; any other datum kind goes through the generic
        // document panel, which finds an opener for its kind or says none is installed.
        assert_eq!(
            resolve(DatumKey::from_text(Theme::ID, "main").unwrap()),
            crate::browser::THEMES_ID
        );
        assert_eq!(
            resolve(DatumKey::from_text(daytxt_views::Note::ID, "main").unwrap()),
            crate::browser::DOCUMENTS_ID
        );
    })
    .await;
}

#[tokio::test]
async fn a_competing_registration_cannot_redirect_a_tool_and_withdrawal_restores_it() {
    // Concurrent installations tie at lamport 1. The later writer id wins the projection
    // with the same plug name, key, title and publication, but a different namespace.
    let mut foreign = panel::<settings::SettingsListView>(settings::ID);
    foreign.id = MicroId::installed("did:example:elsewhere", settings::ID).unwrap();
    let scope = |id: &MicroId| clay_mdk::host::manifest_scope(&clay_host::MicroId::from(id));
    let rival = scope(&foreign.id);
    let runtime = runtime(vec![foreign]).await;
    served(&runtime, async {
        let mut panels = observe(&runtime).await;
        let resolve = |current: &Collection<String, Panel>| {
            runtime.tools.resolve(SETTINGS, &current.rows().unwrap())
        };
        assert!(resolve(&panels).unwrap_err().contains("trusted provider"));
        let registrations = registrations(&runtime);
        registrations.uninstall(&rival).await.unwrap().dispatch();
        panels.changed().await.unwrap();
        assert_eq!(resolve(&panels).unwrap(), settings::ID);
        registrations
            .uninstall(&scope(&MicroId::local(settings::ID)))
            .await
            .unwrap()
            .dispatch();
        panels.changed().await.unwrap();
        assert!(resolve(&panels).unwrap_err().contains("unavailable"));
    })
    .await;
}

#[tokio::test]
async fn resolution_checks_the_current_winning_link_and_status_without_starting_it() {
    let runtime = runtime(vec![
        panel::<Library>(crate::browser::THEMES_ID),
        panel::<settings::SettingsListView>("dayframe.cabinet"),
    ])
    .await;
    let tools = &runtime.tools;
    // A new theme is opened by the library, but the library's own address is the list.
    for (panel, contract) in [
        (settings::ID, SETTINGS),
        (crate::browser::THEMES_ID, THEMES),
        ("dayframe.cabinet", CABINET),
    ] {
        assert_eq!(tools.address(panel), Some(tool_address(contract)));
    }
    assert_eq!(tools.address(micro_theme_lab_manifest::ID), None);
    served(&runtime, async {
        let panels = observe(&runtime).await;
        let rows = panels.rows().unwrap();
        for (contract, key) in [
            (SETTINGS, settings::ID),
            (THEMES, crate::browser::THEMES_ID),
            (THEME_EDITOR, crate::browser::THEMES_ID),
            (CABINET, "dayframe.cabinet"),
        ] {
            assert_eq!(tools.resolve(contract, &rows).unwrap(), key);
            assert_eq!(tools.provider(contract), Some(MicroId::local(key)));
            assert_eq!(runtime.state(&MicroId::local(key)), MicroState::Idle);
        }
        assert!(
            tools
                .resolve("org.example.dayframe.settings.open.v2", &rows)
                .is_err()
        );
        assert!(tools.resolve(SETTINGS, &[]).is_err());
        let settings = rows.iter().find(|row| row.key == settings::ID).unwrap();
        // Another presentation of the right owner is still not the declared launch target.
        let denied = |change: fn(&mut Row<String, Panel>)| {
            let mut winner = Row {
                key: settings.key.clone(),
                value: settings.value.clone(),
                stamp: settings.stamp.clone(),
                links: settings.links.clone(),
            };
            change(&mut winner);
            assert!(tools.resolve(SETTINGS, &[winner]).is_err());
        };
        // A genuine list must not authorize an unrelated details presentation.
        denied(|row| row.links[1] = row.links[0].clone());
        denied(|row| row.value.details = Some(row.value.content));
        denied(|row| row.links.swap(0, 1));
        denied(|row| row.links.clear());
        denied(|row| row.value.content = Link::at(1));
        denied(|row| row.value.sockets = vec![Socket::Sheet]);

        let id = MicroId::local(settings::ID);
        runtime.set_enabled(&id, false).await;
        settle(&runtime, || runtime.state(&id) == MicroState::Disabled).await;
        assert!(
            tools
                .resolve(SETTINGS, &rows)
                .unwrap_err()
                .contains("disabled")
        );
        runtime.set_enabled(&id, true).await;
        settle(&runtime, || runtime.state(&id) == MicroState::Idle).await;
        assert_eq!(tools.resolve(SETTINGS, &rows).unwrap(), settings::ID);
    })
    .await;
}
