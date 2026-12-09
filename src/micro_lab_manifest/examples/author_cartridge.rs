//! Turn the publishing node's unsigned Lab stage response into a publish request.
//! This host tool neither creates a pin nor signs the envelope.
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::datum::Nsid;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cartridges_core::CLAY_MICRO_MANIFEST_SCHEMA;
use big_cartridges_core::Cartridge;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::MicroContribution;
use big_cartridges_core::Necessity;
use big_cartridges_core::Permbind;
use big_cartridges_core::PermbindDrawers;
use big_cartridges_core::PermbindMethod;
use big_cartridges_core::RoutineUse;
use big_cartridges_core::protocol::PublishCartridgeVersion;
use big_cartridges_core::registry::component_key;
use method_core::Method;
use std::error::Error;
use std::io;
use std::io::Write;

const COMPONENT: &str = "component";

fn author(
    publisher: &str,
    mut envelope: Cartridge,
) -> Result<PublishCartridgeVersion, Box<dyn Error>> {
    let id = CartridgeId::new(publisher, micro_lab_manifest::ID)?;
    let version = format!("{}.0.0", micro_lab_manifest::PACKAGE_VERSION).parse()?;
    if envelope.id != id || envelope.version != version {
        return Err(format!(
            "expected {id} at {version}, got {} at {}",
            envelope.id, envelope.version
        )
        .into());
    }

    // Stage returns a new envelope with just the requested payload pins. Refuse to
    // overwrite contributions, extras or a publisher signature on some other input.
    let components = std::mem::take(&mut envelope.components);
    if envelope != Cartridge::new(id, version) {
        return Err("expected a fresh, unsigned Lab stage with no other declarations".into());
    }
    let pin = components
        .get(COMPONENT)
        .filter(|_| components.len() == 1)
        .ok_or("expected exactly one staged component named `component`")?;
    let location = pin.location();
    let reference = location.reference();
    if location.fragment().is_some()
        || !matches!(reference.document(), ReferenceDocId::Concrete(_))
        || reference.heads().is_empty()
        || reference.key() != &component_key(&envelope.version, COMPONENT)
    {
        return Err(
            "expected a whole registry component datum pinned to concrete document heads".into(),
        );
    }
    envelope.components = components;
    envelope.authority = Some(micro_lab_manifest::AUTHORITY.into());
    let method = Permbind::Method(PermbindMethod {
        nsid: Nsid::literal(ListDrawers::XRPC.nsid),
        description: "List the drawers shared with Lab".into(),
        necessity: Necessity::Optional,
        min_revision: None,
        extra: Default::default(),
    });
    let drawers = Permbind::Drawers(PermbindDrawers {
        description: "Drawers visible in Lab’s drawer experiment".into(),
        resolution: Default::default(),
        read: Some(Necessity::Optional),
        write: None,
        create: None,
        delete: None,
        extra: Default::default(),
    });
    envelope.permbinds = [("list".into(), method), ("drawers".into(), drawers)].into();
    let serde_json::Value::Object(manifest) = serde_json::to_value(micro_lab_manifest::manifest())?
    else {
        unreachable!("a Clay manifest serializes as an object");
    };
    envelope.micro = Some(MicroContribution {
        component: COMPONENT.into(),
        schema: CLAY_MICRO_MANIFEST_SCHEMA.into(),
        description: manifest.into_iter().collect(),
        uses: [
            ("list".into(), RoutineUse::default()),
            (
                "drawers".into(),
                RoutineUse {
                    read: true,
                    ..Default::default()
                },
            ),
        ]
        .into(),
        extra: Default::default(),
    });
    envelope.validate()?;
    Ok(PublishCartridgeVersion { envelope })
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let (Some(publisher), None) = (args.next(), args.next()) else {
        return Err("usage: author_cartridge <publisher-did> < staged.json > publish.json".into());
    };
    let request = author(&publisher, serde_json::from_reader(io::stdin().lock())?)?;
    let mut out = io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &request)?;
    writeln!(out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use big_cabinet_core::datum::DatumMember;
    use serde_json::Value;
    use serde_json::json;

    const PUBLISHER: &str = "did:key:z6MkoJLsMxtqJbrZH1syeeNBa7Ehun5RiZMLPJtrkopvUbvY";

    // Actual StageCartridgeVersion output from the private rehearsal in the README.
    // This public pin is for structural tests only; a publish needs its own node's stage.
    fn stage() -> Value {
        serde_json::from_str(include_str!("fixtures/lab-staged.json")).unwrap()
    }

    #[test]
    fn publish_input_preserves_staged_pin_and_requests_only_drawer_listing() {
        let staged = stage();
        let request = author(PUBLISHER, serde_json::from_value(staged.clone()).unwrap()).unwrap();
        let output = serde_json::to_value(request).unwrap();
        let envelope = &output["envelope"];
        for key in ["id", "version", "components"] {
            assert_eq!(envelope[key], staged[key]);
        }
        assert_eq!(envelope["authority"], micro_lab_manifest::AUTHORITY);
        let micro = &envelope["micro"];
        assert_eq!(micro["component"], "component");
        assert_eq!(
            micro["schema"],
            big_cartridges_core::CLAY_MICRO_MANIFEST_SCHEMA
        );
        assert_eq!(
            micro["description"],
            serde_json::to_value(micro_lab_manifest::manifest()).unwrap()
        );
        assert_eq!(
            micro["uses"],
            json!({"list": {}, "drawers": {"read": true}})
        );
        let binds = envelope["permbinds"].as_object().unwrap();
        assert_eq!(binds.len(), 2);
        assert_eq!(
            binds["list"]["nsid"],
            "org.example.daybook.drawers.listDrawers"
        );
        assert_eq!(
            binds["list"]["$type"],
            big_cartridges_core::PermbindMethod::ID
        );
        assert_eq!(binds["list"]["necessity"], "optional");
        let drawers = &binds["drawers"];
        assert_eq!(drawers["$type"], big_cartridges_core::PermbindDrawers::ID);
        assert_eq!(drawers["read"], "optional");
        for verb in ["write", "create", "delete"] {
            assert!(drawers.get(verb).is_none());
        }
        assert!(envelope.get("signature").is_none());
    }

    #[test]
    fn authored_manifest_passes_cabinet_atproto_data_model_validation() {
        let request = author(PUBLISHER, serde_json::from_value(stage()).unwrap()).unwrap();
        let output = serde_json::to_value(request).unwrap();
        let description = &output["envelope"]["micro"]["description"];
        let lexicon: Value = serde_json::from_str(clay_mdk::MANIFEST_LEXICON).unwrap();
        let defs = lexicon["defs"].as_object().unwrap();
        let lexicons = std::collections::BTreeMap::from([(clay_mdk::MANIFEST_NSID, defs)]);
        big_cabinet_core::datum::validate_object_value(
            &lexicons,
            clay_mdk::MANIFEST_NSID,
            description,
            "$",
        )
        .expect("Lab's manifestV2 description passes Cabinet's ATProto data-model validation");

        let mut legacy = description.clone();
        legacy["contributions"][0]["value"]["content"] = json!({ "$link": 0 });
        let err = big_cabinet_core::datum::validate_object_value(
            &lexicons,
            clay_mdk::MANIFEST_NSID,
            &legacy,
            "$",
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("ATProto data model"),
            "legacy `$link` must be refused by Cabinet's data-model check: {err}"
        );
    }

    #[test]
    fn refuses_other_packages_decorated_envelopes_and_non_registry_pins() {
        let pin = stage()["components"]["component"].clone();
        let reference = pin["ref"].as_str().unwrap();
        let slot = reference.split_once('/').unwrap().1;
        for patch in [
            json!({"id":"did:web:other.example/dayframe.lab"}),
            json!({"id":format!("{PUBLISHER}/another")}),
            json!({"version":"1.0.1"}),
            json!({"authority": micro_lab_manifest::AUTHORITY}),
            json!({"components":{}}),
            json!({"components":{"component": pin, "other": pin}}),
            json!({"components":{"component":{"ref": reference}}}),
            json!({"components":{"component":{"ref": format!("{reference}#field"), "heads":pin["heads"]}}}),
            json!({"components":{"component":{"ref": format!("{reference}/other"), "heads":pin["heads"]}}}),
            json!({"components":{"component":{"ref":format!("dtxt:datum:self/{slot}"), "heads":pin["heads"]}}}),
        ] {
            let mut staged = stage();
            staged
                .as_object_mut()
                .unwrap()
                .extend(patch.as_object().unwrap().clone());
            assert!(
                author(PUBLISHER, serde_json::from_value(staged).unwrap()).is_err(),
                "accepted {patch}"
            );
        }
    }
}
