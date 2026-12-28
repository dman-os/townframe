use big_cabinet_core::reference::head_text;
use serde_json::json;

use super::codec_round_trip;
use super::doc;
use super::drawer;
use crate::location::DatumLocation;
use crate::location::DocumentLocation;
use crate::location::DrawerLocation;
use crate::location::Location;
use crate::location::ToolLocation;
use crate::location::ViewLocation;
use crate::query::FixedDrawer;

#[test]
fn canonical_fragments_preserve_address_heads_and_drawer_context() {
    let document = doc(7);
    let through = FixedDrawer::from(drawer(3));
    // Links made while a drawer was named with its descriptor still exist, and keep their spelling.
    let described = FixedDrawer {
        descriptor: Some(doc(103)),
        ..through.clone()
    };
    let drawers = [
        (&through, through.drawer.to_string()),
        (&described, format!("{}/{}", through.drawer, doc(103))),
    ];
    let heads = [1, 2].map(|n| head_text(&automerge::ChangeHash([n; 32])));
    let located = |through: &FixedDrawer| json!({"$type": "org.example.daytxt.drawerLocation", "through": through});
    let direct = json!({"$type": "org.example.daytxt.documentLocation", "document": document});
    let datum = json!({"$type": "org.example.daytxt.datumLocation", "subject": {
        "ref": format!("dtxt:datum:{document}/org.example.note/a/b#part"), "heads": heads
    }});
    let view = json!({"$type": "org.example.daytxt.viewLocation", "definition": {
        "ref": format!("dtxt:datum:{document}/org.example.daytxt.view/list")
    }});
    let tool =
        json!({"$type": "org.example.daytxt.toolLocation", "contract": "org.example.search"});
    for (through, _) in &drawers {
        codec_round_trip::<DrawerLocation>(&located(through));
    }
    codec_round_trip::<DocumentLocation>(&direct);
    codec_round_trip::<DatumLocation>(&datum);
    codec_round_trip::<ViewLocation>(&view);
    codec_round_trip::<ToolLocation>(&tool);

    let check = |value, fragment: String| {
        let target: Location = serde_json::from_value(value).unwrap();
        assert_eq!(target.fragment().unwrap(), fragment);
        assert_eq!(Location::from_fragment(&fragment).unwrap(), target);
    };
    for (through, spelled) in &drawers {
        check(located(through), format!("#/drawer/{spelled}"));
    }
    check(tool, "#/tool/org.example.search".into());
    for (mut value, fragment) in [
        (direct, format!("#/doc/{document}")),
        (
            datum,
            format!(
                "#/datum/dtxt%3Adatum%3A{document}%2Forg.example.note%2Fa%2Fb%3Fheads%3D{}%7C{}%23part",
                heads[0], heads[1]
            ),
        ),
        (
            view,
            format!("#/view/dtxt%3Adatum%3A{document}%2Forg.example.daytxt.view%2Flist"),
        ),
    ] {
        check(value.clone(), fragment.clone());
        for (through, spelled) in &drawers {
            value["through"] = json!(through);
            check(value.clone(), format!("{fragment}/via/{spelled}"));
        }
    }
}

#[test]
fn carries_extensions_but_never_discards_them_in_a_fragment() {
    let document = doc(8);
    let mut through = json!(FixedDrawer::from(drawer(2)));
    through["label"] = json!("future");
    let extended = json!({"$type": "org.example.daytxt.datumLocation", "subject": {
        "ref": format!("dtxt:datum:{document}/org.example.note/main"), "future": true
    }});
    codec_round_trip::<DatumLocation>(&extended);
    for value in [
        extended,
        json!({"$type": "org.example.daytxt.futureLocation", "data": [1, 2]}),
        json!({"$type": "org.example.daytxt.documentLocation", "document": document, "through": through}),
        json!({"$type": "org.example.daytxt.toolLocation", "contract": "org.example.search", "provider": "local"}),
    ] {
        let target: Location = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&target).unwrap(), value);
        assert!(target.fragment().is_err(), "{value}");
    }
}

#[test]
fn refuses_relative_ambiguous_and_malformed_routes() {
    let id = doc(1);
    let datum = format!("dtxt%3Adatum%3A{id}%2Forg.example.note%2Fmain");
    let via = format!("via/{}/{}", drawer(1), doc(2));
    for text in [
        format!("/doc/{id}"),
        // ObjKey accepts short keys, but Cabinet document IDs are 32 bytes.
        format!("#/doc/{}", big_cabinet_core::DocId::new([5; 31])),
        format!("#/drawer/{id}/{}", big_cabinet_core::DocId::new([5; 33])),
        format!(
            "#/datum/dtxt%3Adatum%3A{}%2Forg.example.note%2Fmain",
            big_cabinet_core::DocId::new([5; 31])
        ),
        format!("https://host/#/doc/{id}"),
        format!("#/doc/{id}/"),
        format!("#/doc/{id}/via"),
        format!("#/doc/{id}/via/"),
        format!("#/doc/{id}/via/{id}/"),
        format!("#/doc/{id}/{via}/{via}"),
        "#/drawer".into(),
        "#/drawer/".into(),
        format!("#/drawer/{id}/"),
        format!("#/drawer/{id}/{via}"),
        format!("#/drawer/{id}/{id}/{via}"),
        format!("#/tool/org.example.search/{via}"),
        "#/tool/provider".into(),
        "#/tool/org.example.search?provider=x".into(),
        "#/datum/https%3A%2F%2Fhost".into(),
        "#/datum/dtxt%3Adatum%3Aself%2Forg.example.note%2Fmain".into(),
        format!("#/view/{datum}"),
        format!("#/view/dtxt%3Adatum%3A{id}%2Forg.example.daytxt.view%2Fa%23part"),
        format!("#/datum/{datum}%"),
        format!("#/datum/{datum}%FF"),
        format!("#/datum/{}", datum.replace("%3A", "%3a")),
        format!("#/datum/{}", datum.replace("%3A", ":")),
        format!("#/datum/{}", datum.replace("main", "%6Dain")),
    ] {
        assert!(Location::from_fragment(&text).is_err(), "{text}");
    }
}
