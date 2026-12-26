//! Public contract shared by the two test components and their native sidecar emitter.
use clay_mdk::CollectionCapability;
use clay_mdk::CollectionDecl;
use clay_mdk::ComponentDecl;
use clay_mdk::DeclaredCollection;
use clay_mdk::Link;
use clay_mdk::LinkContract;
use clay_mdk::ManifestBuilder;
use clay_mdk::MicroManifest;
use clay_mdk::Necessity;
use clay_mdk::Nsid;
use clay_mdk::ParameterizedView;
use clay_mdk::ValueSchema;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

pub const SELECT: &str = "org.example.clay.cards.select";
const INPUT: &str = "org.example.clay.cards.inputs";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CardInputs {
    pub label: String,
    pub item_id: String,
    pub compact: bool,
    pub on_select: Link,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Selection {
    pub item_id: String,
}

pub struct Card;
impl ComponentDecl for Card {
    const NAME: &'static str = "card";
    const PROPS_SCHEMA: Option<&'static str> = Some(INPUT);
}
impl ParameterizedView for Card {
    type Props = CardInputs;
}

pub struct Board;
impl ComponentDecl for Board {
    const NAME: &'static str = "view";
}

#[derive(Serialize, Deserialize)]
pub struct Entry {
    pub title: String,
    pub detail: Link,
}

pub struct Cards;
impl CollectionDecl for Cards {
    const NSID: &'static str = "org.example.clay.cards.views";
    type Key = String;
    type Value = Entry;
}
impl DeclaredCollection for Cards {
    const KEY_SCHEMA: &'static str = "org.example.clay.cards.key";
    const VALUE_SCHEMA: &'static str = "org.example.clay.cards.entry";
    const SELECTOR_SCHEMA: &'static str = "org.example.clay.cards.selector";
    const OFFERED: &'static [CollectionCapability] =
        &[CollectionCapability::Read, CollectionCapability::Register];
}

struct Sections;
impl CollectionDecl for Sections {
    const NSID: &'static str = "org.example.dayframe.settings.sections";
    type Key = String;
    type Value = Entry;
}

pub fn supplier() -> MicroManifest {
    ManifestBuilder::new().view::<Board>()
        .declares::<Cards>()
        .schema(ValueSchema::main(Cards::KEY_SCHEMA, json!({"type":"string"}), []))
        .schema(ValueSchema::main(Cards::VALUE_SCHEMA, json!({
            "type":"object", "required":["title","detail"],
            "properties":{"title":{"type":"string"},"detail":{"type":"unknown"}}
        }), [("/detail",LinkContract::Presentation)]))
        .schema(ValueSchema::main(INPUT, json!({
            "type":"object", "required":["label","itemId","compact","onSelect"],
            "properties":{"label":{"type":"string"},"itemId":{"type":"string"},"compact":{"type":"boolean"},"onSelect":{"type":"unknown"}}
        }), [("/onSelect",LinkContract::Callback(Nsid::literal(SELECT)))]))
        .reads::<Cards>("cards",Necessity::Required)
        .writes::<Sections>("sections",Necessity::Optional)
        .contributes::<Sections>("fixture", "dayframe.supplier", |at|Entry {title:"View inputs (fixture)".into(),detail:at.own::<Board>()})
        .build()
}

pub fn provider() -> MicroManifest {
    ManifestBuilder::new()
        .requests_schema(INPUT)
        .view::<Card>()
        .writes::<Cards>("cards", Necessity::Required)
        .contributes::<Cards>("card", "example-card", |at| Entry {
            title: "Card".into(),
            detail: at.own::<Card>(),
        })
        .build()
}
