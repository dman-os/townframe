//! What the shell shows as stored data: which notes or themes to select ([`Query`]), and how to
//! lay the selection out ([`Presentation`]). Each is a datum of its own, so either can be copied,
//! varied and shared without the other (ADR 090, ADR 091).
//!
//! Carrying is not operating. The declarations are open: a member, field or name this build does
//! not know survives a read and a write. [`Query::lower`] and [`Presentation::resolve`] are where
//! a value has to be understood, and they refuse anything outside the small profile this build can
//! answer from an index, rather than answer a broader or a slower question.
//!
//! Nothing here reads or writes a node, holds a grant or draws.

use std::sync::LazyLock;

use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Declaration;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::datum::Universe;
use big_cabinet_core::datum::UnknownMember;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

pub mod location;
pub mod navigation;

pub mod presentation;
pub use presentation::Presentation;

pub mod query;
pub use query::Query;

/// A note's text, plain or HTML.
#[macros::datum(authority = "org.example")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Note {
    pub value: String,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A named stylesheet is portable data, not permission to apply it.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Theme {
    pub version: u64,
    pub title: String,
    pub css: String,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Every datum the shell itself stores, and the union members they are written with: a member
/// is published as a Lexicon of its own, which admitting the record that holds it requires.
pub static UNIVERSE: LazyLock<Universe> = LazyLock::new(|| {
    Universe::collect([
        Declaration::of::<Note>().unwrap(),
        Declaration::of::<Theme>().unwrap(),
        Declaration::of::<Query>().unwrap(),
        Declaration::of::<query::Here>().unwrap(),
        Declaration::of::<query::Drawers>().unwrap(),
        Declaration::of::<query::Listed>().unwrap(),
        Declaration::of::<query::Filter>().unwrap(),
        Declaration::of::<query::HasTag>().unwrap(),
        Declaration::of::<query::HasKey>().unwrap(),
        Declaration::of::<query::Datums>().unwrap(),
        Declaration::of::<Presentation>().unwrap(),
        Declaration::of::<presentation::RowIdentity>().unwrap(),
        Declaration::of::<presentation::RowKey>().unwrap(),
        Declaration::of::<location::DrawerLocation>().unwrap(),
        Declaration::of::<location::DocumentLocation>().unwrap(),
        Declaration::of::<location::DatumLocation>().unwrap(),
        Declaration::of::<location::ViewLocation>().unwrap(),
        Declaration::of::<location::ToolLocation>().unwrap(),
        Declaration::of::<navigation::Profile>().unwrap(),
        Declaration::of::<navigation::Table>().unwrap(),
        Declaration::of::<navigation::Navigation>().unwrap(),
        Declaration::of::<navigation::Entry>().unwrap(),
        Declaration::of::<navigation::View>().unwrap(),
    ])
});

/// The schemas a node hosting the shell boots with. Every launcher passes this one group, so a
/// value one host accepts is accepted by the others.
///
/// A cartridge that declares a permbind on one of these kinds does not install its schema, and one
/// that tries to register a kind listed here is refused.
#[cfg(feature = "registration")]
pub fn registration() -> big_cabinet::SchemaRegistrationGroup<'static> {
    let bundle = big_cabinet_core::datum::Bundle::new(&UNIVERSE, Vec::new());
    let registrations = bundle
        .lexicons()
        .expect("the shell's declarations publish lexicons")
        .into_iter()
        .map(|lexicon| big_cabinet::SchemaRegistration::new(lexicon.id, lexicon.file));
    big_cabinet::SchemaRegistrationGroup::new(Some(bundle), registrations, Vec::new())
}

/// The overflow of a record written out by this crate: its `$type`, as the notes and the ADR's
/// examples spell a stored value.
fn typed<T: DatumMember>() -> Extra {
    Extra::from_iter([("$type".to_owned(), T::ID.into())])
}

/// The `$type` of a carried member. Reading the union that holds it required one.
fn type_of(member: &UnknownMember) -> String {
    member
        .id("$type")
        .expect("a union member has a $type")
        .to_owned()
}

#[cfg(test)]
mod contract;
#[cfg(test)]
mod tests;
