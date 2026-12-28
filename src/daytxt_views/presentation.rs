//! `org.example.daytxt.presentation`: how to lay out what a query selects.

use big_cabinet_core::DatumReference;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::datum::UnknownMember;
use big_cabinet_core::reference::DatumPin;
use big_cabinet_core::reference::Location;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

use crate::Query;

/// The version of the presentation contract this build shows.
pub const VERSION: u64 = 1;

/// A layout, the query whose rows fill it, and what each of the layout's roles shows. It is a
/// choice among properties the shell already offers: it holds no expression, no markup and none of
/// the rows.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Presentation {
    pub version: u64,
    /// The query. `self` is the document holding this presentation; `heads` freezes the query.
    pub source: DatumPin,
    pub contract: Contract,
    pub bindings: Vec<Binding>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// The behavior a layout promises, not the renderer that provides it.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Contract {
    #[serde(rename = "org.example.daytxt.list.v1")]
    List,
    #[serde(rename = "org.example.daytxt.tiles.v1")]
    Tiles,
    #[datum(other)]
    Unknown(String),
}

/// What one role of the layout shows. A role is bound at most once.
#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Binding {
    pub role: Role,
    pub via: Via,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Role {
    #[serde(rename = "label")]
    Label,
    #[serde(rename = "detail")]
    Detail,
    #[datum(other)]
    Unknown(String),
}

/// A property of a row.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Via {
    RowIdentity(RowIdentity),
    RowKey(RowKey),
    #[datum(other)]
    Unknown(UnknownMember),
}

/// The row's document, shortened, and its slot.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RowIdentity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty: Option<bool>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// The row's whole datum key.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RowKey {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty: Option<bool>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A presentation this build can show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedView {
    /// The query, in a named document, at the heads the presentation pins or at the current ones.
    pub query: DatumReference,
    pub layout: Layout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    List {
        label: RowText,
        detail: Option<RowText>,
    },
    Tiles {
        label: RowText,
    },
}

/// A text every row has without its value being read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowText {
    /// The document, shortened, and the slot.
    Identity,
    /// The whole datum key.
    Key,
}

/// Why this build does not show a presentation. The query it names may still be runnable.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ViewError {
    #[error("this build shows presentation version {VERSION}, not {0}")]
    Version(u64),
    #[error("this build has no layout for `{0}`")]
    Contract(String),
    /// The layout has no such role, in this build.
    #[error("the layout has no role `{0}`")]
    Role(String),
    /// A property this build carries but cannot show, by its `$type`.
    #[error("this build does not show `{0}`")]
    Property(String),
    #[error("the role `{0}` is bound twice")]
    BoundTwice(&'static str),
    #[error("the layout needs a `label`")]
    NoLabel,
    #[error("the source is a `{0}`, not a query")]
    SourceKind(DatumTag),
    #[error("the source is a place inside a query, not a query")]
    SourceFragment,
}

impl Presentation {
    /// Where the shell's own presentations sit in the document that holds them.
    pub const LIST: &str = "org.example.daytxt.presentation/list";
    pub const TILES: &str = "org.example.daytxt.presentation/tiles";

    /// The shell's own list of the notes query beside it.
    pub fn list() -> Self {
        Self::of_notes(
            Contract::List,
            vec![
                Binding::new(
                    Role::Label,
                    Via::RowIdentity(RowIdentity {
                        empty: Some(true),
                        extra: Extra::default(),
                    }),
                ),
                Binding::new(
                    Role::Detail,
                    Via::RowKey(RowKey {
                        empty: Some(true),
                        extra: Extra::default(),
                    }),
                ),
            ],
        )
    }

    /// The shell's own tiles of the notes query beside it.
    pub fn tiles() -> Self {
        Self::of_notes(
            Contract::Tiles,
            vec![Binding::new(
                Role::Label,
                Via::RowIdentity(RowIdentity {
                    empty: Some(true),
                    extra: Extra::default(),
                }),
            )],
        )
    }

    fn of_notes(contract: Contract, bindings: Vec<Binding>) -> Self {
        let notes = DatumReference::new(
            ReferenceDocId::SelfDoc,
            Query::NOTES.parse().expect("a well-formed datum key"),
        );
        Self {
            version: VERSION,
            source: DatumPin::new(Location::new(notes, None).expect("no fragment to refuse")),
            contract,
            bindings,
            extra: crate::typed::<Self>(),
        }
    }

    /// The query and layout this presentation, stored in `document`, stands for, or why this build
    /// cannot show it. Nothing is read: whether the query exists and runs is for its own reader.
    pub fn resolve(&self, document: &DocId) -> Result<ResolvedView, ViewError> {
        if self.version != VERSION {
            return Err(ViewError::Version(self.version));
        }
        let location = self.source.location();
        let source = location.reference();
        if source.key().tag().as_str() != Query::ID {
            return Err(ViewError::SourceKind(source.key().tag().clone()));
        }
        if location.fragment().is_some() {
            return Err(ViewError::SourceFragment);
        }
        let has_detail = match &self.contract {
            Contract::List => true,
            Contract::Tiles => false,
            Contract::Unknown(contract) => return Err(ViewError::Contract(contract.clone())),
        };

        let (mut label, mut detail) = (None, None);
        for binding in &self.bindings {
            let (role, shown) = match &binding.role {
                Role::Label => ("label", &mut label),
                Role::Detail if has_detail => ("detail", &mut detail),
                Role::Detail => return Err(ViewError::Role("detail".to_owned())),
                Role::Unknown(role) => return Err(ViewError::Role(role.clone())),
            };
            let text = match &binding.via {
                Via::RowIdentity(_) => RowText::Identity,
                Via::RowKey(_) => RowText::Key,
                Via::Unknown(member) => {
                    return Err(ViewError::Property(crate::type_of(member)));
                }
            };
            if shown.replace(text).is_some() {
                return Err(ViewError::BoundTwice(role));
            }
        }
        let label = label.ok_or(ViewError::NoLabel)?;
        let query = DatumReference::new(
            ReferenceDocId::Concrete(source.document().resolve(document)),
            source.key().clone(),
        )
        .pinned(source.heads().iter().copied());
        Ok(ResolvedView {
            query,
            layout: if has_detail {
                Layout::List { label, detail }
            } else {
                Layout::Tiles { label }
            },
        })
    }
}

impl Binding {
    pub fn new(role: Role, via: Via) -> Self {
        Self {
            role,
            via,
            extra: Extra::default(),
        }
    }
}
