//! `org.example.daytxt.query`: a typed path from drawers to documents to datums.

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::datum::Extra;
use big_cabinet_core::datum::UnknownMember;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

use crate::Note;

/// The version of the query contract this build runs.
pub const VERSION: u64 = 1;

/// Selects datums by where they are listed and which kinds they are. The last step's output is the
/// result; the steps in between are not. It names no reader and no grant: whoever runs it runs it
/// with their own.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Query {
    pub version: u64,
    pub from: Source,
    pub steps: Vec<Step>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// The drawers a query starts from.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Source {
    Here(Here),
    Drawers(Drawers),
    #[datum(other)]
    Unknown(UnknownMember),
}

/// The drawer the query is opened through.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Here {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty: Option<bool>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Fixed drawers. Naming one here grants no access to it.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Drawers {
    pub refs: Vec<FixedDrawer>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A drawer as a stored value or a link holds it: open, so a field a newer writer adds is kept.
#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct FixedDrawer {
    #[schemars(with = "String")]
    pub drawer: GroupKey,
    /// The drawer's descriptor, which values and links written before a drawer was named by its id
    /// alone carry. It is kept, so that they keep their spelling, and decides nothing: the node
    /// resolves the descriptor from `drawer`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<String>")]
    pub descriptor: Option<DocId>,
    #[serde(flatten)]
    pub extra: Extra,
}

impl FixedDrawer {
    pub fn drawer_id(&self) -> DrawerId {
        DrawerId::new(self.drawer)
    }
}

impl From<DrawerId> for FixedDrawer {
    fn from(drawer: DrawerId) -> Self {
        Self {
            drawer: drawer.node(),
            descriptor: None,
            extra: Extra::default(),
        }
    }
}

/// One transition from the set before it to the next.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Listed(Listed),
    Filter(Filter),
    Datums(Datums),
    #[datum(other)]
    Unknown(UnknownMember),
}

/// Drawers to the documents they list directly.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Listed {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty: Option<bool>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// The documents that pass `test`.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Filter {
    pub test: Test,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Documents to those of their datums that are of any of `tags` or are exactly one of `keys`.
/// Which documents pass and which of their datums come back are separate questions: a document
/// that passes a filter on one key can still return its other datums.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Datums {
    pub tags: Vec<DatumTag>,
    pub keys: Vec<DatumKey>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// A fact about one document that an index can answer without opening it.
#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Test {
    HasTag(HasTag),
    HasKey(HasKey),
    #[datum(other)]
    Unknown(UnknownMember),
}

/// The document carries a datum of this kind.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HasTag {
    pub tag: DatumTag,
    #[serde(flatten)]
    pub extra: Extra,
}

/// The document carries exactly this datum.
#[macros::datum(authority = "org.example.daytxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HasKey {
    pub key: DatumKey,
    #[serde(flatten)]
    pub extra: Extra,
}

/// What a point on a query's path is a set of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Set {
    Drawers,
    Documents,
    Datums,
}

/// Why this build does not run a query. None of these is an empty result.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueryError {
    #[error("this build runs query version {VERSION}, not {0}")]
    Version(u64),
    /// A source, step or test this build carries but cannot run, by its `$type`.
    #[error("this build does not run `{0}`")]
    Unsupported(String),
    #[error("step {step} takes {takes:?}, but the path has {given:?} there")]
    StepInput { step: usize, takes: Set, given: Set },
    #[error("the query ends with {0:?}, not with datums")]
    Result(Set),
    /// The path is well typed, but there is no single indexed poll that answers it.
    #[error("this build only runs a listing, one filter and one datum selection, in that order")]
    Path,
    #[error("the shell does not query `{0}`")]
    Kind(DatumTag),
    #[error("the query selects no tag and no key")]
    NothingSelected,
    #[error("the query names no drawer")]
    NoDrawer,
    /// It names a drawer other than the one it was opened through. The drawer is not reported,
    /// because it was not looked up.
    #[error("the query names a drawer it was not opened through")]
    OtherDrawer,
}

impl Query {
    /// Where the shell's own note query sits in the document that holds it.
    pub const NOTES: &str = "org.example.daytxt.query/notes";

    /// Every note slot of the drawer the query is opened through.
    pub fn notes() -> Self {
        Self::all_of::<Note>()
    }

    /// Every named theme in the drawer the query is bound to.
    pub fn themes() -> Self {
        Self::all_of::<crate::Theme>()
    }

    fn all_of<T: DatumMember>() -> Self {
        let tag = DatumTag::new(T::ID).expect("a datum id is a datum tag");
        Self {
            version: VERSION,
            from: Source::Here(Here {
                empty: Some(true),
                extra: Extra::default(),
            }),
            steps: vec![
                Step::Listed(Listed {
                    empty: Some(true),
                    extra: Extra::default(),
                }),
                Step::Filter(Filter {
                    test: Test::HasTag(HasTag {
                        tag: tag.clone(),
                        extra: Extra::default(),
                    }),
                    extra: Extra::default(),
                }),
                Step::Datums(Datums {
                    tags: vec![tag],
                    keys: vec![],
                    extra: Extra::default(),
                }),
            ],
            extra: crate::typed::<Self>(),
        }
    }

    /// The one Cabinet poll that answers this query for the drawer it is opened through, or why
    /// there is none. The poll is always anchored on `bound`, and every fact it decides on is in
    /// the datum-set index and the drawer's listing, so no document is opened to match it.
    pub fn lower(&self, bound: DrawerId) -> Result<(Predicate, DatumSelection), QueryError> {
        self.lower_for::<Note>(bound)
    }

    /// Only theme facts may select documents or be returned to the Themes reader.
    pub fn lower_themes(&self, bound: DrawerId) -> Result<(Predicate, DatumSelection), QueryError> {
        self.lower_for::<crate::Theme>(bound)
    }

    fn lower_for<T: DatumMember>(
        &self,
        bound: DrawerId,
    ) -> Result<(Predicate, DatumSelection), QueryError> {
        if self.version != VERSION {
            return Err(QueryError::Version(self.version));
        }
        let mut given = Set::Drawers;
        for (step, taken) in self.steps.iter().enumerate() {
            let (takes, gives) = match taken {
                Step::Listed(_) => (Set::Drawers, Set::Documents),
                Step::Filter(_) => (Set::Documents, Set::Documents),
                Step::Datums(_) => (Set::Documents, Set::Datums),
                Step::Unknown(member) => return Err(QueryError::unsupported(member)),
            };
            if takes != given {
                return Err(QueryError::StepInput { step, takes, given });
            }
            given = gives;
        }
        if given != Set::Datums {
            return Err(QueryError::Result(given));
        }
        let [Step::Listed(_), Step::Filter(filter), Step::Datums(datums)] = self.steps.as_slice()
        else {
            return Err(QueryError::Path);
        };

        let (tested, test) = match &filter.test {
            Test::HasTag(HasTag { tag, .. }) => (tag, Predicate::HasTag { tag: tag.clone() }),
            Test::HasKey(HasKey { key, .. }) => (key.tag(), Predicate::HasKey { key: key.clone() }),
            Test::Unknown(member) => return Err(QueryError::unsupported(member)),
        };
        // The deciding kind is held to the same rule as the returned ones: a filter on a kind the
        // shell does not show would tell which documents carry it.
        let foreign = std::iter::once(tested)
            .chain(&datums.tags)
            .chain(datums.keys.iter().map(DatumKey::tag))
            .find(|tag| tag.as_str() != T::ID);
        if let Some(tag) = foreign {
            return Err(QueryError::Kind(tag.clone()));
        }
        if datums.tags.is_empty() && datums.keys.is_empty() {
            return Err(QueryError::NothingSelected);
        }

        match &self.from {
            Source::Here(_) => {}
            Source::Drawers(Drawers { refs, .. }) if refs.is_empty() => {
                return Err(QueryError::NoDrawer);
            }
            Source::Drawers(Drawers { refs, .. }) => {
                if refs.iter().any(|fixed| fixed.drawer_id() != bound) {
                    return Err(QueryError::OtherDrawer);
                }
            }
            Source::Unknown(member) => return Err(QueryError::unsupported(member)),
        }
        Ok((
            Predicate::And {
                clauses: vec![
                    Predicate::InDrawer {
                        // The docs service names a drawer by its node's key, spelled as a
                        // document id.
                        drawer_id: DocId::new(bound.node().0),
                        transitive: false,
                        at_least: DrawerAccess::Read,
                    },
                    test,
                ],
            },
            DatumSelection::Of {
                tags: datums.tags.iter().cloned().collect(),
                keys: datums.keys.iter().cloned().collect(),
            },
        ))
    }
}

impl QueryError {
    fn unsupported(member: &UnknownMember) -> Self {
        Self::Unsupported(crate::type_of(member))
    }
}
