# Public API of `datum_core`

Written by `cargo x guardrails api --package datum_core --bless`.

External crates in signatures: `const_format`, `indexmap`, `schemars`, `serde`, `serde_json`.

## datum_core

```rust
pub use const_format;

pub trait DatumMember {
    const ID: &'static str;
}

pub trait DatumShape {
    const SHAPE: Shape;
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct Dpath(_);
impl Dpath {
    pub fn parse(text: &str) -> Result<Self, InvalidDpath>;
    pub fn literal(text: &str) -> Self;
    pub fn as_str(&self) -> &str;
    pub fn segments(&self) -> impl DoubleEndedIterator<Item = &str>;
    pub fn parent(&self) -> Option<Self>;
    pub fn join(&self, segment: &str) -> Option<Self>;
    pub fn starts_with(&self, ancestor: &Dpath) -> bool;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Dpath;
impl FromStr for Dpath;
impl TryFrom<String> for Dpath;
impl crate::DatumShape for Dpath;
impl fmt::Debug for Dpath;
impl fmt::Display for Dpath;

pub type Extra = IndexMap<String, Value>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InvalidDpath {
    MissingLeadingSlash,
    Root,
    TrailingSlash,
    EmptySegment { index: usize },
    DotSegment { index: usize },
}
impl fmt::Display for InvalidDpath;
impl std::error::Error for InvalidDpath;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InvalidNsid { /* private fields */ }
impl fmt::Display for InvalidNsid;
impl std::error::Error for InvalidNsid;

pub type KnownString<T> = (&'static str, fn() -> T);

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct LexRef { /* private fields */ }
impl LexRef {
    pub fn parse(text: &str) -> Result<Self, InvalidNsid>;
    pub fn as_str(&self) -> &str;
    pub fn literal(text: &str) -> Self;
    pub fn nsid(&self) -> &Nsid;
    pub fn def(&self) -> &str;
    pub fn is_main(&self) -> bool;
}
impl From<Nsid> for LexRef;
impl FromStr for LexRef;
impl TryFrom<String> for LexRef;
impl fmt::Debug for LexRef;
impl fmt::Display for LexRef;

pub struct Member<T> {
    pub id: &'static str,
    pub read: fn(Value) -> Result<T, serde_json::Error>,
}

#[cfg(feature = "schemars")]
pub struct MemberSchema {
    pub id: &'static str,
    pub schema: Schema,
}

#[derive(Clone, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct Nsid(_);
impl Nsid {
    pub fn parse(text: &str) -> Result<Self, InvalidNsid>;
    pub fn literal(text: &str) -> Self;
    pub fn as_str(&self) -> &str;
    pub fn is_under(&self, authority: &str) -> bool;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Nsid;
impl FromStr for Nsid;
impl TryFrom<String> for Nsid;
impl crate::DatumShape for Nsid;
impl fmt::Debug for Nsid;
impl fmt::Display for Nsid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Openness {
    Open,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    Value,
    Object { openness: Openness },
    Union { openness: Openness, tagging: Tagging },
    Str { openness: Openness, known: &'static [&'static str] },
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
#[cfg(feature = "schemars")]
pub enum ShapeError {
    NotAnObject { name: String },
    Unstated { name: String, declared: Openness },
    Constrained { name: String },
    Disagrees { name: String, declared: Openness, schema_says_open: bool },
    NotAUnion { name: String },
    NotTagged { name: String, index: usize },
    NotLexiconAligned { name: String, reason: String },
    FallbackDisagrees { name: String, declared: Openness, fallbacks: usize },
    NotAString { name: String },
    KnownValuesDisagree { name: String, declared: Vec<String>, schema: Vec<String> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg(feature = "schemars")]
pub enum ShapeFlag {
    ClosedObject,
    ClosedUnion,
    ClosedString,
    NonInternalTagging,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tagging {
    Internally { tag: &'static str },
    Adjacently { tag: &'static str, content: &'static str },
    Externally,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnionLayout {
    Internal { tag: &'static str },
    Adjacent { tag: &'static str, content: &'static str },
    External,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct UnknownMember(_);
impl UnknownMember {
    pub fn id(&self, tag: &str) -> Option<&str>;
    pub fn as_map(&self) -> &Extra;
    pub fn into_map(self) -> Extra;
}
#[cfg(feature = "schemars")]
impl JsonSchema for UnknownMember;
impl Serialize for UnknownMember;
impl<'de> Deserialize<'de> for UnknownMember;

#[cfg(feature = "schemars")]
pub fn check_shape(
    name: &str,
    schema: &schemars::Schema,
    declared: Shape,
) -> Result<Vec<ShapeFlag>, ShapeError>;
#[cfg(feature = "schemars")]
pub fn string_schema(known: &'static [&'static str], openness: Openness) -> Schema;
#[cfg(feature = "schemars")]
pub fn union_schema(
    layout: &UnionLayout,
    open: bool,
    members: Vec<MemberSchema>,
    definitions: &Map<String, Value>,
) -> Schema;
pub const fn is_nsid(id: &str) -> bool;
pub const fn is_nsid_authority(authority: &str) -> bool;
pub const fn str_eq(one: &str, two: &str) -> bool;
pub fn deserialize_closed_str<'de, D, T>(
    deserializer: D,
    known: &[KnownString<T>],
) -> Result<T, D::Error>
where
    D: Deserializer<'de>;
pub fn deserialize_known_str<'de, D, T>(
    deserializer: D,
    known: &[KnownString<T>],
    unknown: fn(String) -> T,
) -> Result<T, D::Error>
where
    D: Deserializer<'de>;
pub fn deserialize_union<'de, D, T>(
    deserializer: D,
    layout: &UnionLayout,
    members: &[Member<T>],
    fallback: fn(Value) -> Result<T, serde_json::Error>,
) -> Result<T, D::Error>
where
    D: Deserializer<'de>;
pub fn serialize_member<S, P>(
    serializer: S,
    layout: &UnionLayout,
    payload: &P,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
    P: Serialize + DatumMember;
```
