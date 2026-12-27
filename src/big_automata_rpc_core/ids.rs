use std::sync::Arc;

use serde::Deserialize;
use serde::Serialize;
use utils_rs::prelude::displaydoc;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ByteKey {
    Inline { len: u8, buf: [u8; 32] },
    Heap(Arc<[u8]>),
}

impl ByteKey {
    pub fn new(bytes: &[u8]) -> Self {
        let len = bytes.len();
        if len > 32 {
            Self::Heap(bytes.into())
        } else {
            let mut buf = [0u8; 32];
            buf[..len].copy_from_slice(bytes);
            Self::Inline { len: len as _, buf }
        }
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        match &self {
            ByteKey::Inline { len, buf: bytes } => &bytes[0..*len as _],
            ByteKey::Heap(items) => items,
        }
    }

    #[must_use]
    pub fn into_bytes(self) -> Arc<[u8]> {
        match self {
            ByteKey::Inline { len, buf: bytes } => (&bytes[0..len as _]).into(),
            ByteKey::Heap(items) => items,
        }
    }
}

impl std::fmt::Display for ByteKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // One encoding for every key: base58btc under the multibase `z` prefix. The text form
        // deliberately does not depend on what the key's bytes happen to say.
        write!(
            formatter,
            "{}",
            utils_rs::hash::encode_base58_multibase(self.as_bytes())
        )
    }
}

impl std::fmt::Debug for ByteKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, formatter)
    }
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
/// Key text is not a multibase base58btc string
pub struct DecodeError;

impl std::str::FromStr for ByteKey {
    type Err = DecodeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let bytes = utils_rs::hash::decode_base58_multibase(value).map_err(|_| DecodeError)?;
        let len = bytes.len();
        if len > 32 {
            Ok(Self::Heap(bytes.into()))
        } else {
            let mut buf = [0u8; 32];
            buf[..len].copy_from_slice(&bytes);
            Ok(Self::Inline { len: len as _, buf })
        }
    }
}

impl Serialize for ByteKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        if serializer.is_human_readable() {
            utils_rs::hash::encode_base58_multibase(self.as_bytes()).serialize(serializer)
        } else {
            serializer.serialize_bytes(self.as_bytes())
        }
    }
}

impl<'de> serde::Deserialize<'de> for ByteKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        if deserializer.is_human_readable() {
            let str = String::deserialize(deserializer)?;
            std::str::FromStr::from_str(&str).map_err(serde::de::Error::custom)
        } else {
            struct MyVisitor;
            impl<'de> serde::de::Visitor<'de> for MyVisitor {
                type Value = Vec<u8>;

                fn expecting(&self, fmt: &mut std::fmt::Formatter) -> std::fmt::Result {
                    fmt.write_str("a byte string")
                }

                fn visit_bytes<E>(self, val: &[u8]) -> Result<Self::Value, E>
                where
                    E: serde::de::Error,
                {
                    Ok(val.to_vec())
                }
            }
            deserializer
                .deserialize_bytes(MyVisitor)
                .map(|buf| Self::new(&buf))
        }
    }
}

/// The human-readable wire form: base58btc under the multibase `z` prefix.
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for ByteKey {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ByteKey".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::ByteKey").into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "string" })
    }
}

#[cfg(feature = "automerge")]
impl autosurgeon::Reconcile for ByteKey {
    type Key<'a> = autosurgeon::reconcile::NoKey;

    fn reconcile<R: autosurgeon::Reconciler>(&self, mut reconciler: R) -> Result<(), R::Error> {
        reconciler.bytes(self.as_bytes())
    }
}

#[cfg(feature = "automerge")]
impl autosurgeon::Hydrate for ByteKey {
    fn hydrate_bytes(bytes: &[u8]) -> Result<Self, autosurgeon::HydrateError> {
        Ok(Self::new(bytes))
    }
}

macro_rules! alias_byte_key {
    ($name:ident) => {
        #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub ByteKey);
        impl std::ops::Deref for $name {
            type Target = ByteKey;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }
        impl $name {
            pub fn new(bytes: &[u8]) -> Self {
                Self(ByteKey::new(bytes))
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                std::fmt::Display::fmt(&self.0, formatter)
            }
        }
        impl std::fmt::Debug for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                std::fmt::Debug::fmt(&self.0, formatter)
            }
        }
        impl std::str::FromStr for $name {
            type Err = DecodeError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                Ok(Self(ByteKey::from_str(value)?))
            }
        }

        /// The human-readable wire form: base58btc under the multibase `z` prefix.
        #[cfg(feature = "schemars")]
        impl schemars::JsonSchema for $name {
            fn schema_name() -> std::borrow::Cow<'static, str> {
                stringify!($name).into()
            }

            fn schema_id() -> std::borrow::Cow<'static, str> {
                concat!(module_path!(), "::", stringify!($name)).into()
            }

            fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
                schemars::json_schema!({ "type": "string" })
            }
        }

        #[cfg(feature = "automerge")]
        impl autosurgeon::Reconcile for $name {
            type Key<'a> = autosurgeon::reconcile::NoKey;

            fn reconcile<R: autosurgeon::Reconciler>(
                &self,
                mut reconciler: R,
            ) -> Result<(), R::Error> {
                reconciler.bytes(self.as_bytes())
            }
        }

        #[cfg(feature = "automerge")]
        impl autosurgeon::Hydrate for $name {
            fn hydrate_bytes(bytes: &[u8]) -> Result<Self, autosurgeon::HydrateError> {
                Ok(Self(ByteKey::new(bytes)))
            }
        }
    };
}

alias_byte_key!(PartKey);
alias_byte_key!(ObjKey);
alias_byte_key!(PeerKey);

pub type BuckLevel = u8;
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct BuckId(u32);

impl BuckId {
    pub const ROOT: Self = Self::new(0, 0);
    pub const ARITY: u16 = 16;
    pub const BITS_PER_LEVEL: u8 = Self::ARITY.ilog2() as _;
    pub const MAX_LEVEL: u8 = u16::BITS as u8 / Self::BITS_PER_LEVEL;

    #[inline]
    pub const fn new(level: u8, index: u16) -> Self {
        let level = if level > Self::MAX_LEVEL {
            Self::MAX_LEVEL
        } else {
            level
        };
        let index = if level == Self::MAX_LEVEL {
            index
        } else {
            let max_index = (1u32 << (level as u32 * Self::BITS_PER_LEVEL as u32)) as u16;
            if index >= max_index {
                max_index.saturating_sub(1)
            } else {
                index
            }
        };
        Self(((level as u32) << 16) | index as u32)
    }

    #[inline]
    pub const fn level(&self) -> u8 {
        (self.0 >> 16) as _
    }

    #[inline]
    pub const fn index(&self) -> u16 {
        self.0 as _
    }

    #[inline]
    pub const fn parent(&self) -> Self {
        self.to_level(self.level().saturating_sub(1))
    }

    /// When going up levels, returns the parent of the current bucket.
    /// When going deeper, returns the first child at that level.
    #[inline]
    pub const fn to_level(&self, level: u8) -> Self {
        let level = if level > Self::MAX_LEVEL {
            Self::MAX_LEVEL
        } else {
            level
        };
        if level == self.level() {
            *self
        } else if level < self.level() {
            let diff = self.level() - level;
            let shift = (diff as u32) * (Self::BITS_PER_LEVEL as u32);
            Self::new(level, ((self.index() as u32) >> shift) as u16)
        } else {
            let diff = level - self.level();
            let shift = (diff as u32) * (Self::BITS_PER_LEVEL as u32);
            Self::new(level, ((self.index() as u32) << shift) as u16)
        }
    }

    #[inline]
    #[must_use]
    pub fn deepest_from_obj_key(obj_key: &ObjKey) -> Self {
        let hash = blake3::hash(obj_key.as_bytes());
        let bytes = hash.as_bytes();
        Self::new(Self::MAX_LEVEL, u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    /// The order a bucket's leaves are paged in: by the deepest bucket a key hashes to, then by
    /// key (`PartStoreServe::bucket_leaves`). It is not the order of the keys themselves, so a
    /// page's `next_after` is past its `after` by this order and may be below it by key order.
    #[must_use]
    pub fn leaf_cmp(a: &ObjKey, b: &ObjKey) -> std::cmp::Ordering {
        Self::deepest_from_obj_key(a)
            .index()
            .cmp(&Self::deepest_from_obj_key(b).index())
            .then_with(|| a.cmp(b))
    }

    #[inline]
    #[must_use]
    pub fn from_obj_key(level: BuckLevel, obj_key: &ObjKey) -> Self {
        debug_assert!(level <= Self::MAX_LEVEL);
        Self::deepest_from_obj_key(obj_key).to_level(level)
    }

    /// The next id in bucket order. It does not roll over to the next level: the last bucket of
    /// a level steps to a non-canonical id past it (`(1, 15)` to `(1, 16)`), which still sorts
    /// before the next level and lists nothing at its own. The last bucket of the deepest level
    /// steps to level `MAX_LEVEL + 1`, which sorts after every bucket and is no level a request
    /// may ask for: a walk that sees the step leave its working level is done, where an id that
    /// stayed on the last bucket would list it again for ever.
    #[inline]
    pub fn increment(&self) -> Self {
        Self(self.0 + 1)
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;

    /// Every canonical id of a level, in bucket order.
    fn level_ids(level: u8) -> impl Iterator<Item = BuckId> {
        let width = 1u32 << (u32::from(level) * u32::from(BuckId::BITS_PER_LEVEL));
        (0..width).map(move |index| BuckId::new(level, index as u16))
    }

    #[test]
    fn the_last_bucket_of_a_level_steps_to_a_non_canonical_id_before_the_next_level() {
        for level in 0..BuckId::MAX_LEVEL {
            let last = level_ids(level).last().expect("a level has buckets");
            assert_eq!(
                last,
                BuckId::new(level, u16::MAX),
                "the clamp of an index past the end is the last bucket"
            );
            let past = last.increment();
            assert_eq!(past.level(), level, "the step stays on the level it left");
            assert_ne!(
                BuckId::new(past.level(), past.index()),
                past,
                "level {level}: {past:?} is not a bucket of the level"
            );
            assert!(past > last, "level {level}");
            assert!(
                past < BuckId::new(level + 1, 0),
                "level {level}: {past:?} sorts before the next level's first bucket"
            );
        }
    }

    #[test]
    fn the_last_bucket_of_the_deepest_level_steps_past_every_level() {
        let last = BuckId::new(BuckId::MAX_LEVEL, u16::MAX);
        let past = last.increment();
        // A step that stayed on the last bucket would make a listing from it list it again.
        assert_ne!(past, last);
        assert!(past > last);
        assert_eq!(past.level(), BuckId::MAX_LEVEL + 1);
        assert!(past.level() > BuckId::MAX_LEVEL);
    }

    #[test]
    fn increment_is_the_next_bucket_inside_a_level() {
        for level in 0..=BuckId::MAX_LEVEL {
            let ids = level_ids(level).collect::<Vec<_>>();
            for pair in ids.windows(2) {
                assert_eq!(pair[0].increment(), pair[1], "level {level}");
            }
        }
    }

    #[test]
    fn the_deepest_range_of_the_last_bucket_reaches_the_last_deepest_index() {
        // A bucket covers the deepest indices that `to_level` maps onto it, the last bucket of
        // every level included: the top deepest index belongs to the last bucket of each level.
        let deepest = BuckId::new(BuckId::MAX_LEVEL, u16::MAX);
        for level in 0..=BuckId::MAX_LEVEL {
            let last = BuckId::new(level, u16::MAX);
            assert_eq!(deepest.to_level(level), last, "level {level}");
        }
    }

    #[test]
    fn every_key_renders_as_one_multibase_encoding() {
        for key in [
            PartKey::new(b"/seds"),
            PartKey::new(b"/drawer/plans"),
            PartKey::new(b"o:/object/path"),
            PartKey::new(b"o:\x00\x01"),
            PartKey::new(&[4; 32]),
        ] {
            let text = key.to_string();
            assert!(text.starts_with('z'), "{text} is not multibase base58btc");
            assert!(
                !text.starts_with('/') && !text.starts_with("o:"),
                "{text} reads as text rather than as an encoded key"
            );
            assert_eq!(text.parse::<PartKey>().expect("own text form parses"), key);
        }
        let digest = ObjKey::new(&[7; 32]);
        assert!(digest.to_string().starts_with('z'), "{digest}");
        let mut part_bytes = b"o:".to_vec();
        part_bytes.extend_from_slice(digest.as_bytes());
        let part = PartKey::new(&part_bytes);
        assert_eq!(part.to_string().parse::<PartKey>().unwrap(), part);
        assert_eq!(part.as_bytes(), part_bytes.as_slice());
    }

    #[test]
    fn keys_round_trip_through_their_text_form() {
        for key in [
            PartKey::new(b"/seds"),
            PartKey::new(b"/binary\xff\x00"),
            PartKey::new(b"o:zero"),
            PartKey::new(b"o:\x00\x01"),
        ] {
            assert_eq!(key.to_string().parse::<PartKey>().unwrap(), key, "{key}");
        }
        for key in [
            ObjKey::new(b"/object/path"),
            ObjKey::new(b"zero"),
            ObjKey::new(&[9; 32]),
        ] {
            assert_eq!(key.to_string().parse::<ObjKey>().unwrap(), key, "{key}");
        }
        let peer = PeerKey::new(&[3; 32]);
        assert_eq!(peer.to_string().parse::<PeerKey>().unwrap(), peer);
    }

    #[test]
    fn text_that_is_not_a_key_is_rejected() {
        assert!("not_base58_hash".parse::<ObjKey>().is_err());
        assert!("".parse::<PartKey>().is_err());
        assert!("0OIl".parse::<PartKey>().is_err());
        assert!("o:".parse::<PartKey>().is_err());
        assert!("o:notbase58".parse::<PartKey>().is_err());
        assert!("z0OIl!".parse::<PartKey>().is_err());
        // Text-shaped keys are no longer special: a name is a label, not a text form.
        assert!("/seds".parse::<PartKey>().is_err());
        assert!("/object/path".parse::<ObjKey>().is_err());
        assert!("o:/object/path".parse::<PartKey>().is_err());
        assert!("o:z3abc".parse::<PartKey>().is_err());
    }

    #[test]
    fn human_readable_serde_reads_the_display_form() {
        let read = |text: &str| {
            PartKey::deserialize(
                serde::de::value::StrDeserializer::<serde::de::value::Error>::new(text),
            )
        };
        let seds = PartKey::new(b"/seds");
        assert_eq!(read(&seds.to_string()).unwrap(), seds);
        assert!(read("/seds").is_err(), "a label is not a text form");
        assert!(read("").is_err());
        assert!(read("not_base58_hash").is_err());
    }
}
