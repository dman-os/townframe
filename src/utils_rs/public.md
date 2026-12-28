# Public API of `utils_rs`

Written by `cargo x guardrails api --package utils_rs --bless`.

External crates in signatures: `anyhow`, `async_trait`, `bs58`, `color_eyre`, `dashmap`, `displaydoc`, `dotenv_flow`, `educe`, `futures`, `indexmap`, `jiff`, `regex`, `serde`, `serde_json`, `structstruck`, `surelock`, `tokio`, `tracing`, `tracing_futures`, `tracing_unwrap`, `url`, `uuid`.

## utils_rs

```rust
macro_rules! anyhow_to_eyre {
    ();
}

macro_rules! error_loc {
    ($($arg:tt)*);
}

macro_rules! eyre_to_anyhow {
    ();
}

macro_rules! function {
    ();
}

macro_rules! function_full {
    ();
}

macro_rules! optional_expr {
    ($exp:expr);
    ();
}

macro_rules! optional_ident {
    ();
    ($token1:ident);
    ($token1:ident, $($token2:ident,)+);
}

macro_rules! optional_token {
    ();
    ($token1:tt);
    ($token1:tt, $($token2:tt,)+);
}

macro_rules! table_tests {
    ($name:ident, $args:pat, $body:tt);
    (
        $name:ident tokio, $args:pat, $body:tt, $(enable_tracing :
        $enable_tracing:expr,)? $(multi_thread : $multi_thread:expr,)?
    );
    ($name:ident async_double, $args:pat, $init_body:tt, $cleanup_body:tt);
}

macro_rules! warn_loc {
    ($($arg:tt)*);
}

#[derive(Debug)]
pub struct AbortableJoinSet { /* private fields */ }
impl AbortableJoinSet {
    pub fn new() -> Self;
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn spawn<F>(&self, fut: F) -> Result<TaskHandle, AbortableJoinSetError>
    where
        F: std::future::Future<Output = ()> + Send + 'static;
    pub fn abort(&self);
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn stop(
        &self,
        timeout: Duration,
    ) -> Result<(), AbortableJoinSetStopError>;
}
impl Default for AbortableJoinSet;

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum AbortableJoinSetError {
    Aborted,
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum AbortableJoinSetStopError {
    Aborted,
    JoinError(tokio::task::JoinError),
    Timeout(tokio::time::error::Elapsed),
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum AbortableTaskError {
    FoundDead,
    Aborted,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CHeapStr { /* private fields */ }
impl CHeapStr {
    pub fn new(string: impl Into<Cow<'static, str>>) -> Self;
    pub fn as_str(&self) -> &str;
}
impl Eq for CHeapStr;
impl Hash for CHeapStr;
impl Ord for CHeapStr;
impl PartialEq for CHeapStr;
impl PartialOrd for CHeapStr;
impl std::borrow::Borrow<str> for CHeapStr;
impl std::fmt::Debug for CHeapStr;
impl std::fmt::Display for CHeapStr;
impl std::ops::Deref for CHeapStr;
impl<T> From<T> for CHeapStr
where
    T: Into<Cow<'static, str>>;

pub type DHashMap<K, V> = dashmap::DashMap<K, V>;

pub type DHashMapMutRef<'a, K, V> = dashmap::mapref::one::RefMut<'a, K, V>;

pub type DHashMapRef<'a, K, V> = dashmap::mapref::one::Ref<'a, K, V>;

pub trait JsonExt {
    fn remove_keys_from_obj(self, keys: &[&str]) -> Self;
    fn destructure_into_self(self, from: Self) -> Self;
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub struct SerReport(_);
impl Serialize for SerReport;
impl<'de> serde::Deserialize<'de> for SerReport;

#[derive(Debug)]
pub struct TaskHandle { /* private fields */ }
impl TaskHandle {
    pub fn abort(&self);
    pub fn is_finished(&self) -> bool;
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn join(self, timeout: Duration) -> Result<(), AbortableTaskError>;
}

pub trait ToAnyhow {
    type Out;
    fn to_anyhow(self) -> Self::Out;
}

pub trait ToEyre {
    type Out;
    fn to_eyre(self) -> Self::Out;
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum WaitOnHandleError {
    JoinError(tokio::task::JoinError),
    Timeout(tokio::time::error::Elapsed),
}

#[cfg(not(target_arch = "wasm32"))]
pub async fn backoff(last_backoff_ms: u64, max_ms: u64) -> u64;
#[cfg(not(target_arch = "wasm32"))]
pub async fn wait_on_handle_with_timeout<T>(
    mut join_handle: tokio::task::JoinHandle<T>,
    timeout: Duration,
) -> Result<T, WaitOnHandleError>;
pub async fn wait_on_handle<T>(
    join_handle: tokio::task::JoinHandle<T>,
) -> Result<T, tokio::task::JoinError>;
pub fn anyhow_to_eyre(err: anyhow::Error) -> eyre::Report;
pub fn app_startup_elapsed() -> std::time::Duration;
pub fn app_startup_elapsed_ms() -> u128;
pub fn default<T: Default>() -> T;
pub fn dotenv_hierarchical() -> Res<Vec<PathBuf>>;
pub fn eyre_to_anyhow(err: eyre::Report) -> anyhow::Error;
pub fn find_entry_recursive_sync(from: &Path, name: &str) -> Res<Option<PathBuf>>;
pub fn get_env_var<K>(key: K) -> Res<String>
where
    K: AsRef<std::ffi::OsStr>;
pub fn init_app_startup_clock();
pub fn scale_timeout(timeout: Duration) -> Duration;
pub fn timeout_multiplier() -> u32;
pub fn type_name_raw<T>() -> &'static str;

impl JsonExt for serde_json::Value;
impl<T> ToAnyhow for Result<T, eyre::Report>;
impl<T> ToEyre for Result<T, anyhow::Error>;
```

## utils_rs::batching

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchPolicy {
    pub max_latency: Duration,
    pub max_items: usize,
    pub max_bytes: usize,
}
impl FlushPolicy for BatchPolicy;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DebouncePolicy {
    pub quiet_window: Duration,
    pub max_latency: Duration,
}
impl FlushPolicy for DebouncePolicy;

pub trait FlushPolicy {
    fn deadline(&self, first_push: Instant, last_push: Instant) -> Instant;
    fn flush_immediately(&self, _pushes: usize, _bytes: usize) -> bool { .. }
}

pub struct KeyedBatcher<K, V, P> { /* private fields */ }
impl<K, V, P> KeyedBatcher<K, V, P>
where
    K: Ord + Clone,
    P: FlushPolicy,
{
    pub fn new(
        policy: P,
        size_of: impl Fn(&V) -> usize + Send + Sync + 'static,
        reduce: impl Fn(&mut V, V) + Send + Sync + 'static,
    ) -> Self;
    pub fn push(&mut self, now: Instant, key: K, value: V);
    pub fn next_deadline(&self) -> Option<Instant>;
    pub fn take_due(&mut self, now: Instant) -> Vec<(K, V)>;
    pub fn remove(&mut self, key: &K) -> Option<V>;
    pub fn drain(&mut self) -> Vec<(K, V)>;
    pub fn is_empty(&self) -> bool;
    pub fn len(&self) -> usize;
}

pub type ReduceFn<V> = Box<dyn Fn(&mut V, V) + Send + Sync>;

pub type SizeFn<V> = Box<dyn Fn(&V) -> usize + Send + Sync>;
```

## utils_rs::census

```rust
pub struct CensusLayer { /* private fields */ }
impl CensusLayer {
    pub fn from_env() -> Option<Self>;
}
impl<S> Layer<S> for CensusLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>;
```

## utils_rs::expect_tags

```rust
pub const ERROR_ACTOR: &str = "task was found dead";
pub const ERROR_CALLER: &str = "caller dropped before response";
pub const ERROR_CANCELLED: &str = "cancel token was lit";
pub const ERROR_CHANNEL: &str = "channel error: closed?";
pub const ERROR_IMPOSSIBLE: &str = "pigs are flying";
pub const ERROR_INVALID_PATCH: &str = "invalid patch: hydration failed";
pub const ERROR_JSON: &str = "json error: oom?";
pub const ERROR_MUTEX: &str = "poisoned mutex";
pub const ERROR_PARSE: &str = "stringly type bites again";
pub const ERROR_TOKIO: &str = "tokio error: shutting down?";
pub const ERROR_UNRECONIZED: &str = "unrecognized identifier";
pub const ERROR_UTF8: &str = "utf8 error";
```

## utils_rs::hash

```rust
pub trait UuidExt {
    fn bs58(&self) -> String;
}

#[cfg(feature = "hash")]
pub async fn blake3_hash_reader<T: tokio::io::AsyncRead>(reader: T) -> Res<String>;
#[cfg(feature = "hash")]
pub async fn hash_reader<T: tokio::io::AsyncRead>(reader: T) -> Res<String>;
#[cfg(feature = "hash")]
pub fn blake3_hash_bytes_multibase(bytes: &[u8]) -> String;
#[cfg(feature = "hash")]
pub fn decode_base32_multibase(source: &str) -> eyre::Result<Vec<u8>>;
#[cfg(feature = "hash")]
pub fn decode_base58_multihash_blake3(digest: &str) -> Res<[u8; 32]>;
#[cfg(feature = "hash")]
pub fn encode_base32_multibase<T: AsRef<[u8]>>(source: T) -> String;
#[cfg(feature = "hash")]
pub fn encode_base58_multihash_blake3(hash_bytes: [u8; 32]) -> String;
#[cfg(feature = "hash")]
pub fn hash_bytes(bytes: &[u8]) -> String;
#[cfg(feature = "hash")]
pub fn hash_obj<T: serde::Serialize>(obj: &T) -> String;
#[cfg(feature = "hash")]
pub fn hash_str(string: &str) -> String;
pub fn decode_base58_multibase(source: &str) -> eyre::Result<Vec<u8>>;
pub fn decode_base58_multibase_onto(
    source: &str,
    buf: impl bs58::decode::DecodeTarget,
) -> eyre::Result<usize>;
pub fn decode_hex_multibase(source: &str) -> eyre::Result<Vec<u8>>;
pub fn encode_base58_multibase<T: AsRef<[u8]>>(source: T) -> String;
pub fn encode_hex_multibase<T: AsRef<[u8]>>(source: T) -> String;

impl UuidExt for Uuid;
```

## utils_rs::lru

```rust
pub struct KeyedLruPool<K> { /* private fields */ }
impl<K: std::hash::Hash + Eq + Clone> KeyedLruPool<K> {
    pub fn new(capacity: usize) -> Self;
    pub fn insert_key(&mut self, key: &K, cost: usize) -> Vec<K>;
    pub fn touch_key(&mut self, key: &K);
    pub fn remove_key(&mut self, key: &K);
    pub fn remove_keys<I>(&mut self, keys: I)
    where
        I: IntoIterator<Item = K>;
}

pub type LruItemId = u64;

pub struct LruPool { /* private fields */ }
impl LruPool {
    pub fn new(capacity: usize) -> Self;
    pub fn add(&mut self, id: LruItemId, cost: usize) -> Vec<LruItemId>;
    pub fn touch(&mut self, id: LruItemId);
    pub fn remove(&mut self, id: LruItemId);
    pub fn current_usage(&self) -> usize;
    pub fn capacity(&self) -> usize;
}

pub type SharedKeyedLruPool<K> = Arc<surelock::mutex::Mutex<KeyedLruPool<K>>>;
```

## utils_rs::prelude

```rust
pub use async_trait::async_trait;
pub use bs58;
pub use color_eyre::eyre::OptionExt as EyreOptExt;
pub use color_eyre::eyre::Result as Res;
pub use color_eyre::eyre::WrapErr;
pub use color_eyre::eyre::format_err as ferr;
pub use color_eyre::eyre::self as eyre;
pub use crate::CHeapStr;
pub use crate::DHashMap;
pub use crate::JsonExt;
pub use crate::ToAnyhow;
pub use crate::ToEyre;
pub use crate::default;
pub use crate::error_loc;
pub use crate::expect_tags::ERROR_ACTOR;
pub use crate::expect_tags::ERROR_CALLER;
pub use crate::expect_tags::ERROR_CANCELLED;
pub use crate::expect_tags::ERROR_CHANNEL;
pub use crate::expect_tags::ERROR_IMPOSSIBLE;
pub use crate::expect_tags::ERROR_INVALID_PATCH;
pub use crate::expect_tags::ERROR_JSON;
pub use crate::expect_tags::ERROR_MUTEX;
pub use crate::expect_tags::ERROR_PARSE;
pub use crate::expect_tags::ERROR_TOKIO;
pub use crate::expect_tags::ERROR_UNRECONIZED;
pub use crate::expect_tags::ERROR_UTF8;
pub use crate::hash::UuidExt;
pub use crate::warn_loc;
pub use dashmap;
pub use displaydoc;
pub use dotenv_flow;
pub use educe;
pub use futures::FutureExt;
pub use futures::StreamExt;
pub use futures;
pub use indexmap::IndexMap;
pub use indexmap::indexmap;
pub use jiff::Timestamp;
pub use jiff::self;
pub use regex;
pub use serde::Deserialize;
pub use serde::Serialize;
pub use serde_json::json;
pub use serde_json;
pub use std::collections::BTreeMap;
pub use std::collections::BTreeSet;
pub use std::collections::HashMap;
pub use std::collections::HashSet;
pub use std::path::Path;
pub use std::path::PathBuf;
pub use std::rc::Rc;
pub use std::sync::Arc;
pub use std::sync::LazyLock;
pub use std::time::Duration;
pub use structstruck::strike;
pub use tokio;
pub use tracing::debug;
pub use tracing::error;
pub use tracing::info;
pub use tracing::self;
pub use tracing::trace;
pub use tracing::warn;
pub use tracing_futures::Instrument;
pub use tracing_unwrap::OptionExt;
pub use tracing_unwrap::ResultExt;
pub use url::Url;
pub use uuid::Uuid;
pub use uuid::self;
```

## utils_rs::testing

```rust
pub fn assert_eq_json(
    (check_name, check): (&str, &serde_json::Value),
    (json_name, json): (&str, &serde_json::Value),
);
pub fn load_envs_once();
pub fn setup_tracing_once();
pub fn test_seed(default_seed: u64) -> u64;
```

## utils_rs::testing::alloc_count

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counted {
    pub allocations: u64,
    pub bytes: u64,
}

pub struct CountingAllocator;
unsafe impl GlobalAlloc for CountingAllocator;

pub fn finish() -> Counted;
pub fn measure<R>(op: impl FnOnce() -> R) -> (R, Counted);
pub fn start();
```

## utils_rs::tracing

```rust
pub fn setup_tracing() -> Res<()>;
pub fn setup_tracing_at(default_level: &str) -> Res<()>;
pub fn setup_tracing_once();
```
