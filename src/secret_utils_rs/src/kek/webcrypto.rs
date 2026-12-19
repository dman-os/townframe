//! The browser's [`KekProvider`]: non-extractable AES-256-GCM `CryptoKey`s kept in IndexedDB.
//!
//! # Why AES-GCM and not AES-KW
//!
//! WebCrypto offers AES-KW (RFC 3394) for wrapping keys, but it takes only multiples of eight
//! bytes, is deterministic (the same secret under the same key wraps to the same bytes) and has no
//! associated data, so an envelope could not be bound to the row it belongs to. AES-GCM seals any
//! length, takes the [`Envelope::associated_data`] that binds the version, algorithm and the
//! caller's context, and is the algorithm Android's Keystore and the Apple and Windows keystores
//! offer too, so the envelope format is shared. The nonce is 96 random bits drawn per wrap; with
//! a handful of wraps per key (a seed, a KEK, rewraps after a rotation) the birthday bound for
//! random GCM nonces (2^32 messages per key) is nowhere near.
//!
//! # Where the key lives
//!
//! `crypto.subtle.generateKey` is called with `extractable: false`, and the `CryptoKey` is stored
//! by structured clone in the IndexedDB object store `kek` of the database the caller names, keyed
//! by KEK version. A structured clone of a `CryptoKey` keeps the opaque key handle and its
//! `extractable` flag, so neither this code nor any script of the origin can read the key bytes
//! back: `exportKey` throws. What a script of the same origin *can* still do is ask the browser to
//! unwrap, which is the honest limit of this tier (ADR 072); a passkey (WebAuthn PRF) to gate
//! unwrapping is a later step. It works in a window and in a dedicated worker, both of which have
//! `indexedDB` and `crypto.subtle`.
//!
//! Tabs of one origin share the database, so two may race to make the first key (or a rotation):
//! each key is written with `add`, which fails on an existing version, and the loser reads the
//! winner's key instead of replacing it.

use std::cell::RefCell;
use std::collections::BTreeMap;

use js_sys::Array;
use js_sys::Promise;
use js_sys::Uint8Array;
use send_wrapper::SendWrapper;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use wasm_bindgen_futures::JsFuture;
use web_sys::AesGcmParams;
use web_sys::AesKeyGenParams;
use web_sys::CryptoKey;
use web_sys::IdbDatabase;
use web_sys::IdbFactory;
use web_sys::IdbOpenDbRequest;
use web_sys::IdbRequest;
use web_sys::IdbTransaction;
use web_sys::IdbTransactionMode;
use web_sys::SubtleCrypto;

use super::Algorithm;
use super::Envelope;
use super::KekError;
use super::KekProvider;
use super::NONCE_LEN;
use super::SecretBytes;

const OBJECT_STORE: &str = "kek";
const ALGORITHM_NAME: &str = "AES-GCM";

fn backend(context: &'static str) -> impl FnOnce(JsValue) -> KekError {
    move |error| KekError::Backend(format!("{context}: {error:?}"))
}

/// A promise settled by the request's `success`/`error` events. Handlers are attached
/// synchronously, so awaiting later cannot miss the event.
fn settled(request: &IdbRequest) -> JsFuture {
    JsFuture::from(Promise::new(&mut |resolve, reject| {
        request.set_onsuccess(Some(&resolve));
        request.set_onerror(Some(&reject));
    }))
}

/// A promise that resolves when the transaction commits and rejects when it aborts.
fn committed(tx: &IdbTransaction) -> JsFuture {
    JsFuture::from(Promise::new(&mut |resolve, reject| {
        tx.set_oncomplete(Some(&resolve));
        tx.set_onabort(Some(&reject));
    }))
}

struct Inner {
    subtle: SubtleCrypto,
    db: IdbDatabase,
    /// Every version the database held when last read. A key is a handle, not bytes.
    keys: RefCell<BTreeMap<u32, CryptoKey>>,
}

/// A [`KekProvider`] over non-extractable `CryptoKey`s in IndexedDB. See the module docs.
pub struct WebCryptoKek {
    // The JS handles are bound to the thread that made them. A wasm32 build without the `atomics`
    // feature has one thread, and `SendWrapper` turns a use from any other into a panic instead of
    // unsoundness, which is what lets an embedder hold this where it must be `Send + Sync`.
    inner: SendWrapper<Inner>,
}

impl WebCryptoKek {
    /// Open the IndexedDB database `database` of the current window or worker, and load the key-
    /// encryption keys it holds: generating the first (version 1) if this origin has none.
    pub async fn open(database: &str) -> Result<Self, KekError> {
        let global = js_sys::global();
        let factory: IdbFactory = js_sys::Reflect::get(&global, &"indexedDB".into())
            .map_err(backend("reading indexedDB"))?
            .dyn_into()
            .expect("the browser has indexedDB");
        let crypto: web_sys::Crypto = js_sys::Reflect::get(&global, &"crypto".into())
            .map_err(backend("reading crypto"))?
            .dyn_into()
            .expect("the browser has WebCrypto");

        let request: IdbOpenDbRequest = factory
            .open_with_u32(database, 1)
            .map_err(backend("opening the database"))?;
        let on_upgrade = Closure::<dyn FnMut(web_sys::Event)>::new(move |event: web_sys::Event| {
            let request: IdbOpenDbRequest = event
                .target()
                .expect("an upgrade event has a target")
                .unchecked_into();
            let db: IdbDatabase = request
                .result()
                .expect("an upgrade has a result")
                .unchecked_into();
            db.create_object_store(OBJECT_STORE)
                .expect("the object store is created");
        });
        request.set_onupgradeneeded(Some(on_upgrade.as_ref().unchecked_ref()));
        settled(&request)
            .await
            .map_err(backend("opening the database"))?;
        let db: IdbDatabase = request
            .result()
            .map_err(backend("opening the database"))?
            .unchecked_into();

        let this = Self {
            inner: SendWrapper::new(Inner {
                subtle: crypto.subtle(),
                db,
                keys: RefCell::new(BTreeMap::new()),
            }),
        };
        this.reload().await?;
        if this.inner.keys.borrow().is_empty() {
            this.add_fresh(1).await?;
        }
        Ok(this)
    }

    /// Replace the loaded keys with what the database holds now.
    async fn reload(&self) -> Result<(), KekError> {
        let tx = self
            .inner
            .db
            .transaction_with_str(OBJECT_STORE)
            .map_err(backend("reading the keys"))?;
        let store = tx
            .object_store(OBJECT_STORE)
            .map_err(backend("reading the keys"))?;
        let versions = store.get_all_keys().map_err(backend("reading the keys"))?;
        let values = store.get_all().map_err(backend("reading the keys"))?;
        // `settled` attaches its handlers at once, so both are in place before the first await and
        // the second request's event cannot slip past; the result is read from the request
        let (versions_done, values_done) = (settled(&versions), settled(&values));
        versions_done.await.map_err(backend("reading the keys"))?;
        values_done.await.map_err(backend("reading the keys"))?;
        let versions: Array = versions
            .result()
            .map_err(backend("reading the keys"))?
            .unchecked_into();
        let values: Array = values
            .result()
            .map_err(backend("reading the keys"))?
            .unchecked_into();
        let mut loaded = BTreeMap::new();
        for (version, key) in versions.iter().zip(values.iter()) {
            let version = version.as_f64().expect("a version is a number") as u32;
            let key: CryptoKey = key.dyn_into().expect("the store holds only CryptoKeys");
            assert!(
                !key.extractable(),
                "a stored key-encryption key is not extractable"
            );
            loaded.insert(version, key);
        }
        *self.inner.keys.borrow_mut() = loaded;
        Ok(())
    }

    /// Generate a key and store it as `version`, then reload. Another tab that stored that
    /// version first wins, and its key is the one loaded.
    async fn add_fresh(&self, version: u32) -> Result<(), KekError> {
        let usages = Array::of2(&"encrypt".into(), &"decrypt".into());
        let params = AesKeyGenParams::new(ALGORITHM_NAME, 256);
        let key: CryptoKey = JsFuture::from(
            self.inner
                .subtle
                .generate_key_with_object(&params, false, &usages)
                .map_err(backend("generating the key"))?,
        )
        .await
        .map_err(backend("generating the key"))?
        .dyn_into()
        .expect("an AES key generates a CryptoKey");
        assert!(!key.extractable(), "the key was generated non-extractable");

        let tx = self
            .inner
            .db
            .transaction_with_str_and_mode(OBJECT_STORE, IdbTransactionMode::Readwrite)
            .map_err(backend("storing the key"))?;
        let request = tx
            .object_store(OBJECT_STORE)
            .map_err(backend("storing the key"))?
            .add_with_key(&key, &JsValue::from_f64(version.into()))
            .map_err(backend("storing the key"))?;
        // A version another tab stored first fails `add` with a ConstraintError. Cancelling the
        // default action keeps the failed request from aborting the transaction and from
        // surfacing as an uncaught error event; the error is read below.
        let ignore = Closure::<dyn FnMut(web_sys::Event)>::new(|event: web_sys::Event| {
            event.prevent_default();
        });
        request.set_onerror(Some(ignore.as_ref().unchecked_ref()));
        committed(&tx).await.map_err(backend("storing the key"))?;
        if let Some(error) = request.error().map_err(backend("storing the key"))? {
            assert_eq!(
                error.name(),
                "ConstraintError",
                "only a lost race fails the add"
            );
        }
        self.reload().await
    }

    /// The key of `version`, reading the database again if this provider has not seen it (another
    /// tab rotated).
    async fn key_of(&self, version: u32) -> Result<CryptoKey, KekError> {
        if let Some(key) = self.inner.keys.borrow().get(&version) {
            return Ok(key.clone());
        }
        self.reload().await?;
        self.inner
            .keys
            .borrow()
            .get(&version)
            .cloned()
            .ok_or(KekError::UnknownVersion(version))
    }

    fn params(&self, nonce: &[u8; NONCE_LEN], version: u32, context: &[u8]) -> AesGcmParams {
        let aad = Envelope::associated_data(Algorithm::Aes256Gcm, version, context);
        let params = AesGcmParams::new(ALGORITHM_NAME, &Uint8Array::from(&nonce[..]));
        params.set_additional_data(&Uint8Array::from(aad.as_slice()));
        params
    }
}

impl KekProvider for WebCryptoKek {
    fn current_version(&self) -> u32 {
        *self
            .inner
            .keys
            .borrow()
            .last_key_value()
            .expect("an opened provider holds a key")
            .0
    }

    async fn wrap(&self, context: &[u8], secret: &[u8]) -> Result<Envelope, KekError> {
        let version = self.current_version();
        let key = self.key_of(version).await?;
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce).expect("the browser has entropy");
        let sealed = JsFuture::from(
            self.inner
                .subtle
                .encrypt_with_object_and_u8_array(
                    &self.params(&nonce, version, context),
                    &key,
                    secret,
                )
                .map_err(backend("sealing"))?,
        )
        .await
        .map_err(backend("sealing"))?;
        Ok(Envelope::new(
            Algorithm::Aes256Gcm,
            version,
            nonce,
            Uint8Array::new(&sealed).to_vec(),
        ))
    }

    async fn unwrap(&self, context: &[u8], envelope: &Envelope) -> Result<SecretBytes, KekError> {
        if envelope.algorithm() != Algorithm::Aes256Gcm {
            return Err(KekError::WrongAlgorithm {
                expected: Algorithm::Aes256Gcm,
                found: envelope.algorithm(),
            });
        }
        let key = self.key_of(envelope.kek_version()).await?;
        let params = self.params(envelope.nonce(), envelope.kek_version(), context);
        let opened = JsFuture::from(
            self.inner
                .subtle
                .decrypt_with_object_and_u8_array(&params, &key, envelope.sealed())
                .map_err(backend("opening"))?,
        )
        .await
        .map_err(|error| {
            // WebCrypto reports every authentication failure as an OperationError
            let name = js_sys::Reflect::get(&error, &"name".into()).ok();
            if name.and_then(|name| name.as_string()).as_deref() == Some("OperationError") {
                KekError::Refused
            } else {
                backend("opening")(error)
            }
        })?;
        // the plaintext's JS copy is wiped once it is in zeroizing memory
        let view = Uint8Array::new(&opened);
        let secret = SecretBytes::new(view.to_vec());
        view.fill(0, 0, view.length());
        Ok(secret)
    }

    async fn rotate(&self) -> Result<u32, KekError> {
        self.add_fresh(self.current_version() + 1).await?;
        Ok(self.current_version())
    }
}
