//! The browser backend for `clay_rt_wcmp`: components compile on the page's own
//! `WebAssembly` engine. Everything else — the generated bindings, the WASI host, the
//! resource tables, and store semantics — is shared with the native and Wasmi backends, so
//! the three cannot drift apart.
//!
//! The shell supplies bytes; this module supplies the engine and the linker.
//!
//! The backend it wraps, `wcmp-wasm-core-web`, is the JavaScript API and exists only on
//! `wasm32`. So is this crate: off `wasm32` it compiles empty, which is what lets the shared
//! composition crates depend on it unconditionally and still build for the native lanes.

#![cfg(target_arch = "wasm32")]

/// The page's `WebAssembly` engine, made once per page: a browser has one `WebAssembly`, and every
/// package here and every nodule (`wasm_rt_wcmp::runtime(clay_rt_wcmp_web::engine()?)`) runs on it.
pub fn engine() -> Result<wcmp::Engine, String> {
    thread_local! {
        static ENGINE: std::cell::OnceCell<wcmp::Engine> = const { std::cell::OnceCell::new() };
    }
    ENGINE.with(|slot| {
        if let Some(engine) = slot.get() {
            return Ok(engine.clone());
        }
        let engine = wcmp::Engine::with_backend(wcmp_wasm_core_web::Web::new())
            .map_err(|error| error.to_string())?;
        Ok(slot.get_or_init(|| engine).clone())
    })
}

/// Compile `bytes` on [`engine`] and assemble the shared linker over them.
///
/// # Errors
///
/// Compilation or linker assembly failed; the message is for the shell to report.
pub async fn load(bytes: &[u8]) -> Result<clay_rt_wcmp::WcmpPackage, String> {
    clay_rt_wcmp::WcmpPackage::load(engine()?, bytes).await
}
