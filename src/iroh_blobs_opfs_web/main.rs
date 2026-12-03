//! Entry point of the browser host. Cargo builds every workspace binary for the native lanes too,
//! where there is no page to report to, so the native binary is empty. The same wasm module runs
//! in the page and in its dedicated worker: a window means the page.

#[cfg(target_arch = "wasm32")]
mod host;
#[cfg(target_arch = "wasm32")]
mod worker;

#[cfg(target_arch = "wasm32")]
fn main() {
    console_error_panic_hook::set_once();
    if web_sys::window().is_some() {
        host::page();
    } else {
        wasm_bindgen_futures::spawn_local(worker::serve());
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn main() {}
