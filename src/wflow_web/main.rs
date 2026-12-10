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
        // A page panic is visible in #status as well as the console; later errors must not replace it.
        let console_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            host::failed(&info.to_string());
            console_hook(info);
        }));
        host::page();
    } else {
        // The page learns why the worker died: a panic is posted before the console hook reports it.
        let console_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            worker::failed(&info.to_string());
            console_hook(info);
        }));
        wasm_bindgen_futures::spawn_local(worker::serve());
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn main() {}
