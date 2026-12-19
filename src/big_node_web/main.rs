//! Entry point of the browser node. Cargo builds every workspace binary for the native lanes too,
//! where there is no worker to host a node, so the native binary is empty. In the browser the
//! module's start only installs the panic hooks: the worker's script calls [`boot`](node::boot).

#[cfg(target_arch = "wasm32")]
mod node;
#[cfg(target_arch = "wasm32")]
mod page;

#[cfg(target_arch = "wasm32")]
fn main() {
    console_error_panic_hook::set_once();
    // The page learns why the worker died: a panic is posted before the console hook reports it.
    // The same module runs in the page (the port client), which has no one to tell.
    if node::in_worker() {
        let console_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            node::failed(&info.to_string());
            console_hook(info);
        }));
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn main() {}
