//! The page: starts the workflow worker and shows every assertion it reports.
//!
//! The browser test reads `#status` (`running`, `ready-to-reload`, then `ok`, or `failed: ...`)
//! and `#steps`, a list that gains one item per assertion passed by the page or worker.
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;
use web_sys::ErrorEvent;
use web_sys::MessageEvent;
use web_sys::Worker;
use web_sys::WorkerOptions;
use web_sys::WorkerType;

fn document() -> web_sys::Document {
    web_sys::window()
        .expect("the host runs in a window")
        .document()
        .expect("a window has a document")
}

fn status(text: &str) {
    let status = document()
        .get_element_by_id("status")
        .expect("the page has #status");
    // The first failure names the root cause; later worker completions or generic events cannot hide it.
    if status
        .text_content()
        .is_some_and(|current| current.starts_with("failed: "))
    {
        return;
    }
    status.set_text_content(Some(text));
}

/// Reports a page panic without replacing an earlier, more specific failure.
pub fn failed(reason: &str) {
    status(&format!("failed: {reason}"));
}

fn passed(step: &str) {
    let item = document()
        .create_element("li")
        .expect("an element is created");
    item.set_text_content(Some(step));
    document()
        .get_element_by_id("steps")
        .expect("the page has #steps")
        .append_child(&item)
        .expect("the list takes an item");
}

pub fn page() {
    wasm_bindgen_futures::spawn_local(async {
        // Only a window can ask for persistent storage; the worker owns OPFS itself.
        let storage = web_sys::window()
            .expect("the host runs in a window")
            .navigator()
            .storage();
        let granted = wasm_bindgen_futures::JsFuture::from(
            storage
                .persist()
                .expect("a secure context has storage.persist()"),
        )
        .await
        .expect("storage.persist() answers")
            == wasm_bindgen::JsValue::TRUE;
        passed(&format!(
            "the page asked storage.persist() (granted: {granted})"
        ));
        start_worker();
    });
}

fn start_worker() {
    let options = WorkerOptions::new();
    options.set_type(WorkerType::Module);
    let worker = Worker::new_with_options("./worker.js", &options).expect("the worker starts");
    let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
        let message: serde_json::Value = serde_json::from_str(
            &event
                .data()
                .as_string()
                .expect("the worker posts JSON strings"),
        )
        .expect("the worker posts JSON");
        if let Some(step) = message["step"].as_str() {
            passed(step);
        } else if message["ready_to_reload"].as_bool() == Some(true) {
            status("ready-to-reload");
        } else if message["done"].as_bool() == Some(true) {
            status("ok");
        } else if let Some(reason) = message["failed"].as_str() {
            failed(reason);
        }
    });
    worker.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
    on_message.forget();
    let on_error = Closure::<dyn FnMut(ErrorEvent)>::new(move |event: ErrorEvent| {
        // The worker's own report of a panic names the cause; the error event only says it died.
        let current = document()
            .get_element_by_id("status")
            .expect("the page has #status")
            .text_content();
        if current.as_deref() == Some("running") {
            status(&format!("failed: {}", event.message()));
        }
    });
    worker.set_onerror(Some(on_error.as_ref().unchecked_ref()));
    on_error.forget();
    // The worker is kept alive by the page's own references: leaked on purpose, the page is the test.
    std::mem::forget(worker);
}
