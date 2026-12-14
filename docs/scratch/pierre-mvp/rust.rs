use std::rc::Rc;
use std::time::Duration;

use dioxus::prelude::*;
use pierre_diffs_dioxus::CodeViewFile;
use pierre_diffs_dioxus::CodeViewView;
use pierre_diffs_dioxus::DiffStyle;
use pierre_diffs_dioxus::PtrEq;
use pierre_diffs_dioxus::Runtime;
use pierre_diffs_dioxus::ScrollMode;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub fn mount(root_id: String, patch: &str) -> Result<(), JsValue> {
    let files =
        CodeViewFile::<()>::from_patch(patch).map_err(|err| JsValue::from_str(&err.message))?;
    let app = move || {
        let files = files.clone();
        let runtime = use_hook(|| Runtime {
            sleep: PtrEq::new(Rc::new(|d: Duration| {
                Box::pin(gloo_timers::future::TimeoutFuture::new(d.as_millis() as u32))
            })),
            now: PtrEq::new(Rc::new(|| {
                web_sys::window().unwrap().performance().unwrap().now()
            })),
        });
        rsx! {
            CodeViewView::<()> {
                files,
                scroll: ScrollMode::Own { height: "100%".to_string() },
                runtime,
                diff_style: DiffStyle::Unified,
            }
        }
    };
    dioxus_web::launch::launch_virtual_dom(
        VirtualDom::new_with_props(
            move |app: Rc<dyn Fn() -> Element>| app(),
            Rc::new(app) as Rc<dyn Fn() -> Element>,
        ),
        dioxus_web::Config::new().rootname(root_id),
    );
    Ok(())
}
