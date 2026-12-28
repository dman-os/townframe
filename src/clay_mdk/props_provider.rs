//! Independently linked provider. Every instance reads the same declaration, not the supplier.
use std::cell::Cell;
use std::rc::Rc;

use clay_mdk::Context;
use clay_mdk::Error;
use clay_mdk::hooks::use_view_props;
use dioxus::prelude::*;

pub mod props_manifest;
use props_manifest::Card;
use props_manifest::CardInputs;
use props_manifest::Selection;

async fn activate(context: Context) -> Result<(), Error> {
    let tasks = context.clone();
    context.publish_view::<Card>(move || {
        let props = use_view_props::<CardInputs>();
        let action = props.link(props.value.on_select);
        let id = props.value.item_id.clone();
        let label = &props.value.label;
        assert_ne!(label,"Fault", "fixture failed in update-props");
        let renders = use_hook(|| Rc::new(Cell::new(0)));
        renders.set(renders.get()+1);
        let rendered = renders.get();
        let mut count = use_signal(|| 0);
        let selected = id.clone();
        let tasks = tasks.clone();
        rsx! { section {
            if !props.value.compact {
                button { aria_label: "Select {id}", onclick: move |_| {
                    let action = action.clone();
                    let item_id = selected.clone();
                    tasks.spawn(async move { action.call::<_,()>(&Selection { item_id }).await.unwrap(); });
                }, "Select {id}" }
            }
            button { aria_label: "Count {id}", onclick: move |_| count += 1, "{label}: {count}" }
            p { "{id} renders: {rendered}" }
            slot { name: "tools" }
        }}
    })
}
clay_mdk::export_micro!(activate, props_manifest::provider);
