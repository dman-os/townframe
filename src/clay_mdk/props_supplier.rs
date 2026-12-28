//! Supplier fixture. Only the collection row knows where to find a card.
use clay_mdk::Context;
use clay_mdk::Error;
use clay_mdk::Link;
use clay_mdk::Nsid;
use clay_mdk::PropValue;
use clay_mdk::hooks::PresentationSlot;
use clay_mdk::hooks::use_rows;
use dioxus::prelude::*;

use std::rc::Rc;

pub mod props_manifest;
use props_manifest::Board;
use props_manifest::CardInputs;
use props_manifest::Cards;
use props_manifest::SELECT;
use props_manifest::Selection;

async fn activate(context: Context) -> Result<(), Error> {
    let cards = context.collection::<Cards>().unwrap();
    let owner = context.clone();
    context.publish::<Board>(move || {
        let rows = use_rows(&cards);
        let mut showing = use_signal(|| false);
        let mut first = use_signal(|| "Alpha");
        let second = use_signal(|| "Beta".to_owned());
        let actions = use_hook(|| {
            let bind = || {
                let guard = owner
                    .bind_callback(Nsid::literal(SELECT), move |item: Selection| {
                        let mut second = second;
                        async move {
                            second.set(format!("Selected {}", item.item_id));
                            Ok(())
                        }
                    })
                    .unwrap();
                let handle = guard.capability().unwrap();
                (guard, handle)
            };
            Rc::new([bind(), bind()])
        });
        let Some(row) = rows.first() else {
            return rsx! {p {"No cards"}};
        };
        let reference = &row.links[row.value.detail.index()];
        let title = &row.value.title;
        let card = |index: usize, id: &str, label: String| {
            PropValue::encode(
                &CardInputs {
                    item_id: id.into(),
                    label,
                    compact: index == 1,
                    on_select: Link::at(0),
                },
                vec![actions[index].1.clone()],
            )
            .unwrap()
        };
        rsx! {
            p { "Discovered: {title}" }
            if showing() {
                PresentationSlot { reference:reference.clone(), props:card(0,"A",first().into()),
                    button { slot:"tools", onclick:move |_| first.set("Updated"), "Rename A" }
                }
                PresentationSlot { reference:reference.clone(), props:card(1,"B",second()) }
                p { "Requested: {first}" }
                button { onclick:move |_| first.set("Updated"), "Request updated label" }
                button { onclick:move |_| first.set("Fault"), "Fault cards" }
            } else {button { onclick:move |_| showing.set(true), "Show cards" }}
        }
    })
}
clay_mdk::export_micro!(activate, props_manifest::supplier);
