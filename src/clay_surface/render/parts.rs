//! A CSS part map belongs to a shadow boundary, not to a capability or renderer registry.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use dioxus::prelude::*;

use super::MountTemplate;

/// One live host. Aliases travel up this mount's actual ancestor chain; siblings and unrelated
/// roots never inherit the map. Count contributors so removing one of two equivalent mounts
/// doesn't withdraw a public name that still exists in the other.
struct Boundary {
    parent: Option<Rc<Self>>,
    own: RefCell<super::PartAliases>,
    descendants: RefCell<BTreeMap<Arc<str>, usize>>,
    redraw: Arc<dyn Fn() + Send + Sync>,
}

impl Boundary {
    fn contribute(&self, aliases: &[(String, Arc<str>)], add: bool) {
        if aliases.is_empty() {
            return;
        }
        let mut ancestor = self.parent.as_deref();
        while let Some(boundary) = ancestor {
            let mut counts = boundary.descendants.borrow_mut();
            let mut changed = false;
            for (_, public) in aliases {
                if add {
                    let count = counts.entry(Arc::clone(public)).or_default();
                    changed |= *count == 0;
                    *count += 1;
                } else {
                    let count = counts.get_mut(public).expect("alias was registered");
                    *count -= 1;
                    if *count == 0 {
                        counts.remove(public);
                        changed = true;
                    }
                }
            }
            drop(counts);
            if changed {
                (boundary.redraw)();
            }
            ancestor = boundary.parent.as_deref();
        }
    }

    fn exportparts(&self, mount: &MountTemplate) -> String {
        if *self.own.borrow() != mount.aliases {
            let old = self.own.replace(Arc::clone(&mount.aliases));
            self.contribute(&old, false);
            self.contribute(&mount.aliases, true);
        }
        let mut result = MountTemplate::KIT_EXPORTPARTS.to_owned();
        for (local, public) in mount.aliases.iter() {
            result.push(',');
            result.push_str(local);
            result.push(':');
            result.push_str(public);
        }
        for public in self.descendants.borrow().keys() {
            result.push(',');
            result.push_str(public);
        }
        result
    }
}

impl Drop for Boundary {
    fn drop(&mut self) {
        self.contribute(&self.own.borrow(), false);
    }
}

/// Its own render scope: a child's first/last alias updates the host attribute, not the
/// publisher's render closure or the retained guest tree. No new DOM wrapper around children.
#[component]
pub(super) fn PartBoundary(
    mount: MountTemplate,
    host_attrs: Vec<Attribute>,
    children: Element,
) -> Element {
    let boundary = use_context_provider(|| {
        Rc::new(Boundary {
            parent: try_consume_context(),
            own: Default::default(),
            descendants: Default::default(),
            redraw: dioxus_core::schedule_update(),
        })
    });
    let Some(template) = mount.element else {
        return rsx! { p { role: "alert", "Component unavailable: mount name limit reached." } };
    };
    let mut attrs = host_attrs;
    attrs.push(Attribute::new(
        "exportparts",
        boundary.exportparts(&mount),
        None,
        false,
    ));
    Ok(VNode::new(
        template,
        dioxus_core::DynamicValues::from_parts(
            None,
            Box::new([dioxus_core::DynamicNode::make_node(children)]),
            Box::new([attrs.into_boxed_slice()]),
        ),
    ))
}
