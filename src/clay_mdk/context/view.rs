use std::rc::Rc;

use dioxus::prelude::*;
use serde::de::DeserializeOwned;

use super::Backend;
use super::Capability;
use super::Context;
use super::Error;
use crate::Link;
use crate::ParameterizedView;

/// A decoded value and the links from exactly that revision of this mount's inputs.
pub struct ViewProps<P> {
    pub value: Rc<P>,
    links: Rc<[Capability]>,
}

impl<P> Clone for ViewProps<P> {
    fn clone(&self) -> Self {
        Self {
            value: Rc::clone(&self.value),
            links: Rc::clone(&self.links),
        }
    }
}

impl<P> PartialEq for ViewProps<P> {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.value, &other.value)
    }
}

impl<P: DeserializeOwned> ViewProps<P> {
    fn decode(bytes: &[u8], links: impl Iterator<Item = Capability>) -> Self {
        let value =
            ciborium::from_reader(bytes).expect("view type disagrees with its declared schema");
        Self {
            value: Rc::new(value),
            links: links.collect(),
        }
    }

    pub fn link(&self, link: Link) -> Capability {
        self.links[link.index()].clone()
    }
}

/// Subscribe to this placement only. The mount memo decodes and mints once per revision,
/// including when more than one descendant reads it.
pub fn use_view_props<P: DeserializeOwned + 'static>() -> ViewProps<P> {
    use_context::<Memo<Result<ViewProps<P>, Error>>>()().expect("inputs available while mounted")
}

impl Context {
    /// Publish a view whose input type and schema are defined by the same declaration.
    pub fn publish_view<V: ParameterizedView>(
        &self,
        render: impl Fn() -> Element + 'static,
    ) -> Result<(), Error> {
        assert!(
            V::PROPS_SCHEMA.is_some(),
            "parameterized views require a schema"
        );
        type Setup<P> = Box<dyn Fn() -> Memo<Result<ViewProps<P>, Error>>>;
        let setup: Setup<V::Props> = match &self.0.backend {
            #[cfg(feature = "in_process")]
            Backend::InProcess(activation) => {
                let session = activation.capabilities.clone();
                Box::new(move || {
                    let signal = use_context::<clay_dioxus::NativeInputs>()
                        .0
                        .expect("validated inputs");
                    let session = session.clone();
                    use_memo(move || {
                        let snapshot = signal();
                        let value =
                            snapshot.payload::<clay_guest_session::collections::CollectionValue>();
                        let links = session.mint_inputs(value).map_err(|_| Error::Unavailable)?;
                        Ok(ViewProps::decode(
                            &value.body,
                            links.into_iter().map(Capability::in_process),
                        ))
                    })
                })
            }
            #[cfg(feature = "guest")]
            Backend::Guest(_) => Box::new(|| {
                let inputs = use_context::<Rc<crate::guest::MountInputs>>();
                let signal = *inputs.current.get().expect("validated inputs");
                use_memo(move || {
                    let input = signal();
                    Ok(ViewProps::decode(
                        &input.body,
                        input.capabilities.iter().cloned().map(Capability::guest),
                    ))
                })
            }),
        };
        self.0.backend.publish_component(
            V::NAME,
            V::PROPS_SCHEMA,
            Rc::new(move || {
                let current = setup();
                use_context_provider(|| current);
                if let Err(error) = current() {
                    return rsx! { p { role: "alert", "{error}" } };
                }
                render()
            }),
        )
    }
}
