//! Implements the wire and state used by the sandboxed code to program the DOM.
//! Builds upon `dioxus_core::WriteMutations` but is engine-neutral.
//!
//! Guests use WASI WIT `presentation` interface to send batches of [`Mutation`]
//! operations that mirror `dioxus_core::WriteMutations` one-to-one.
//!
//! A renderer backend is any `WriteMutations` implementation plus event translation:
//! - Direct Blitz documents replay batches into `dioxus_native_dom::DioxusState::writer`.
//! - Host-composed surfaces replay batches into [`SurfaceTree`], which renders into the host
//!   Dioxus `VirtualDom` through `ComponentMount` without `ElementId` collisions
//!   and withdraws its subtree when its host `Mount` or `Instance` closes.

// cross sandbox props
mod props;
pub use props::MountTarget;
pub use props::PropsFeed;
pub use props::PropsSnapshot;

// projects that arena into a host `VirtualDom`
mod render;
pub use render::LightDomStylesheets;
pub use render::MountTemplate;
pub use render::admits_attribute;
pub use render::admits_element;
pub use render::render_diff_container;

// batch `WriteMutations` driver
mod replay;
pub use replay::replay;

// CSS sanitization against `url()`
mod stylesheet;
pub use stylesheet::refuse_fetching_stylesheet;
pub use stylesheet::wrap_in_media_query;

// validates batches into the retained arena
mod tree;
pub use tree::SurfaceTree;
pub use tree::listeners_named;

// the transport values and the host sink/session seam
mod wire;
pub use wire::AttributeValue;
pub use wire::ELEMENT_REPLY;
pub use wire::ElementAction;
pub use wire::ElementCommand;
pub use wire::ElementHandles;
pub use wire::ElementRead;
pub use wire::Event;
pub use wire::EventResponse;
pub use wire::Mutation;
pub use wire::NodeId;
pub use wire::PresentationError;
pub use wire::ScrollAlign;
pub use wire::ScrollBehavior;
pub use wire::ScrollIntoView;
pub use wire::ScrollOffsets;
pub use wire::SurfaceEventHandler;
pub use wire::SurfaceSession;
pub use wire::SurfaceSink;
