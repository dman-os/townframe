//! The shell's own browsing of this device's node: the drawers the operator stands in, one
//! opened drawer at a time, and the notes a stored query selects there.
//!
//! This is the trusted adapter ADR 091 §3 names. It runs stored data, so it keeps every grant
//! of its own: a [`Session`] goes through the operator's port and reads through a docs handle
//! scoped to the drawer it opened, never through a micro's. A query that names another drawer, or
//! a kind the shell does not show, is refused by [`Query::lower`] before a poll is made for it.
//!
//! A visit is a generation. Opening a drawer retires every visit before it: their feeds are
//! closed, and a board or a lease that completes late for one is refused before it can change
//! what is shown.
//!
//! Nothing here reads a note's value. A board row is a document, a key and a version.

mod document;

mod documents;
pub use documents::micro::ID as DOCUMENTS_ID;
pub use documents::micro::VIEW as DOCUMENTS_VIEW;
pub use documents::micro::micro as documents_micro;

mod feed;
pub use feed::BoardRows;
pub use feed::Coverage;

mod hosting;
pub use hosting::request_status;

mod locations;
pub(crate) use locations::locations;

mod micro;
pub use micro::BrowserHost;
pub use micro::ID;
pub use micro::micro;

mod people;
mod route;

mod session;
pub use session::BrowseError;
pub use session::Session;
pub use session::Visit;

mod state;

mod themes;
pub use themes::micro::ID as THEMES_ID;
pub use themes::micro::VIEW as THEMES_VIEW;
pub use themes::micro::micro as themes_micro;

mod view;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod navigation;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
