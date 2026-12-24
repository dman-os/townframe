//! Documents as a built-in of the shell: opening a whole document through whatever micro
//! registered an opener for its datum kind. It holds no node port, so it is locked and native and
//! publishes nothing but its view.

pub(super) mod micro;
mod view;
