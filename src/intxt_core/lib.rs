//! Native intxt vocabulary and reader. A root is a drawer, not its descriptor or its index.

pub mod client;
pub mod generic;

use big_cabinet_core::datum::Declaration;
use big_cabinet_core::datum::Universe;
use std::sync::LazyLock;

pub static UNIVERSE: LazyLock<Universe> = LazyLock::new(|| {
    Universe::collect([
        Declaration::of::<generic::Intxt>().unwrap(),
        Declaration::of::<generic::Title>().unwrap(),
        Declaration::of::<generic::Body>().unwrap(),
    ])
});

#[cfg(test)]
mod tests;
