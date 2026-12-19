//! The observer: where the drivers report what they feed their machines and what the machines
//! command, and where the facade's handles report what a caller was told. It exists so a
//! simulation can record a semantic trace of a run without the production code knowing there is
//! one: the embedder hands the hive an [`Observer`] ([`Embedder::observer`](crate::Embedder::observer)),
//! and by default it is a no-op that formats nothing and allocates nothing.
//!
//! Every report is a site name (`hub.command`, `document.input`, ...) and a value that is
//! `Debug`; the observer decides whether to render it. The sites are the boundaries a replay
//! must agree on: the inputs a driver feeds a machine, the commands it flushes, the outcomes of
//! the calls it ran, and the results a handle gave its caller.

use std::fmt::Debug;
use std::sync::Arc;

/// What receives the reports.
pub trait Observe: Send + Sync + 'static {
    fn observe(&self, site: &'static str, event: &dyn Debug);
}

/// A handle on an [`Observe`], or none. Clones share it.
#[derive(Clone, Default)]
pub struct Observer(Option<Arc<dyn Observe>>);

impl Observer {
    pub fn new(observe: impl Observe) -> Self {
        Self(Some(Arc::new(observe)))
    }

    /// Report `event` at `site`.
    pub fn record(&self, site: &'static str, event: &dyn Debug) {
        if let Some(observe) = &self.0 {
            observe.observe(site, event);
        }
    }

    /// Whether anyone is listening, for a caller that would build its report only to record it.
    pub fn is_listening(&self) -> bool {
        self.0.is_some()
    }
}

impl Debug for Observer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(if self.0.is_some() {
            "Observer(..)"
        } else {
            "Observer(none)"
        })
    }
}
