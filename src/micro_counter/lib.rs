//! The counter, authored once against the MDK's [`Context`]: a configured facet it counts in (or
//! an in-memory count when the composition granted none), two presentations of it (`view`, the
//! one its Settings section mounts, and a compact `badge`), a `count` call that answers the
//! current value and an `increment` call, which the toolbar's Increment button performs.
//! [`clay_mdk::export_micro!`] exports it as the `micro-client` guest on wasm32-wasip3 and as
//! the native `ACTIVATE` entry everywhere else; nothing here names a backend.
use std::cell::Cell;
use std::rc::Rc;

use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_mdk::Context;
use clay_mdk::Error;
use clay_mdk::Facet;
use clay_mdk::FacetState;
use clay_mdk::Operation;
use clay_mdk::OperationStatus;
use clay_mdk::hooks::Stylesheet;
use clay_mdk::hooks::use_facet;
use dioxus::prelude::*;
use micro_counter_manifest::COUNT;
use micro_counter_manifest::CounterBadge;
use micro_counter_manifest::CounterConfig;
use micro_counter_manifest::CounterView;
use micro_counter_manifest::INCREMENT;

/// What every presentation and the call count in: the granted configuration facet, or, when the
/// composition granted none (the counter also runs standalone), an in-memory count that only
/// the `view` increments.
#[derive(Clone)]
struct Counter {
    facet: Option<Facet<u64>>,
    standalone: Rc<Cell<u64>>,
}

impl Counter {
    /// The count the facet holds, `None` while it is still loading. An absent facet counts zero.
    fn value(&self) -> Result<Option<u64>, Error> {
        let Some(facet) = &self.facet else {
            return Ok(Some(self.standalone.get()));
        };
        Ok(match facet.current()?.state {
            FacetState::Loading => None,
            FacetState::Absent => Some(0),
            FacetState::Present(count) => Some(count),
        })
    }

    /// Count one more: the facet write (returned as submitted; the caller decides whether to await
    /// its settlement), or nothing more for an in-memory count. A facet still
    /// loading is [`Error::Unavailable`]: counting from a guessed zero would overwrite the stored
    /// count.
    fn increment(&self) -> Result<Option<Operation>, Error> {
        let Some(facet) = &self.facet else {
            self.standalone.set(self.standalone.get() + 1);
            return Ok(None);
        };
        let current = self.value()?.ok_or(Error::Unavailable)?;
        facet.write(current + 1).map(Some)
    }
}

/// Bind the counter's configuration facet when the composition granted one and publish its two
/// presentations and its call over it.
async fn activate(context: Context) -> Result<(), Error> {
    let counter = Counter {
        facet: context.config::<CounterConfig>()?,
        standalone: Rc::default(),
    };
    context.publish::<CounterView>({
        let counter = counter.clone();
        move || view(counter.clone())
    })?;
    context.publish::<CounterBadge>({
        let counter = counter.clone();
        move || badge(counter.clone())
    })?;
    context.publish_call(COUNT, {
        let counter = counter.clone();
        move |(): ()| {
            let counter = counter.clone();
            async move { counter.value()?.ok_or(Error::Unavailable) }
        }
    })?;
    // The toolbar's Increment button is a lazy reference to this call: pressing it starts this
    // incarnation if none is live, and the call holds it until the write is settled, so the
    // in-flight call is what keeps the counter live while the write becomes durable and the
    // provider cannot go idle with the increment still an unacknowledged overlay.
    context.publish_call(INCREMENT, move |(): ()| {
        let counter = counter.clone();
        async move {
            let Some(operation) = counter.increment()? else {
                return Ok(());
            };
            // Revision 0 is the local application; the next receipt is the settlement.
            let settled = operation
                .next(0)
                .await?
                .expect("a pending operation delivers its settlement");
            match settled.status {
                OperationStatus::Accepted => Ok(()),
                OperationStatus::RolledBack(failure) => Err(Error::Rejected(failure.to_string())),
                OperationStatus::LocallyApplied => {
                    unreachable!("a settlement receipt is not the local application")
                }
            }
        }
    })?;
    Ok(())
}

clay_mdk::export_micro!(activate, micro_counter_manifest::manifest);

/// The counter's own stylesheet: the layout of its parts, which the kit has no component for. It
/// names no colour, so a theme restyles the counter through the kit's tokens and parts.
const STYLES: &str = include_str!("styles.css");

/// Bumped whenever the standalone count changes. A global signal lives in its `VirtualDom`, so
/// every mount of the `view` presentation subscribes to the same one.
static STANDALONE_COUNTED: GlobalSignal<u64> = Signal::global(|| 0);

/// The counter's model and view in one render: `render` runs in a component scope of its own for
/// each mount (see [`Context::publish`]), so the signals here belong to one surface.
fn view(counter: Counter) -> Element {
    let _: u64 = STANDALONE_COUNTED();
    let mut operation = use_signal(|| None::<Operation>);
    let mut error = use_signal(|| None::<String>);
    let snapshot = counter.facet.as_ref().map(use_facet);
    let value = match &snapshot {
        Some(snapshot) => snapshot.state.clone(),
        None => FacetState::Present(counter.standalone.get()),
    };
    let increment = counter.clone();
    let document = counter.facet.clone().zip(snapshot);
    rsx! {
        div { class: "ct-counter",
            Stylesheet { css: STYLES }
            Button {
                variant: ButtonVariant::Outline,
                label: "Increment Wasm counter".to_owned(),
                disabled: matches!(value, FacetState::Loading),
                onclick: move |()| match increment.increment() {
                    // A standalone count has no document to notify the view of it changing, so
                    // the global tells every mount of this presentation to re-read it.
                    Ok(None) => *STANDALONE_COUNTED.write() += 1,
                    Ok(Some(submitted)) => {
                        operation.set(Some(submitted));
                        error.set(None);
                    }
                    Err(failure) => error.set(Some(format!("Write failed: {failure}"))),
                },
                match &value {
                    FacetState::Loading => rsx! { "Loading counter" },
                    FacetState::Absent => rsx! { "0" },
                    FacetState::Present(count) => rsx! { "{count}" },
                }
            }
            if let Some((facet, snapshot)) = document {
                if matches!(value, FacetState::Absent) {
                    p { "Counter configuration is absent; increment starts at zero." }
                }
                if snapshot.refreshing {
                    p { role: "status", "Refreshing counter configuration." }
                }
                p { "Pending counter writes: {snapshot.pending}" }
                if let Some(receipt) = operation().map(|operation| operation.current()) {
                    p { role: "status", "Operation {receipt.id}: {receipt.status:?}" }
                }
                if let Some(error) = error() {
                    p { role: "status", "{error}" }
                }
                Button {
                    variant: ButtonVariant::Outline,
                    label: "Refresh Wasm counter".to_owned(),
                    onclick: move |()| {
                        error.set(facet.refresh().err().map(|failure| format!("Refresh failed: {failure}")));
                    },
                    "Refresh counter"
                }
            }
        }
    }
}

/// The compact presentation: the count and nothing to act on. A standalone counter's badge shows
/// the in-memory count as of its last render, since only the `view` is notified of it changing.
fn badge(counter: Counter) -> Element {
    let snapshot = counter.facet.as_ref().map(use_facet);
    let text = match snapshot.map(|snapshot| snapshot.state) {
        None => counter.standalone.get().to_string(),
        Some(FacetState::Loading) => "…".into(),
        Some(FacetState::Absent) => "0".into(),
        Some(FacetState::Present(count)) => count.to_string(),
    };
    rsx! { span { role: "status", "aria-label": "Wasm counter badge", "Count: {text}" } }
}

/// The isomorphism proof: the same crate, linked natively through its `ACTIVATE` entry, publishes
/// what the manifest declares and serves its `count` call (the guest build is exercised by the
/// engine tests over the wasm component).
#[cfg(all(test, not(target_os = "wasi")))]
mod tests {
    use std::collections::BTreeMap;

    use clay_dioxus::NativeComponents;
    use clay_guest_session::capabilities::CapabilityLimits;
    use clay_guest_session::capabilities::CapabilitySession;
    use clay_host::ConfiguredMicro;
    use clay_host::Host;
    use clay_host::MicroId;
    use clay_host::Supervisor;
    use clay_mdk::MicroManifest;
    use clay_mdk::host::CollectionBindings;
    use clay_mdk::host::CollectionRegistry;
    use clay_mdk::host::DocumentService;
    use clay_mdk::host::ReplicaId;
    use clay_mdk::host::Resources;
    use clay_mdk::host::factory;

    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn the_native_entry_publishes_both_presentations_and_serves_the_count_call() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let host = Host::new();
                // Standalone: no configuration document granted, so the count lives in memory.
                let manifest = MicroManifest {
                    configuration_requests: vec![],
                    ..micro_counter_manifest::manifest()
                };
                let id = MicroId::from(&clay_mdk::MicroId::local(micro_counter_manifest::ID));
                let resources = Resources::new(
                    NativeComponents::new(&host),
                    DocumentService::new(16),
                    CollectionRegistry::new(ReplicaId::from_bytes([1; ReplicaId::LEN])),
                    std::sync::Arc::new(clay_mdk::host::ValueSchemas::default()),
                    [(id.clone(), &manifest)],
                );
                let counter = ConfiguredMicro {
                    identity: id.clone(),
                    eager: true,
                    enabled: true,
                    requirements: BTreeMap::new(),
                    unresolved_bindings: Vec::new(),
                    factory: factory(
                        resources,
                        clay_mdk::MicroId::local(micro_counter_manifest::ID),
                        manifest,
                        CollectionBindings::default(),
                        ACTIVATE,
                    ),
                };
                let supervisor = Supervisor::new(host.clone(), [counter]);
                assert!(supervisor.reconcile().await.is_empty());
                for name in [micro_counter_manifest::VIEW, micro_counter_manifest::BADGE] {
                    drop(supervisor.acquire(&id, name).await.unwrap());
                }
                let lease = supervisor.acquire(&id, COUNT).await.unwrap();
                let recipient = host.start("recipient");
                let reference = CapabilitySession::new(
                    host.clone(),
                    recipient.clone(),
                    CapabilityLimits::default(),
                )
                .mint(&lease)
                .unwrap();
                let mut request = Vec::new();
                ciborium::into_writer(&(), &mut request).unwrap();
                let response = reference.call(request).await.unwrap();
                assert_eq!(
                    ciborium::from_reader::<u64, _>(response.as_slice()).unwrap(),
                    0
                );
                drop((reference, lease));
                supervisor.shutdown().await.unwrap();
                host.close_instance(&recipient).unwrap();
                host.close();
            })
            .await;
    }
}
