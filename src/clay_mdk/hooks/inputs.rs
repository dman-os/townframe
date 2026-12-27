use std::cell::RefCell;
use std::rc::Rc;

use futures::FutureExt;

use super::SlotState;
use crate::Capability;
use crate::Error;
use crate::PropValue;

/// A slot has exactly one follower. A render replaces the desired value even if the follower
/// is currently awaiting activation. The follower reads again before it exposes a mount.
#[derive(Default)]
pub(super) struct Requested {
    current: RefCell<Option<PropValue>>,
    waiter: futures::task::AtomicWaker,
}

impl Requested {
    pub(super) fn set(&self, next: Option<PropValue>) {
        if *self.current.borrow() != next {
            self.current.replace(next);
            self.waiter.wake();
        }
    }

    fn latest(&self) -> Option<PropValue> {
        self.current.borrow().clone()
    }

    async fn changed(&self, seen: &Option<PropValue>) {
        std::future::poll_fn(|cx| {
            self.waiter.register(cx.waker());
            if *self.current.borrow() != *seen {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await
    }
}

pub(super) async fn follow_provider(
    reference: Capability,
    inputs: Rc<Requested>,
    mut show: impl FnMut(SlotState),
) {
    let mut accepted = None;
    loop {
        // Read before redemption so a concurrent enable is not lost. A rejected input is
        // different: its correction need not change the provider's status at all.
        let before = reference.status();
        let requested = inputs.latest();
        let mut initial = requested.clone();
        let mut result = reference.redeem_presentation(initial.as_ref()).await;
        if matches!(result, Err(Error::InvalidProps(_) | Error::Limit))
            && accepted.is_some()
            && initial != accepted
        {
            // Revalidate even the fallback on restart: a retained action may have retired.
            // Availability can fail independently of the bad edit. Keep the last good
            // snapshot until redemption succeeds, including across a disabled interval.
            initial = accepted.clone();
            result = reference.redeem_presentation(initial.as_ref()).await;
        }
        let proxy = match result {
            Ok(proxy) => proxy,
            Err(error) => {
                let invalid = matches!(error, Error::InvalidProps(_) | Error::Limit);
                show(SlotState::Unavailable(error, reference.status()));
                if invalid {
                    inputs.changed(&requested).await;
                } else {
                    reference.status_changed(before).await;
                }
                continue;
            }
        };
        accepted = initial;
        let mut seen = inputs.latest();
        let update = |next: &Option<PropValue>, accepted: &mut Option<PropValue>| {
            if next == accepted {
                return None;
            }
            let result = match next {
                Some(value) => proxy.set_props(value),
                None => Err(Error::InvalidProps("input required".into())),
            };
            if result.is_ok() {
                *accepted = next.clone();
            }
            result.err()
        };
        let error = update(&seen, &mut accepted);
        let component = match proxy.component() {
            Ok(component) => component,
            Err(error) => {
                show(SlotState::Unavailable(error, reference.status()));
                reference.status_changed(before).await;
                continue;
            }
        };
        show(SlotState::Mounted(component.clone(), error.clone()));
        let mut shown = error;
        // Keep a single component-model wait alive across all updates.
        let revoked = proxy.revoked().fuse();
        futures::pin_mut!(revoked);
        loop {
            futures::select_biased! {
                () = revoked => break,
                () = inputs.changed(&seen).fuse() => {
                    seen = inputs.latest();
                    let error = update(&seen, &mut accepted);
                    if error != shown {
                        show(SlotState::Mounted(component.clone(), error.clone()));
                        shown = error;
                    }
                }
            }
        }
        show(SlotState::Loading);
    }
}
