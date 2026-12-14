//! Opaque per-redemption inputs. The renderer observes revisions, never the wire format.
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use tokio::sync::watch;

/// Retain the input subscription with a component grant, never with its DOM attributes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MountTarget<C> {
    pub component: C,
    pub props: Option<PropsFeed>,
}

impl<C> From<C> for MountTarget<C> {
    fn from(component: C) -> Self {
        Self {
            component,
            props: None,
        }
    }
}

#[derive(Clone)]
pub struct PropsSnapshot(Arc<dyn Any + Send + Sync>);

impl PropsSnapshot {
    pub fn new<T: Send + Sync + 'static>(payload: T) -> Self {
        Self(Arc::new(payload))
    }
    pub fn payload<T: 'static>(&self) -> &T {
        self.0
            .downcast_ref()
            .expect("the adapter owns its snapshot type")
    }
}

#[derive(Clone)]
pub struct PropsFeed {
    id: u64,
    values: watch::Receiver<(u64, PropsSnapshot)>,
}

impl PropsFeed {
    pub fn new(initial: PropsSnapshot) -> (Self, watch::Sender<(u64, PropsSnapshot)>) {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .unwrap();
        let (sender, values) = watch::channel((0, initial));
        (Self { id, values }, sender)
    }
    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn current(&self) -> (u64, PropsSnapshot) {
        self.values.borrow().clone()
    }
    pub fn subscribe(&self) -> watch::Receiver<(u64, PropsSnapshot)> {
        self.values.clone()
    }
}

impl std::fmt::Debug for PropsFeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("PropsFeed").field(&self.id).finish()
    }
}
impl PartialEq for PropsFeed {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl Eq for PropsFeed {}
