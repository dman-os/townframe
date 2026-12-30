//! Dropping a native keyring write does not stop the blocking IO. Own the
//! mint through its last write, so reopening or tearing down this node in
//! the same process can wait before erasing keys. Only the SQL reservation
//! survives restart. Never wait for another drawer or hold a lock over IO.

use std::collections::BTreeMap;
use std::sync::Mutex;

use big_cabinet_core::drawer::node::DrawerId;
use tokio::sync::watch;

static MINTS: Mutex<BTreeMap<DrawerId, watch::Sender<()>>> = Mutex::new(BTreeMap::new());

pub(in crate::keyline_drawers) async fn complete<T: Send + 'static>(
    drawer: DrawerId,
    work: impl Future<Output = T> + Send + 'static,
) -> T {
    struct Running(DrawerId);
    impl Drop for Running {
        fn drop(&mut self) {
            MINTS.lock().unwrap().remove(&self.0).unwrap();
        }
    }
    let previous = MINTS.lock().unwrap().insert(drawer, watch::Sender::new(()));
    assert!(previous.is_none(), "one mint per local reservation");
    let running = Running(drawer);
    tokio::spawn(async move {
        let _running = running;
        work.await
    })
    .await
    .expect("a mint runs to completion")
}

pub(in crate::keyline_drawers) async fn wait(drawer: DrawerId) {
    let running = MINTS
        .lock()
        .unwrap()
        .get(&drawer)
        .map(watch::Sender::subscribe);
    if let Some(mut running) = running {
        running
            .changed()
            .await
            .expect_err("the only signal is closing");
    }
}
