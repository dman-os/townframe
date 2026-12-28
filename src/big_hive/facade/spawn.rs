//! The node's task spawner: what `subduction` and the ephemeral handler spawn their background
//! work through, with every task reachable from one registry so that ending the node ends them.

use std::sync::Arc;

use future_form::Sendable;
use futures::future::BoxFuture;
use futures::stream::AbortHandle;
use subduction_core::spawn::Spawn;

/// Spawns what the node runs in the background (message dispatch, requests in flight). The abort
/// handle of every running task is kept in one registry that the clones share, so that a node that
/// is killed ends them all (`abort_all`) and not only the ones their holders can still reach. A task
/// removes its own entry as it ends, so the registry does not grow with every request.
///
/// It is not a `JoinSet` that the next spawn reaps. A spawn happens inside tasks of the same set,
/// and reaping polls every join handle, the running task's own included: tokio allows that, but
/// `n0_future`'s browser task holds its state mutably across the poll of its future, so polling its
/// own handle panics with "RefCell already borrowed".
#[derive(Clone, Default)]
pub(crate) struct NodeSpawn {
    tasks: Arc<RunningTasks>,
    next: Arc<std::sync::atomic::AtomicU64>,
}

/// The running tasks of a [`NodeSpawn`] and its clones. Ending the last clone ends them, as dropping
/// a `JoinSet` does; the tasks hold it weakly, so they do not keep themselves alive.
#[derive(Default)]
struct RunningTasks(std::sync::Mutex<std::collections::BTreeMap<u64, AbortHandle>>);

impl Drop for RunningTasks {
    fn drop(&mut self) {
        for abort in self
            .0
            .get_mut()
            .expect("never held across a panic")
            .values()
        {
            abort.abort();
        }
    }
}

impl NodeSpawn {
    /// End every task spawned through this spawner or a clone of it.
    #[cfg(test)]
    pub(super) fn abort_all(&self) {
        for abort in self
            .tasks
            .0
            .lock()
            .expect("never held across a panic")
            .values()
        {
            abort.abort();
        }
    }
}

impl Spawn<Sendable> for NodeSpawn {
    fn spawn(&self, fut: BoxFuture<'static, ()>) -> AbortHandle {
        let (task, abort) = futures::future::abortable(fut);
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.tasks
            .0
            .lock()
            .expect("never held across a panic")
            .insert(id, abort.clone());
        let tasks = Arc::downgrade(&self.tasks);
        // detached: aborting is how the node cancels a task, and it ends the task
        drop(n0_future::task::spawn(async move {
            task.await.ok();
            // gone with the node, whose drop aborted this task
            if let Some(tasks) = tasks.upgrade() {
                tasks
                    .0
                    .lock()
                    .expect("never held across a panic")
                    .remove(&id);
            }
        }));
        abort
    }
}
