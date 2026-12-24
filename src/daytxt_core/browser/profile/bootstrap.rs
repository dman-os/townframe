//! The local pointer is not an arrangement. Its only other state is an explicit
//! setup interrupted between recording intent and recording the Cabinet receipt.
use super::ProfileDraft;
use super::ProfileRef;
use super::Session;
use crate::browser::document::fresh_command;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::drawer::node::DrawerRef;
use clay_store::BatchOp;
use clay_store::OrderedStore;
use daytxt_views::navigation::Arrangement;
use futures::future::LocalBoxFuture;
use std::rc::Rc;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum Selection {
    // This version fixes the request body, including the table title. Don't change
    // the payload under a pending command when adding new setup defaults.
    EmptyV1 {
        drawer: DrawerRef,
        command: CommandId,
    },
    Selected(ProfileRef),
}

impl Selection {
    pub(crate) fn pending(drawer: DrawerRef) -> Self {
        Self::EmptyV1 {
            drawer,
            command: fresh_command("profile"),
        }
    }

    pub(crate) async fn create(&self, session: &Session) -> Result<ProfileRef, String> {
        let Self::EmptyV1 { drawer, command } = self else {
            return Err("A profile is already selected.".into());
        };
        let receipt = session
            .create_profile(drawer, command, &Arrangement::new("Home".into()))
            .await
            .map_err(|e| e.to_string())?;
        Ok(ProfileRef {
            drawer: drawer.clone(),
            document: receipt.doc_id,
        })
    }
}

type LocalResult<T> = LocalBoxFuture<'static, Result<T, String>>;

/// Keep the platform store generic only at construction. IndexedDB futures are local.
#[derive(Clone)]
pub(crate) struct Bootstrap {
    load: Rc<dyn Fn() -> LocalResult<Option<Selection>>>,
    save: Rc<dyn Fn(Vec<u8>) -> LocalResult<()>>,
}

impl Bootstrap {
    pub(crate) fn new<S: OrderedStore + 'static>(store: Arc<S>) -> Self {
        const KEY: &[u8] = b"selection";
        let reader = Rc::new(store.subspace("navigation"));
        let writer = Rc::clone(&reader);
        Self {
            load: Rc::new(move || {
                let reader = Rc::clone(&reader);
                Box::pin(async move {
                    let bytes = reader.get(KEY).await.map_err(|e| e.to_string())?;
                    bytes
                        .map(|b| {
                            serde_json::from_slice(&b)
                                .map_err(|e| format!("Invalid profile selection: {e}"))
                        })
                        .transpose()
                })
            }),
            save: Rc::new(move |bytes| {
                let writer = Rc::clone(&writer);
                Box::pin(async move {
                    writer
                        .apply(vec![BatchOp::Put(KEY.to_vec(), bytes)])
                        .await
                        .map_err(|e| e.to_string())
                })
            }),
        }
    }

    pub(crate) async fn read(&self) -> Result<Option<Selection>, String> {
        (self.load)().await
    }

    pub(crate) async fn write(&self, value: &Selection) -> Result<(), String> {
        (self.save)(serde_json::to_vec(value).unwrap()).await
    }

    pub(crate) async fn select(
        &self,
        session: &Session,
        selected: ProfileRef,
    ) -> Result<ProfileDraft, String> {
        let draft = session
            .read_profile(&selected)
            .await
            .map_err(|e| e.to_string())?;
        self.write(&Selection::Selected(selected)).await?;
        Ok(draft)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::browser::tests::Rig;
    use clay_store::MemoryStore;

    #[tokio::test]
    async fn interruption_after_create_resumes_the_same_document_and_never_elects_a_replacement() {
        let rig = Rig::boot().await;
        let session = rig.session();
        let drawer = session.create_drawer().await.unwrap();
        let store = Arc::new(MemoryStore::new());
        let reopen = || Bootstrap::new(Arc::clone(&store));
        assert!(reopen().read().await.unwrap().is_none());
        let pending = Selection::pending(drawer.clone());
        reopen().write(&pending).await.unwrap();
        let document = pending.create(&session).await.unwrap();
        let restored = reopen().read().await.unwrap().unwrap();
        assert_eq!(restored.create(&rig.session()).await.unwrap(), document);
        let chosen = Selection::Selected(document.clone());
        reopen().write(&chosen).await.unwrap();
        let Selection::Selected(selected) = reopen().read().await.unwrap().unwrap() else {
            panic!()
        };
        assert_eq!(selected, document);
        let reopened = rig.session().read_profile(&selected).await.unwrap();
        assert_eq!(reopened.entries().len(), 0);
        let mut missing = document;
        missing.drawer.descriptor = missing.document.clone();
        assert!(reopen().select(&session, missing).await.is_err());
        assert_eq!(reopen().read().await.unwrap(), Some(chosen));
        rig.wire.fault(|faults| faults.lapse_drawers = true);
        assert_eq!(
            session.access_loss(&drawer).await,
            crate::browser::BrowseError::Lapsed
        );
        rig.stop().await;
    }
}
