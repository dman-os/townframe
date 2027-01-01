use big_cabinet_core::authority::CapabilityChange;
use big_cabinet_core::authority::CapabilityStatus;
use big_cabinet_core::authority::ObserveCapability;
use big_hive::Availability;
use big_hive::Subject;
use futures::StreamExt;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;

use super::*;
use crate::hive::Hive;

async fn authorize_availability(
    capabilities: &DomainCapabilities,
    access: &dyn DocAccess,
    context: &RequestContext,
    metadata: &HttpMetadata,
    capability: CapId,
    doc_id: &DocId,
) -> Result<(), DocsError> {
    context.validate()?;
    let caller = capabilities
        .resolve::<DocScope>(context, metadata, capability)
        .await
        .map_err(authority_error)?;
    if !matches!(&caller.authority, DomainAuthority::Scoped(_))
        || !DocsService::allowed(
            access,
            context,
            &caller.authority,
            AccessRequest::Read(doc_id),
        )
        .await?
    {
        return Err(DocsError::Denied);
    }
    Ok(())
}

impl DocsService {
    /// Where `document` stands for `by`, asking the hive without starting anything: a document it
    /// does not hold has no local content.
    async fn local_usability(
        hive: &Hive,
        by: IndividualId,
        document: DocumentId,
    ) -> LocalDocUsability {
        if hive.doc_head_state(&document).await.is_none() {
            // nothing is held: the hive has been asked for it only if someone holds interest
            return if hive
                .interests(by)
                .borrow()
                .contains(&Subject::Document(document))
            {
                LocalDocUsability::NoLocalContent
            } else {
                LocalDocUsability::NotObserved
            };
        }
        match hive.availability(by, &Subject::Document(document)).await {
            Availability::Missing => LocalDocUsability::NoLocalContent,
            Availability::Pending | Availability::Parked => {
                LocalDocUsability::PendingMaterialization
            }
            Availability::Ready => LocalDocUsability::Usable,
        }
    }

    async fn freshness(
        hive: &Hive,
        by: IndividualId,
        document: DocumentId,
    ) -> (bool, Option<String>, Option<i64>) {
        let Some(freshness) = hive.doc_freshness(&document).await else {
            return (false, None, None);
        };
        let (content_source, last_full_sync_at_ms) = match freshness.source_peer {
            Some(peer) => (
                Some(big_cabinet_core::drawer::GroupKey(peer.to_bytes()).to_string()),
                hive.last_full_sync(by, peer).await,
            ),
            None => (None, None),
        };
        (freshness.stale, content_source, last_full_sync_at_ms)
    }

    async fn availability(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: GetDocAvailability,
    ) -> Result<DocAvailability, DocsError> {
        authorize_availability(
            &self.capabilities,
            self.access.as_ref(),
            context,
            metadata,
            params.capability,
            &params.doc_id,
        )
        .await?;
        let document = crate::hive::document_id(&params.doc_id)?;
        let by = self
            .acting
            .for_doc(&self.hive, &params.doc_id)
            .await
            .ok_or(DocsError::Denied)?;
        let local_usability = Self::local_usability(&self.hive, by, document).await;
        let (stale, content_source, last_full_sync_at_ms) =
            Self::freshness(&self.hive, by, document).await;
        authorize_availability(
            &self.capabilities,
            self.access.as_ref(),
            context,
            metadata,
            params.capability,
            &params.doc_id,
        )
        .await?;
        Ok(DocAvailability {
            sync_demand: self
                .hive
                .interests(by)
                .borrow()
                .contains(&Subject::Document(document)),
            doc_id: params.doc_id,
            local_usability,
            stale,
            content_source,
            last_full_sync_at_ms,
        })
    }

    async fn observe_availability(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: ObserveDocAvailability,
    ) -> Result<EventStream<DocAvailability, DocsError>, DocsError> {
        context.validate()?;
        let authority_changes = self
            .authority
            .subscribe(
                context.child(),
                ObserveCapability {
                    capability: params.capability,
                },
            )
            .await
            .map_err(authority_error)?;
        let policy_changes = self.access.subscribe_changes();
        authorize_availability(
            &self.capabilities,
            self.access.as_ref(),
            context,
            metadata,
            params.capability,
            &params.doc_id,
        )
        .await?;
        let observer =
            |context: RequestContext, params: ObserveDocAvailability| AvailabilityObserver {
                capabilities: self.capabilities.clone(),
                access: Arc::clone(&self.access),
                context,
                metadata: metadata.clone(),
                params,
                tasks: self.tasks.clone(),
            };
        let delivery = observer(context.child(), params.clone());
        let by = self
            .acting
            .for_doc(&self.hive, &params.doc_id)
            .await
            .ok_or(DocsError::Denied)?;
        let pump = observer(context.child(), params);
        let hive = Arc::clone(&self.hive);
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let (completion, completed) = tokio::sync::oneshot::channel();
        self.tasks
            .spawn(async move {
                let result = tokio::select! {
                    biased;
                    _ = pump.tasks.cancelled() => Ok(()),
                    _ = pump.context.cancellation.cancelled() => Ok(()),
                    _ = pump.context.expired() => Ok(()),
                    _ = sender.closed() => Ok(()),
                    result = pump.watch_access(authority_changes, policy_changes) => result,
                    result = pump.pump(&hive, by, &sender) => result,
                };
                let result = match result {
                    Err(error) if ends_quietly(&error) => Ok(()),
                    result => result,
                };
                let _consumer_closed = completion.send(result);
            })
            .ok_or(ContextError::Cancelled)?;
        let stream =
            futures::stream::unfold(Some((receiver, completed, delivery)), |state| async move {
                let (mut receiver, mut completed, delivery) = state?;
                match delivery.next(&mut receiver, &mut completed).await {
                    Ok(Some(snapshot)) => {
                        Some((Ok(snapshot), Some((receiver, completed, delivery))))
                    }
                    Ok(None) => None,
                    Err(error) if ends_quietly(&error) => None,
                    Err(error) => Some((Err(error), None)),
                }
            });
        Ok(Box::pin(stream))
    }
}

/// A retraction, a revoked read, or the subscriber going away ends an availability
/// subscription without an error item.
fn ends_quietly(error: &DocsError) -> bool {
    matches!(
        error,
        DocsError::Denied
            | DocsError::Context(ContextError::Cancelled | ContextError::DeadlineExceeded)
    )
}

/// One side of an `ObserveDocAvailability` subscription: the pump that produces snapshots or the
/// stream that delivers them. Each re-checks read access under its own child context, so a
/// retraction or policy change stops both the pump before it reads and the stream before it
/// hands out a snapshot the pump queued while access still held.
struct AvailabilityObserver {
    capabilities: DomainCapabilities,
    access: Arc<dyn DocAccess>,
    context: RequestContext,
    /// The credential the subscription was opened with, which every re-authorization presents.
    metadata: HttpMetadata,
    params: ObserveDocAvailability,
    tasks: Spawner,
}

impl AvailabilityObserver {
    async fn authorize(&self) -> Result<(), DocsError> {
        authorize_availability(
            &self.capabilities,
            self.access.as_ref(),
            &self.context,
            &self.metadata,
            self.params.capability,
            &self.params.doc_id,
        )
        .await
    }

    /// Re-authorizes after every capability or access-policy change. Returns `Ok` once the
    /// capability is retracted, and the first authorization failure otherwise.
    async fn watch_access(
        &self,
        mut authority_changes: service_client_core_rs::ClientStream<ObserveCapability>,
        mut policy_changes: Option<tokio::sync::watch::Receiver<u64>>,
    ) -> Result<(), DocsError> {
        loop {
            tokio::select! {
                biased;
                change = authority_changes.next() => match change {
                    Some(Ok(CapabilityChange { status: CapabilityStatus::Live })) => {}
                    Some(Ok(CapabilityChange { status: CapabilityStatus::Retracted })) => return Ok(()),
                    Some(Err(error)) => return Err(authority_error(error)),
                    None => {
                        tracing::warn!("authority change stream ended without retraction");
                        return Err(DocsError::AuthorityUnavailable(
                            "authority unavailable".into(),
                        ));
                    }
                },
                change = async {
                    match policy_changes.as_mut() {
                        Some(changes) => changes.changed().await,
                        None => std::future::pending().await,
                    }
                } => change.map_err(|_| {
                    tracing::warn!("access policy change stream ended");
                    DocsError::Access("access unavailable".into())
                })?,
            }
            self.authorize().await?;
        }
    }

    /// Queues a snapshot whenever local usability or sync demand changes. The channel holds one
    /// snapshot, so changes arriving while the consumer is busy coalesce into the next one, and
    /// an unchanged snapshot is never sent twice. The interest the pump holds on the document
    /// is what demands it from peers, and what the hive wakes it by: it says when anything the
    /// document's standing depends on may have moved, so the pump reads the usability again then
    /// and compares it with what it last sent, and a wake for nothing sends nothing.
    async fn pump(
        &self,
        hive: &Arc<Hive>,
        by: IndividualId,
        sender: &tokio::sync::mpsc::Sender<DocAvailability>,
    ) -> Result<(), DocsError> {
        let doc_id = &self.params.doc_id;
        let document = crate::hive::document_id(doc_id)?;
        self.authorize().await?;
        let mut interest = hive
            .interest(by, Subject::Document(document))
            .await
            .map_err(repository)?;
        let mut demand = hive.interests(by);
        let mut previous: Option<DocAvailability> = None;
        let mut pending = true;
        loop {
            tokio::select! {
                permit = sender.reserve(), if pending => {
                    let Ok(permit) = permit else {
                        return Ok(());
                    };
                    self.authorize().await?;
                    let (stale, content_source, last_full_sync_at_ms) =
                        DocsService::freshness(hive, by, document).await;
                    let snapshot = DocAvailability {
                        doc_id: doc_id.clone(),
                        local_usability: DocsService::local_usability(hive, by, document).await,
                        sync_demand: demand.borrow().contains(&Subject::Document(document)),
                        stale,
                        content_source,
                        last_full_sync_at_ms,
                    };
                    if previous.as_ref() != Some(&snapshot) {
                        previous = Some(snapshot.clone());
                        permit.send(snapshot);
                    }
                    pending = false;
                }
                changed = interest.changed() => {
                    changed.map_err(repository)?;
                    pending = true;
                }
                changed = demand.changed() => {
                    changed.map_err(repository)?;
                    pending = true;
                }
            }
        }
    }

    /// The next snapshot the pump queued, re-authorized before it is handed out. `None` once the
    /// subscription is cancelled or the pump finished cleanly; the pump's error otherwise.
    async fn next(
        &self,
        receiver: &mut tokio::sync::mpsc::Receiver<DocAvailability>,
        completed: &mut tokio::sync::oneshot::Receiver<Result<(), DocsError>>,
    ) -> Result<Option<DocAvailability>, DocsError> {
        tokio::select! {
            biased;
            _ = self.tasks.cancelled() => Ok(None),
            _ = self.context.cancellation.cancelled() => Ok(None),
            _ = self.context.expired() => Ok(None),
            result = &mut *completed => result
                .expect("availability pump reports completion")
                .map(|()| None),
            result = async {
                let snapshot = receiver.recv().await
                    .expect("availability pump completes before closing snapshots");
                self.authorize().await?;
                Ok::<_, DocsError>(snapshot)
            } => result.map(Some),
        }
    }
}

impl Handler<GetDocAvailability> for DocsService {
    async fn call(
        &self,
        request: Envelope<GetDocAvailability>,
    ) -> Result<ResponseEnvelope<DocAvailability>, DocsError> {
        tokio::select! {
            biased;
            _ = self.tasks.cancelled() => Err(ContextError::Cancelled.into()),
            _ = request.context.cancellation.cancelled() => Err(ContextError::Cancelled.into()),
            _ = request.context.expired() => Err(ContextError::DeadlineExceeded.into()),
            result = self.availability(&request.context, &request.metadata, request.params) => result.map(Into::into),
        }
    }
}

impl Handler<ObserveDocAvailability> for DocsService {
    async fn call(
        &self,
        request: Envelope<ObserveDocAvailability>,
    ) -> Result<ResponseEnvelope<EventStream<DocAvailability, DocsError>>, DocsError> {
        tokio::select! {
            biased;
            _ = self.tasks.cancelled() => Err(ContextError::Cancelled.into()),
            _ = request.context.cancellation.cancelled() => Err(ContextError::Cancelled.into()),
            _ = request.context.expired() => Err(ContextError::DeadlineExceeded.into()),
            result = self.observe_availability(&request.context, &request.metadata, request.params) => result.map(Into::into),
        }
    }
}

#[cfg(test)]
#[path = "availability_tests.rs"]
mod tests;
