use futures::StreamExt;
use futures::stream;
use method_core::EventStream;

use super::*;

impl Handler<ObserveCapability> for AuthorityService {
    async fn call(
        &self,
        request: Envelope<ObserveCapability>,
    ) -> Result<
        ResponseEnvelope<EventStream<CapabilityChange, AuthorityServiceError>>,
        AuthorityServiceError,
    > {
        let capability = request.params.capability;
        let revisions = self.changes.clone();
        // Subscribed before the admission check, so a retraction the ledger runs after the
        // check bumps a revision this stream has not seen yet.
        let changes = revisions.subscribe();
        self.resolve(capability).await?.require(Rights::USE)?;
        let state = Some((self.ledger.clone(), revisions, changes));
        let updates = stream::unfold(state, move |state| async move {
            let (ledger, revisions, mut changes) = state?;
            changes
                .changed()
                .await
                .expect("the stream retains its authority revision sender");
            let status = cap::ask(&ledger, |reply| cap::Command::Resolve(capability, reply)).await;
            match status {
                Ok(_) => Some((
                    Ok(CapabilityChange {
                        status: CapabilityStatus::Live,
                    }),
                    Some((ledger, revisions, changes)),
                )),
                Err(AuthorityError::InvalidCapability) => Some((
                    Ok(CapabilityChange {
                        status: CapabilityStatus::Retracted,
                    }),
                    None,
                )),
                Err(error) => Some((Err(error.into()), None)),
            }
        });
        let events: EventStream<CapabilityChange, AuthorityServiceError> = Box::pin(
            stream::once(async {
                Ok(CapabilityChange {
                    status: CapabilityStatus::Live,
                })
            })
            .chain(updates),
        );
        Ok(events.into())
    }
}

#[cfg(test)]
#[path = "observe_tests.rs"]
mod tests;
