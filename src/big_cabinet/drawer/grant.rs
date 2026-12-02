//! GrantDrawer: a standing grant to a local actor on a drawer, in this service's ledger namespace.

use super::*;

impl DrawerService {
    async fn grant(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: GrantDrawer,
    ) -> Result<(), DrawersError> {
        let core = &self.core;
        let caller = core
            .invocation(context, metadata, params.capability)
            .await?;
        core.authorize(context, &caller.authority, &params.drawer_id, Access::Admin)
            .await?;
        if !caller.rights.contains(Rights::DELEGATE) {
            return Err(DrawersError::Denied);
        }
        core.grant(
            context,
            params.subject_id,
            drawer_object(params.access, &params.drawer_id),
            // No source makes it a standing grant, stored beside the owner's, instead of a
            // delegation that lives only as long as the granter's capability.
            (!params.durable).then_some(params.capability),
        )
        .await
    }
}

impl Handler<GrantDrawer> for DrawerService {
    async fn call(
        &self,
        request: Envelope<GrantDrawer>,
    ) -> Result<ResponseEnvelope<()>, DrawersError> {
        Ok(self
            .grant(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_spells_the_level() {
        let subject = Uuid7::new();
        let request = GrantDrawer {
            capability: CapId::from_bytes([1; 16]),
            drawer_id: DocId::new([2; 32]),
            subject_id: subject,
            access: Access::Write,
            durable: true,
        };
        let value = serde_json::to_value(&request).expect("serialize");
        assert_eq!(
            value,
            serde_json::json!({
                "capability": CapId::from_bytes([1; 16]),
                "drawerId": DocId::new([2; 32]).to_string(),
                "subjectId": subject.to_string(),
                "access": "Write",
                "durable": true,
            })
        );
        assert_eq!(
            serde_json::from_value::<GrantDrawer>(value).expect("deserialize"),
            request
        );
    }
}
