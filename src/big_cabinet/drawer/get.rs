//! GetDrawer: a drawer's layout and roster as this node sees them.

use super::*;

impl DrawerService {
    /// Relay suffices: ADR 019 lets a relay enumerate the roster. The access check comes before
    /// the record lookup so that an unauthorized caller cannot tell a drawer from any other doc.
    async fn get(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: GetDrawer,
    ) -> Result<DrawerView, DrawersError> {
        let core = &self.core;
        let caller = core
            .invocation(context, metadata, params.capability)
            .await?;
        let access = core
            .level(context, &caller.authority, &params.drawer_id)
            .await?
            .ok_or(DrawersError::Denied)?;
        let record = core
            .ensure_drawer(context, &params.drawer_id)
            .await?
            .ok_or_else(|| DrawersError::UnknownDrawer(params.drawer_id.clone()))?;
        let (record, descriptor) = core.rescan(context, &record).await?;
        // The doc and child rows are the datum-set worker's projection of the roster; this is
        // the drawer as its doc says now, so wait for the worker to catch up with it.
        let current = core.roster_receipt(context, &record.drawer_id).await?;
        core.settle_roster(&current).await?;
        let mut meta_docs = core.state.meta_docs_of(&record.drawer_id).await?;
        if access < Access::Read {
            meta_docs.remove(&MetaRoot::Sensitive);
        }
        Ok(DrawerView {
            docs: core.state.docs_of(&record.drawer_id).await?,
            children: core.state.children_of(&record.drawer_id).await?,
            meta_docs,
            drawer_id: record.drawer_id,
            layout: record.descriptor.layout.clone(),
            descriptor,
            access,
        })
    }
}

impl Handler<GetDrawer> for DrawerService {
    async fn call(
        &self,
        request: Envelope<GetDrawer>,
    ) -> Result<ResponseEnvelope<DrawerView>, DrawersError> {
        Ok(self
            .get(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_names_the_drawer() {
        let request = GetDrawer {
            capability: CapId::from_bytes([1; 16]),
            drawer_id: DocId::new([2; 32]),
        };
        let value = serde_json::to_value(&request).expect("serialize");
        assert_eq!(
            value,
            serde_json::json!({
                "capability": CapId::from_bytes([1; 16]),
                "drawerId": DocId::new([2; 32]).to_string(),
            })
        );
        assert_eq!(
            serde_json::from_value::<GetDrawer>(value).expect("deserialize"),
            request
        );
    }

    #[test]
    fn a_view_spells_entries_by_id() {
        let view = DrawerView {
            drawer_id: DocId::new([2; 32]),
            layout: Drawer::self_doc().layout,
            descriptor: Drawer::self_doc(),
            access: Access::Read,
            docs: BTreeMap::from([(DocId::new([3; 32]), Access::Read)]),
            children: BTreeMap::from([(DocId::new([4; 32]), Access::Write)]),
            meta_docs: BTreeMap::from([(
                big_cabinet_core::drawer::MetaRoot::Sensitive,
                BTreeMap::from([("notes/private".to_owned(), DocId::new([5; 32]))]),
            )]),
        };
        let value = serde_json::to_value(&view).expect("serialize");
        assert_eq!(
            value,
            serde_json::json!({
                "drawerId": DocId::new([2; 32]).to_string(),
                "layout": { "$type": "org.example.daybook.drawer.selfDoc", "empty": true },
                "descriptor": {
                    "layout": { "$type": "org.example.daybook.drawer.selfDoc", "empty": true },
                },
                "access": "Read",
                "docs": { DocId::new([3; 32]).to_string(): "Read" },
                "children": { DocId::new([4; 32]).to_string(): "Write" },
                "metaDocs": { "sensitive": { "notes/private": DocId::new([5; 32]).to_string() } },
            })
        );
        assert_eq!(
            serde_json::from_value::<DrawerView>(value).expect("deserialize"),
            view
        );
    }
}
