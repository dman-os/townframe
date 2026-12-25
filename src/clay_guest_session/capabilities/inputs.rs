use super::*;
use crate::collections::WriteFailure;
use crate::collections::check_body;
use crate::values::ValueValidator;

/// Admission metadata only, never used to select or activate a provider.
pub struct InputContracts {
    pub validator: Arc<dyn ValueValidator>,
    pub endpoints: BTreeMap<MicroId, BTreeMap<String, DeclaredPublication>>,
}

impl InputContracts {
    fn declaration(
        &self,
        endpoint: &PublicationEndpoint,
    ) -> Result<&DeclaredPublication, CapabilityFailure> {
        let declaration = self
            .endpoints
            .get(&endpoint.micro)
            .and_then(|entries| entries.get(&endpoint.publication))
            .ok_or(CapabilityFailure::Unavailable)?;
        if endpoint.contract != declaration.contract {
            return Err(CapabilityFailure::ContractMismatch);
        }
        Ok(declaration)
    }
}

const MAX_BYTES: usize = 65536;
const MAX_LINKS: usize = 16;

impl CapabilitySession {
    /// Mint all the child's references before inserting any into an engine table. An error
    /// drops the temporary vector and releases every permit acquired so far.
    pub fn mint_inputs(
        &self,
        value: &CollectionValue,
    ) -> Result<Vec<CapabilityRef>, clay_surface::PresentationError> {
        use clay_surface::PresentationError;
        if value.attachments.len() > MAX_LINKS || value.body.len() > MAX_BYTES {
            return Err(PresentationError::Unsupported("input quota".into()));
        }
        self.state
            .check_links(value)
            .map_err(|_| PresentationError::Revoked)?;
        value
            .attachments
            .iter()
            .map(|attachment| {
                self.mint_attachment(attachment)
                    .map_err(|error| match error {
                        CapabilityFailure::LimitExceeded => {
                            PresentationError::Unsupported("input handle quota".into())
                        }
                        _ => PresentationError::Revoked,
                    })
            })
            .collect()
    }

    pub fn attach_inputs(&self, inputs: Arc<InputContracts>) {
        assert!(
            self.state.inputs.set(inputs).is_ok(),
            "input contracts are attached once"
        );
    }

    /// Check ownership while we still have each recipient-local handle. No handle moves or
    /// additional reference permits are needed until delivery into the child's session.
    pub fn prop_input(
        &self,
        body: Vec<u8>,
        links: &[&CapabilityRef],
    ) -> Result<CollectionValue, CapabilityFailure> {
        self.state.check()?;
        if body.len() > MAX_BYTES || links.len() > MAX_LINKS {
            return Err(CapabilityFailure::LimitExceeded);
        }
        let attachments = links
            .iter()
            .map(|link| {
                if !self.same_recipient(link) {
                    return Err(CapabilityFailure::InvalidProps("foreign capability"));
                }
                Ok(link.attachment())
            })
            .collect::<Result<_, _>>()?;
        Ok(CollectionValue { body, attachments })
    }
}

impl SessionState {
    pub(super) fn check_links(&self, value: &CollectionValue) -> Result<(), CapabilityFailure> {
        // The view may still be live when one of its inputs expires, including while
        // activation is pending. The supplier can correct the input without a status tick.
        for attachment in &value.attachments {
            match attachment {
                RowAttachment::Bound(publication) => {
                    publication
                        .inner
                        .live(&self.instance)
                        .map_err(|_| CapabilityFailure::InvalidProps("revoked input capability"))?;
                }
                RowAttachment::Endpoint(endpoint) => {
                    self.inputs
                        .get()
                        .ok_or(CapabilityFailure::Unavailable)?
                        .declaration(endpoint)
                        .map_err(|_| CapabilityFailure::InvalidProps("invalid input endpoint"))?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_input(
        &self,
        schema: Option<&LexRef>,
        value: Option<&CollectionValue>,
    ) -> Result<(), CapabilityFailure> {
        let (schema, value) = match (schema, value) {
            (None, None) => return Ok(()),
            (Some(schema), Some(value)) => (schema, value),
            (Some(_), None) => return Err(CapabilityFailure::InvalidProps("input required")),
            (None, Some(_)) => return Err(CapabilityFailure::InvalidProps("unexpected input")),
        };
        if value.body.len() > MAX_BYTES || value.attachments.len() > MAX_LINKS {
            return Err(CapabilityFailure::LimitExceeded);
        }
        let body =
            check_body(&value.body, value.attachments.len()).map_err(|error| match error {
                WriteFailure::InvalidAttachment => {
                    CapabilityFailure::InvalidProps("invalid attachment coverage")
                }
                _ => CapabilityFailure::InvalidProps("invalid CBOR"),
            })?;
        self.check_links(value)?;
        self.inputs
            .get()
            .ok_or(CapabilityFailure::Unavailable)?
            .validator
            .validate(schema, &body, &value.attachments)
            .map_err(|_| CapabilityFailure::InvalidProps("input violates view schema"))
    }
}

impl CapabilityRef {
    pub fn prop_input(
        &self,
        body: Vec<u8>,
        links: &[&CapabilityRef],
    ) -> Result<CollectionValue, CapabilityFailure> {
        CapabilitySession {
            state: Arc::clone(&self.0.recipient),
        }
        .prop_input(body, links)
    }

    pub(super) fn input_schema(&self) -> Result<Option<&LexRef>, CapabilityFailure> {
        self.0.recipient.check()?;
        match &self.0.target {
            Target::Bound(publication) if publication.kind() == PublicationKind::Presentation => {
                publication.inner.live(&self.0.recipient.instance)?;
                Ok(publication.inner.props_schema.as_ref())
            }
            Target::Lazy(endpoint, _) if endpoint.contract == Contract::Presentation => {
                // Bare transports do not publish parameterized views. Composition banks always
                // have the installed declarations, including for dormant providers.
                let Some(inputs) = self.0.recipient.inputs.get() else {
                    return Ok(None);
                };
                Ok(inputs.declaration(endpoint)?.props_schema.as_ref())
            }
            _ => Err(CapabilityFailure::ContractMismatch),
        }
    }
}

pub(super) struct InputFeed {
    pub(super) reader: PropsFeed,
    writer: watch::Sender<(u64, PropsSnapshot)>,
}

impl InputFeed {
    pub(super) fn new(value: CollectionValue) -> Self {
        let (reader, writer) = PropsFeed::new(PropsSnapshot::new(value));
        Self { reader, writer }
    }
}

impl PresentationComponent {
    pub fn prop_input(
        &self,
        body: Vec<u8>,
        links: &[&CapabilityRef],
    ) -> Result<CollectionValue, CapabilityFailure> {
        CapabilitySession {
            state: Arc::clone(&self.recipient),
        }
        .prop_input(body, links)
    }

    pub fn props(&self) -> Option<PropsFeed> {
        self.feed.as_ref().map(|feed| feed.reader.clone())
    }

    pub fn set_props(&self, next: CollectionValue) -> Result<(), CapabilityFailure> {
        self.recipient.check()?;
        self.publication.inner.live(&self.recipient.instance)?;
        let feed = self
            .feed
            .as_ref()
            .ok_or(CapabilityFailure::InvalidProps("unexpected input"))?;
        self.recipient
            .validate_input(self.publication.inner.props_schema.as_ref(), Some(&next))?;
        // No call into the child's store here. Each mount observes the latest snapshot on
        // its own render turn; a changed capability identity counts even with equal CBOR.
        feed.writer.send_if_modified(|(revision, current)| {
            if current.payload::<CollectionValue>() == &next {
                return false;
            }
            *revision = revision.checked_add(1).expect("props revision exhausted");
            *current = PropsSnapshot::new(next);
            true
        });
        Ok(())
    }
}
