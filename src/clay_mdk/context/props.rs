use std::rc::Rc;

use serde::Serialize;

use super::Capability;
use super::CapabilityInner;
use super::Error;
use super::PresentationComponent;
use super::PresentationInner;

/// An immutable input. The body contains link indices, not the authority they refer to.
#[derive(Clone, PartialEq)]
pub struct PropValue(Rc<Encoded>);

#[derive(PartialEq)]
struct Encoded {
    body: Vec<u8>,
    links: Vec<Capability>,
}

impl PropValue {
    pub fn encode<P: Serialize>(value: &P, links: Vec<Capability>) -> Result<Self, Error> {
        let mut body = Vec::new();
        ciborium::into_writer(value, &mut body)
            .map_err(|error| Error::InvalidValue(error.to_string()))?;
        if body.len() > 65536 || links.len() > 16 {
            return Err(Error::Limit);
        }
        Ok(Self(Rc::new(Encoded { body, links })))
    }

    #[cfg(feature = "guest")]
    fn guest(&self) -> Result<crate::capability_bank::PropInput<'_>, Error> {
        let capabilities = self
            .0
            .links
            .iter()
            .map(|link| match &link.0 {
                CapabilityInner::Guest(reference) => Ok(reference.as_ref()),
                #[cfg(feature = "in_process")]
                _ => Err(Error::Denied),
            })
            .collect::<Result<Vec<_>, Error>>()?;
        Ok(crate::capability_bank::PropInput {
            body: self.0.body.clone(),
            capabilities,
        })
    }

    #[cfg(feature = "in_process")]
    fn native(&self) -> Result<Vec<&clay_guest_session::capabilities::CapabilityRef>, Error> {
        self.0
            .links
            .iter()
            .map(|link| match &link.0 {
                CapabilityInner::InProcess(reference) => Ok(reference),
                #[cfg(feature = "guest")]
                _ => Err(Error::Denied),
            })
            .collect()
    }
}

impl Capability {
    /// Validate the initial input before demanding the provider. Each redemption gets its
    /// own input stream, and keeps the provider active for the lifetime of the proxy.
    pub async fn redeem_presentation(
        &self,
        initial: Option<&PropValue>,
    ) -> Result<PresentationComponent, Error> {
        Ok(PresentationComponent(match &self.0 {
            #[cfg(feature = "in_process")]
            CapabilityInner::InProcess(reference) => {
                let input = match initial {
                    Some(value) => {
                        Some(reference.prop_input(value.0.body.clone(), &value.native()?)?)
                    }
                    None => None,
                };
                PresentationInner::InProcess(reference.redeem_presentation(input).await?)
            }
            #[cfg(feature = "guest")]
            CapabilityInner::Guest(reference) => {
                let input = initial.map(PropValue::guest).transpose()?;
                PresentationInner::Guest(Rc::new(reference.redeem_presentation(input).await?))
            }
        }))
    }
}

impl PresentationComponent {
    /// Acceptance only: delivery happens on a later renderer turn, not in the caller's store.
    pub fn set_props(&self, value: &PropValue) -> Result<(), Error> {
        match &self.0 {
            #[cfg(feature = "in_process")]
            PresentationInner::InProcess(proxy) => {
                let input = proxy.prop_input(value.0.body.clone(), &value.native()?)?;
                proxy.set_props(input)?;
            }
            #[cfg(feature = "guest")]
            PresentationInner::Guest(proxy) => proxy.set_props(&value.guest()?)?,
        }
        Ok(())
    }
}
