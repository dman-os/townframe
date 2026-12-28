//! Typed ingress. The host supplies the compiled definitions; this crate owns wire limits.
use clay_collection::LexRef;
use clay_host::CollectionContract;

use crate::capabilities::RowAttachment;
use crate::collections::CollectionLimits;
use crate::collections::CollectionValue;
use crate::collections::WriteFailure;
use crate::collections::check_body;

pub trait ValueValidator: Send + Sync {
    /// The tag operands still denote attachments. Do not validate a JSON lookalike instead.
    fn validate(
        &self,
        schema: &LexRef,
        body: &ciborium::Value,
        attachments: &[RowAttachment],
    ) -> Result<(), String>;
}

pub fn validate_row(
    validator: &dyn ValueValidator,
    contract: &CollectionContract,
    limits: CollectionLimits,
    key: &[u8],
    value: Option<&CollectionValue>,
) -> Result<(), WriteFailure> {
    if key.len() > limits.key_bytes {
        return Err(WriteFailure::KeyTooLarge);
    }
    if let Some(value) = value {
        if value.body.len() > limits.value_bytes {
            return Err(WriteFailure::ValueTooLarge);
        }
        if value.attachments.len() > limits.capabilities_per_value {
            return Err(WriteFailure::CapabilityLimit);
        }
    }
    validator
        .validate(&contract.key_schema, &check_body(key, 0)?, &[])
        .map_err(|_| WriteFailure::InvalidValue)?;
    if let Some(value) = value {
        let body = check_body(&value.body, value.attachments.len())?;
        validator
            .validate(&contract.value_schema, &body, &value.attachments)
            .map_err(|_| WriteFailure::InvalidValue)?;
    }
    Ok(())
}
