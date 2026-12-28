# Public API of `method_lexicon`

Written by `cargo x guardrails api --package method_lexicon --bless`.

External crates in signatures: `serde_json`.

## method_lexicon

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredBody {
    pub encoding: method_core::Encoding,
    pub mime: Option<String>,
}

pub struct MethodContract { /* private fields */ }
impl MethodContract {
    pub fn compile(
        file: &Value,
        carried: &[&Value],
    ) -> Result<Self, LexiconAdmissionError>;
    pub fn kind(&self) -> OperationKind;
    pub fn coerce_query(
        &self,
        query: &[(&str, &str)],
    ) -> Result<Map<String, Value>, Vec<ParameterError>>;
    pub fn check_request(&self, input: &Value) -> Result<(), Vec<String>>;
    pub fn check_output(&self, output: &Value) -> Result<(), Vec<String>>;
}

#[derive(Debug, thiserror::Error)]
pub enum MethodLexiconError {
    Projection { nsid: &'static str, part: &'static str, reason: String },
    NotAnObject { nsid: &'static str, part: &'static str, what: &'static str },
    NotFlat { nsid: &'static str, name: String },
    ErrorNotAnEnum { nsid: &'static str },
    Frame { nsid: &'static str, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct ParameterError {
    pub name: String,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Position {
    Input,
    Output,
    Message,
    Parameters,
}

pub fn body_encodings(file: &Value) -> (DeclaredBody, DeclaredBody);
pub fn builtin_contracts(owner: &str) -> Vec<Contract>;
pub fn builtin_method(nsid: &str) -> Option<method_core::XrpcMethod>;
pub fn builtin_methods() -> impl Iterator<Item = (&'static str, Assemble)>;
pub fn coerce_parameters(
    parameters: &Value,
    query: &[(&str, &str)],
) -> Result<Map<String, Value>, Vec<ParameterError>>;
pub fn contract<M: MethodSchema>() -> Contract;
pub fn lexicon<M: MethodSchema>() -> Result<Value, MethodLexiconError>;
pub fn position_validator(
    file: &Value,
    carried: &[&Value],
    position: Position,
) -> Result<Option<PositionValidator>, LexiconAdmissionError>;
pub fn privileged_methods() -> std::collections::BTreeSet<String>;
```
