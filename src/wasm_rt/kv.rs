//! Private keyvalue bindings for the nodule HTTP world.

use crate::LoadError;
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The only names a component can open. Each handle already incorporates the cartridge
/// identity and its access mode; neither is an argument to a guest operation.
#[derive(Clone)]
pub struct Scope(pub Arc<BTreeMap<String, Arc<dyn Bucket>>>);

impl Scope {
    pub fn open(&self, name: &str) -> Result<Arc<dyn Bucket>, Error> {
        self.0.get(name).cloned().ok_or(Error::Denied)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Denied,
    Invalid,
    Unavailable,
}

#[async_trait]
pub trait Bucket: Send + Sync {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, Error>;
    /// Returns false only when the atomic if-absent condition failed.
    async fn set(&self, key: &str, value: Vec<u8>, if_absent: bool) -> Result<bool, Error>;
    async fn exists(&self, key: &str) -> Result<bool, Error>;
    async fn delete(&self, key: &str) -> Result<(), Error>;
    async fn list(&self, cursor: Option<u64>) -> Result<(Vec<String>, Option<u64>), Error>;
}
use wasmparser::ComponentTypeRef;
use wasmparser::Parser;
use wasmparser::Payload;

/// Check the actual outer world, even for cartridges not built by our authoring tools.
/// Inner adapters' imports are satisfied by the component, not by this host.
pub fn validate_world(bytes: &[u8], bound: bool) -> Result<(), LoadError> {
    let invalid = |error: wasmparser::BinaryReaderError| LoadError::Failed(error.to_string());
    let is_kv =
        |name: &str| name.starts_with("wasmcloud:keyvalue/") || name.starts_with("wasi:keyvalue/");
    let mut depth = 0usize;
    let mut types = false;
    let mut store = false;
    for payload in Parser::new(0).parse_all(bytes) {
        match payload.map_err(invalid)? {
            Payload::ComponentSection { .. } | Payload::ModuleSection { .. } => depth += 1,
            Payload::End(_) if depth != 0 => depth -= 1,
            Payload::ComponentImportSection(imports) if depth == 0 => {
                for import in imports {
                    let import = import.map_err(invalid)?;
                    let name = import.name.full_name();
                    if !is_kv(&name) && !import.name.implements.is_some_and(is_kv) {
                        continue;
                    }
                    if import.name.implements.is_none()
                        && matches!(import.ty, ComponentTypeRef::Instance(_))
                    {
                        match name.as_ref() {
                            "wasmcloud:keyvalue/store@0.2.0" if !store => {
                                store = true;
                                continue;
                            }
                            "wasmcloud:keyvalue/types@0.2.0" if !types => {
                                types = true;
                                continue;
                            }
                            _ => {}
                        }
                    }
                    return Err(LoadError::Failed(format!("unsupported KV import `{name}`")));
                }
            }
            _ => {}
        }
    }
    if types != bound || store != bound {
        return Err(LoadError::Failed("KV imports must match component bucket access (wasmcloud:keyvalue types + store @0.2.0)".into()));
    }
    Ok(())
}

#[test]
fn local_kv_requires_exactly_the_root_instance_pair() {
    let types = r#"(import "wasmcloud:keyvalue/types@0.2.0" (instance))"#;
    let store = r#"(import "wasmcloud:keyvalue/store@0.2.0" (instance))"#;
    let check = |imports: &str, bound| {
        validate_world(
            &wat::parse_str(format!("(component {imports})")).unwrap(),
            bound,
        )
    };
    let both = format!("{types}{store}");
    check(&both, true).unwrap();
    check(&format!("(component {both})"), false).unwrap();
    assert!(check(&both, false).is_err());
    for bad in [
        String::new(),
        types.into(),
        store.into(),
        both.replace("0.2.0", "0.3.0"),
        format!("{both}(import \"wasmcloud:keyvalue/batch@0.2.0\" (instance))"),
        format!("(component {both})"),
    ] {
        assert!(check(&bad, true).is_err(), "{bad}");
    }
}
