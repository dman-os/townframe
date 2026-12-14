//! Async wasmCloud KV for the nodule linker only. Bucket reps are local to the fresh
//! HTTP store. A callback clones the capability before suspending, never the store borrow.
use super::HttpStore;
use super::types::bytes_of;
use super::types::bytes_val;
use super::types::option_string;
use super::types::string_option;
use crate::dynamic::Resources;
use crate::dynamic::{self};
use wasm_rt::kv::Error as KvError;
use wasm_rt::kv::Scope;
use wcmp::Accessor;
use wcmp::Component;
use wcmp::Error;
use wcmp::ExternType;
use wcmp::Linker;
use wcmp::ResourceDynamic;
use wcmp::Val;
use wcmp::ValField;

const TYPES: &str = "wasmcloud:keyvalue/types@0.2.0";
const STORE: &str = "wasmcloud:keyvalue/store@0.2.0";
const RESOURCES: Resources = Resources {
    names: &["bucket"],
    base: 32,
};

pub(super) fn define(
    linker: &mut Linker<HttpStore>,
    component: &Component,
    scope: Scope,
) -> Result<(), Error> {
    dynamic::define_resources(linker, component, RESOURCES, |_| {
        Box::new(|mut store, rep| {
            store.data_mut().buckets.remove(&rep);
            Ok(())
        })
    })?;
    for interface in [TYPES, STORE] {
        let mut instance = linker.instance(&dynamic::interface(interface));
        for item in dynamic::imported_items(component, interface).unwrap_or_default() {
            let ExternType::Function(ty) = &item.ty else {
                continue;
            };
            let operation = match (interface, item.name.as_str()) {
                (STORE, "open") => "open",
                (TYPES, "[method]bucket.get") => "get",
                (TYPES, "[method]bucket.set") => "set",
                (TYPES, "[method]bucket.delete") => "delete",
                (TYPES, "[method]bucket.exists") => "exists",
                (TYPES, "[method]bucket.list-keys") => "list",
                _ => return Err(crate::unsupported(interface, &item.name)),
            };
            let scope = scope.clone();
            instance.func_new_concurrent(
                item.name.clone(),
                RESOURCES.host_signature(component, ty),
                move |accessor: &Accessor<HttpStore>, args: Vec<Val>| {
                    let accessor = accessor.clone();
                    let scope = scope.clone();
                    async move {
                        let result = call(&accessor, &scope, operation, &args).await?;
                        Ok(vec![Val::Result(
                            result
                                .map(|v| v.map(Box::new))
                                .map_err(|v| Some(Box::new(v))),
                        )])
                    }
                },
            )?;
        }
    }
    Ok(())
}

fn variant(tag: &str) -> Val {
    Val::Variant {
        discriminant: tag.into(),
        payload: None,
    }
}
fn other(message: &str) -> Val {
    Val::Variant {
        discriminant: "other".into(),
        payload: Some(Box::new(Val::String(message.into()))),
    }
}
fn error(err: KvError) -> Val {
    match err {
        KvError::Denied => variant("access-denied"),
        KvError::Invalid => other("invalid KV argument"),
        KvError::Unavailable => other("local KV unavailable"),
    }
}
fn malformed() -> Error {
    Error::Internal {
        message: "invalid keyvalue call".into(),
    }
}

async fn call(
    accessor: &Accessor<HttpStore>,
    scope: &Scope,
    operation: &str,
    args: &[Val],
) -> Result<Result<Option<Val>, Val>, Error> {
    if let ("open", [Val::String(name)]) = (operation, args) {
        let bucket = match scope.open(name) {
            Ok(b) => b,
            Err(e) => return Ok(Err(error(e))),
        };
        let handle = accessor.with(|mut access| {
            let store = access.store();
            let rep = store.data_mut().http.rep();
            store.data_mut().buckets.insert(rep, bucket);
            ResourceDynamic::new_own(rep, RESOURCES.dynamic("bucket")).try_into_resource_any(store)
        })?;
        return Ok(Ok(Some(Val::Resource(handle))));
    }
    let [Val::Resource(handle), rest @ ..] = args else {
        return Err(malformed());
    };
    let bucket = accessor.with(|mut access| {
        let rep = handle.try_into_resource_dynamic(access.store())?.rep();
        access
            .data_mut()
            .buckets
            .get(&rep)
            .cloned()
            .ok_or_else(malformed)
    })?;
    Ok(match (operation, rest) {
        ("get", [Val::String(key)]) => bucket
            .get(key)
            .await
            .map(|bytes| Some(Val::Option(bytes.map(|b| Box::new(bytes_val(&b))))))
            .map_err(error),
        ("exists", [Val::String(key)]) => bucket
            .exists(key)
            .await
            .map(|b| Some(Val::Bool(b)))
            .map_err(error),
        ("delete", [Val::String(key)]) => bucket.delete(key).await.map(|()| None).map_err(error),
        ("set", [Val::String(key), value, Val::Option(options)]) => {
            let conditional = match options.as_deref() {
                None => false,
                Some(Val::Record(fields)) => {
                    let [ttl, absent] = fields.as_ref() else {
                        return Err(malformed());
                    };
                    if !matches!(ttl.value, Val::Option(None)) {
                        return Ok(Err(other("ttl-ms is not supported by this backend")));
                    }
                    let Val::Bool(absent) = absent.value else {
                        return Err(malformed());
                    };
                    absent
                }
                _ => return Err(malformed()),
            };
            match bucket
                .set(key, bytes_of(value).ok_or_else(malformed)?, conditional)
                .await
            {
                Ok(true) => Ok(None),
                Ok(false) => Err(variant("precondition-failed")),
                Err(e) => Err(error(e)),
            }
        }
        ("list", [prefix, cursor]) => {
            let prefix = string_option(prefix).ok_or_else(malformed)?;
            let Ok(cursor) = string_option(cursor)
                .ok_or_else(malformed)?
                .map(|s| s.parse())
                .transpose()
            else {
                return Ok(Err(variant("invalid-argument")));
            };
            bucket
                .list(cursor)
                .await
                .map(|(mut keys, next)| {
                    // Like wash, filter the bounded page, preserving its continuation even
                    // when none of the keys on this page match.
                    if let Some(prefix) = prefix {
                        keys.retain(|key| key.starts_with(&prefix));
                    }
                    Some(Val::Record(Box::new([
                        ValField {
                            name: "keys".into(),
                            value: Val::List(keys.into_iter().map(Val::String).collect()),
                        },
                        ValField {
                            name: "cursor".into(),
                            value: option_string(next.map(|n| n.to_string())),
                        },
                    ])))
                })
                .map_err(error)
        }
        _ => return Err(malformed()),
    })
}
