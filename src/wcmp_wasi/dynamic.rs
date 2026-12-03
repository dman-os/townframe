// Adapted from `wcmp-demo`'s `http_types` (rust/wcmp-demo/src/http_types/mod.rs in
// https://github.com/dman-os/wasm-component-model-polyfill).
// Copyright 2026 The Dialog DB Project
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Host definitions whose function types come from the component that imports them.
//!
//! `wasi:http` and `wasi:filesystem` types carry large variants (`error-code`) and resources
//! the host has to name. Restating them in Rust would duplicate the WIT, so the host reads each
//! function's type from the importing component and defines the function with that type, after
//! replacing every resource type the component declares with the identity the host registered
//! for it ([`Resources`]).

use std::collections::HashMap;

use wcmp::Component;
use wcmp::Error;
use wcmp::ExternType;
use wcmp::FixedLengthListType;
use wcmp::FunctionParameter;
use wcmp::FunctionType;
use wcmp::FutureType;
use wcmp::InterfaceIdentifier;
use wcmp::ListType;
use wcmp::MapType;
use wcmp::OptionType;
use wcmp::RecordField;
use wcmp::RecordType;
use wcmp::ResourceType;
use wcmp::ResultType;
use wcmp::StreamType;
use wcmp::TupleType;
use wcmp::ValueType;
use wcmp::VariantCase;
use wcmp::VariantType;

/// The resources of one WASI package that the host defines, named as the WIT names them. The
/// host's identity for the `n`th name is the dynamic host resource type `base + n`, so
/// packages pick disjoint bases.
#[derive(Clone, Copy)]
pub(crate) struct Resources {
    pub(crate) names: &'static [&'static str],
    pub(crate) base: u32,
}

impl Resources {
    /// The dynamic resource type of the resource `name`.
    ///
    /// # Panics
    ///
    /// When `name` is not one of [`Self::names`].
    pub(crate) fn dynamic(&self, name: &str) -> u32 {
        let index = self
            .names
            .iter()
            .position(|resource| *resource == name)
            .unwrap_or_else(|| panic!("`{name}` is not one of {:?}", self.names));
        self.base + u32::try_from(index).expect("the list is short")
    }

    pub(crate) fn identity(&self, name: &str) -> ResourceType {
        ResourceType::host_dynamic(self.dynamic(name))
    }

    /// The identity the host registers for each resource type `component` declares in an
    /// interface it imports, by the type's identity in the component.
    fn identities(&self, component: &Component) -> HashMap<ResourceType, ResourceType> {
        let mut identities = HashMap::new();
        for import in &component.imports {
            let ExternType::Instance(instance) = &import.ty else {
                continue;
            };
            for item in &instance.items {
                let (ExternType::Resource(declared) | ExternType::ResourceEquals(declared)) =
                    &item.ty
                else {
                    continue;
                };
                if self.names.contains(&item.name.as_str()) {
                    identities.insert(*declared, self.identity(&item.name));
                }
            }
        }
        identities
    }

    /// The type the host defines a function of `component` with, whose declared type is `ty`.
    pub(crate) fn host_signature(&self, component: &Component, ty: &FunctionType) -> FunctionType {
        host_function_type(&self.identities(component), ty)
    }
}

/// The items of the interface `name` that `component` imports, if it imports it.
pub(crate) fn imported_items<'c>(
    component: &'c Component,
    name: &str,
) -> Option<&'c [wcmp::InstanceItem]> {
    component.imports.iter().find_map(|import| {
        match (&import.ty, import.name.to_string() == name) {
            (ExternType::Instance(instance), true) => Some(&instance.items[..]),
            _ => None,
        }
    })
}

pub(crate) fn interface(name: &str) -> InterfaceIdentifier {
    name.parse()
        .unwrap_or_else(|error| panic!("`{name}` is not an interface: {error}"))
}

/// Register every resource of `resources` that `component` declares in the interface `name`
/// (or in any other interface of its package, which names the same resource type), each with
/// `destructor`.
pub(crate) fn define_resources<T: 'static>(
    linker: &mut wcmp::Linker<T>,
    component: &Component,
    resources: Resources,
    destructor: impl Fn(&'static str) -> Destructor<T>,
) -> Result<(), Error> {
    for import in &component.imports {
        let ExternType::Instance(instance) = &import.ty else {
            continue;
        };
        let Ok(identifier) = import.name.to_string().parse::<InterfaceIdentifier>() else {
            continue;
        };
        for item in &instance.items {
            let (ExternType::Resource(_) | ExternType::ResourceEquals(_)) = &item.ty else {
                continue;
            };
            if let Some(name) = resources.names.iter().find(|name| **name == item.name) {
                linker.instance(&identifier).resource(
                    item.name.clone(),
                    resources.identity(name),
                    destructor(name),
                )?;
            }
        }
    }
    Ok(())
}

pub(crate) type Destructor<T> =
    Box<dyn for<'c> Fn(wcmp::StoreContext<'c, T>, u32) -> Result<(), Error> + Send + Sync>;

fn host_function_type(
    identities: &HashMap<ResourceType, ResourceType>,
    ty: &FunctionType,
) -> FunctionType {
    FunctionType {
        parameters: ty
            .parameters
            .iter()
            .map(|parameter| FunctionParameter {
                name: parameter.name.clone(),
                ty: host_value_type(identities, &parameter.ty),
            })
            .collect(),
        result: ty
            .result
            .as_ref()
            .map(|result| host_value_type(identities, result)),
        async_: ty.async_,
    }
}

fn host_value_type(identities: &HashMap<ResourceType, ResourceType>, ty: &ValueType) -> ValueType {
    let inner = |ty: &ValueType| host_value_type(identities, ty);
    let resource = |declared: &ResourceType| identities.get(declared).copied().unwrap_or(*declared);
    match ty {
        ValueType::Own(declared) => ValueType::Own(resource(declared)),
        ValueType::Borrow(declared) => ValueType::Borrow(resource(declared)),
        ValueType::Record(record) => ValueType::Record(RecordType::new(
            record
                .fields()
                .iter()
                .map(|field| RecordField::new(field.name(), inner(field.ty()))),
        )),
        ValueType::Variant(variant) => ValueType::Variant(VariantType::new(
            variant
                .cases()
                .iter()
                .map(|case| VariantCase::new(case.name(), case.payload().map(inner))),
        )),
        ValueType::List(list) => ValueType::List(ListType::new(inner(list.element()))),
        ValueType::Map(map) => ValueType::Map(MapType::new(inner(map.key()), inner(map.value()))),
        ValueType::FixedLengthList(list) => ValueType::FixedLengthList(FixedLengthListType::new(
            inner(list.element()),
            list.length(),
        )),
        ValueType::Option(option) => ValueType::Option(OptionType::new(inner(option.payload()))),
        ValueType::Result(result) => ValueType::Result(ResultType::new(
            result.ok().map(inner),
            result.err().map(inner),
        )),
        ValueType::Tuple(tuple) => {
            ValueType::Tuple(TupleType::new(tuple.elements().iter().map(inner)))
        }
        ValueType::Stream(stream) => {
            ValueType::Stream(StreamType::new(stream.payload().map(inner)))
        }
        ValueType::Future(future) => {
            ValueType::Future(FutureType::new(future.payload().map(inner)))
        }
        other => other.clone(),
    }
}
