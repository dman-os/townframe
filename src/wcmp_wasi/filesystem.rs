// Adapted from `wcmp-demo`'s `http_types` (see `dynamic.rs`).
// Copyright 2026 The Dialog DB Project
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! `wasi:filesystem` for a guest with no filesystem: `preopens` answers no directories, so
//! rustc's wasip3 `std` finds nothing to open, and every function of `types` answers an
//! error when it is called.
//!
//! A guest built for wasip3 imports the interface whether or not it opens a file, so it has to
//! link. A host that wants to give a guest a working directory replaces this with a real
//! implementation; none exists on the polyfill yet.

use wcmp::Component;
use wcmp::Error;
use wcmp::ExternType;
use wcmp::HostCall;
use wcmp::Linker;
use wcmp::Val;

use super::dynamic;
use super::dynamic::Resources;
use super::unsupported;

const TYPES: &str = "wasi:filesystem/types@0.3.0";
const PREOPENS: &str = "wasi:filesystem/preopens@0.3.0";

const RESOURCES: Resources = Resources {
    names: &["descriptor"],
    base: 16,
};

/// Define the filesystem interfaces `component` imports. A component that imports neither
/// leaves the linker as it was.
pub(super) fn define<T: 'static>(
    linker: &mut Linker<T>,
    component: &Component,
) -> Result<(), Error> {
    if let Some(items) = dynamic::imported_items(component, TYPES) {
        dynamic::define_resources(linker, component, RESOURCES, |_| Box::new(|_, _| Ok(())))?;
        for item in items {
            let ExternType::Function(ty) = &item.ty else {
                continue;
            };
            let name = item.name.clone();
            let ty = RESOURCES.host_signature(component, ty);
            let mut types = linker.instance(&dynamic::interface(TYPES));
            if ty.async_ {
                types.func_new_concurrent(
                    name.clone(),
                    ty,
                    move |_accessor: &wcmp::Accessor<T>, _args: Vec<Val>| {
                        let error = unsupported(TYPES, &name);
                        async move { Err::<Vec<Val>, _>(error) }
                    },
                )?;
            } else {
                types.func_new(
                    name.clone(),
                    ty,
                    move |_call: HostCall<'_, T>, _args, _results| Err(unsupported(TYPES, &name)),
                )?;
            }
        }
    }
    if let Some(items) = dynamic::imported_items(component, PREOPENS) {
        for item in items {
            let ExternType::Function(ty) = &item.ty else {
                continue;
            };
            let name = item.name.clone();
            let ty = RESOURCES.host_signature(component, ty);
            linker.instance(&dynamic::interface(PREOPENS)).func_new(
                name.clone(),
                ty,
                move |_call: HostCall<'_, T>, _args, results| match name.as_str() {
                    // `list<tuple<descriptor, string>>`: no directory is preopened.
                    "get-directories" => {
                        results[0] = Val::List(Vec::new().into());
                        Ok(())
                    }
                    other => Err(unsupported(PREOPENS, other)),
                },
            )?;
        }
    }
    Ok(())
}
