//! Wasm component execution host for `wflow`: bridges `wash-runtime` components speaking
//! `townframe:wflow/{host,bundle}` to [`wflow_core::replay::ReplayMachine`] and
//! [`wflow_driver::host::Host`].

pub(crate) mod binds_service {
    wash_runtime::wasmtime::component::bindgen!({
        world: "service",
        path: "../wash_plugin_wflow/wit",
        imports: { default: async | trappable | tracing },
        exports: { default: async | trappable | tracing },
    });
}

mod attempt;
mod plugin;
mod wit_conv;

pub use attempt::WasmSession;
pub use plugin::WflowPlugin;
