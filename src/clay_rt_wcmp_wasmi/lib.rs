pub use clay_rt_wcmp::ActivationError;
pub use clay_rt_wcmp::WcmpRuntime;
use wcmp::Engine;

/// A Wasmi-backed engine. A composition root makes one and hands clones of it to every package and to
/// `wasm_rt_wcmp::runtime`, so micros and nodules run on the same engine.
pub fn engine() -> Result<Engine, String> {
    Engine::with_backend(wcmp_wasm_core_wasmi::Wasmi::new()).map_err(|error| error.to_string())
}

pub struct WcmpPackage(clay_rt_wcmp::WcmpPackage);

impl WcmpPackage {
    pub async fn load(engine: &Engine, bytes: &[u8]) -> Result<Self, String> {
        clay_rt_wcmp::WcmpPackage::load(engine.clone(), bytes)
            .await
            .map(Self)
    }

    /// Load a component artifact prepared by `x/check-daytxt.ts`, named by the environment
    /// variable `DAYTXT_<name>_COMPONENT` (uppercased, `-` → `_`; e.g. `sleeper` →
    /// `DAYTXT_SLEEPER_COMPONENT`). Test and fixture code only: compositions that ship a package
    /// embed or fetch it themselves.
    pub async fn from_env(engine: &Engine, name: &str) -> Result<Self, String> {
        let variable = format!(
            "DAYTXT_{}_COMPONENT",
            name.to_uppercase().replace('-', "_")
        );
        let path = std::env::var(&variable).map_err(|_| {
            format!(
                "{variable} must name a prepared {name} component; run deno run --allow-all x/check-daytxt.ts --prepare-only and export the printed path"
            )
        })?;
        let path = std::path::PathBuf::from(path);
        if !path.is_absolute() {
            return Err(format!(
                "{variable} must be an absolute path: {}",
                path.display()
            ));
        }
        let bytes = std::fs::read(&path)
            .map_err(|error| format!("cannot read {variable} at {}: {error}", path.display()))?;
        Self::load(engine, &bytes).await
    }

    pub fn as_shared(&self) -> &clay_rt_wcmp::WcmpPackage {
        &self.0
    }
}

#[cfg(test)]
mod documents_tests;
#[cfg(test)]
mod http_tests;
#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod tests;
