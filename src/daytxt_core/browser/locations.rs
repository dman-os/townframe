//! Which trusted panel shows an address. The address says what to show; it neither grants access to
//! it nor names the panel, and the panel's own reads are checked by the node as any other.
use std::rc::Rc;

use clay_mdk::Row;
use daytxt_views::location::Location;
use micro_shell::locations::Locations;
use micro_shell::locations::Resolver;
use micro_shell_manifest::Panel;

use super::themes;
use crate::CompositionRuntime;
use crate::tools;

struct Router(CompositionRuntime);

pub(crate) fn locations(runtime: CompositionRuntime) -> Locations {
    Locations(Rc::new(Router(runtime)))
}

impl Resolver for Router {
    fn address(&self, panel: &str) -> Option<String> {
        self.0.tools.address(panel)
    }

    fn resolve(&self, address: &str, panels: &[Row<String, Panel>]) -> Result<String, String> {
        let contract = match Location::from_fragment(address).map_err(|e| e.to_string())? {
            Location::Tool(tool) => tool.contract,
            Location::Datum(datum)
                if themes::is_theme(datum.subject.location().reference().key()) =>
            {
                tools::THEMES.to_owned()
            }
            // Any other datum is for the generic document panel, which finds an opener for its
            // kind or reports that nothing here can show it.
            Location::Datum(_) => tools::DOCUMENT.to_owned(),
            _ => return Err("Nothing on this device can show this address yet.".into()),
        };
        let key = self.0.tools.resolve(&contract, panels)?;
        let id = self
            .0
            .tools
            .provider(&contract)
            .expect("resolution verified a provider");
        if !self.0.is_enabled(&id) {
            return Err("This tool is disabled. Enable it in Settings.".into());
        }
        Ok(key)
    }
}
