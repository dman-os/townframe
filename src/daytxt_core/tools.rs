//! Local no-subject launch contracts. Bind against the admitted catalog, not the projected
//! winner: a panel key is a registration id, not evidence of who supplied its content.
use crate::InstalledMicro;
use clay_mdk::Access;
use clay_mdk::Endpoint;
use clay_mdk::Link;
use clay_mdk::MicroId;
use clay_mdk::Row;
use micro_shell_manifest::Panel;
use micro_shell_manifest::Socket;
use serde::Deserialize;
use std::rc::Rc;

#[derive(Clone)]
pub(crate) struct Tools(Rc<[Tool]>);

struct Tool {
    label: &'static str,
    contract: &'static str,
    publication: &'static str,
    provider: Result<Provider, &'static str>,
}

struct Provider {
    id: MicroId,
    content: Link,
    details: Option<(Link, String)>,
}

impl Tools {
    pub(crate) fn new(installed: &[InstalledMicro]) -> Self {
        // Each of these local packages registers its main shell panel under its plug name.
        // Slides contributes to Layout, not to the shell's List socket.
        let bind = |label, contract, name, publication| Tool {
            label,
            contract,
            publication,
            provider: bind_panel(installed, name, publication),
        };
        Self(Rc::new([
            bind(
                "Settings",
                "org.example.dayframe.settings.open.v1",
                micro_settings_manifest::ID,
                micro_settings_manifest::LIST,
            ),
            bind(
                "Theme Lab",
                "org.example.dayframe.themelab.editor.v1",
                "dayframe.theme-lab",
                "view",
            ),
            bind(
                "Cabinet",
                "org.example.dayframe.cabinet.open.v1",
                crate::browser::ID,
                "list",
            ),
        ]))
    }

    /// Offers survive disablement; availability is checked anew on each visit.
    pub(crate) fn offers(&self) -> Vec<(String, String)> {
        self.0
            .iter()
            .filter(|tool| tool.provider.is_ok())
            .map(|tool| (tool.label.to_owned(), tool.contract.to_owned()))
            .collect()
    }

    pub(crate) fn provider(&self, contract: &str) -> Option<MicroId> {
        let tool = self.0.iter().find(|tool| tool.contract == contract)?;
        Some(tool.provider.as_ref().ok()?.id.clone())
    }

    pub(crate) fn resolve(
        &self,
        contract: &str,
        rows: &[Row<String, Panel>],
    ) -> Result<String, String> {
        let tool = self
            .0
            .iter()
            .find(|tool| tool.contract == contract)
            .ok_or("This tool is not supported here.")?;
        let Provider {
            id,
            content,
            details,
        } = tool
            .provider
            .as_ref()
            .map_err(|reason| format!("{}: {reason}", tool.label))?;
        let mut matching = rows.iter().filter(|row| row.key == id.name());
        let row = matching
            .next()
            .ok_or_else(|| format!("The {} panel is unavailable.", tool.label))?;
        if matching.next().is_some() {
            return Err(format!("The {} panel is ambiguous.", tool.label));
        }
        if !row.value.sockets.contains(&Socket::List) || row.value.content != *content {
            return Err(format!("The {} panel is incompatible.", tool.label));
        }
        let link = row
            .links
            .get(content.index())
            .filter(|link| link.targets_presentation(id, tool.publication))
            .ok_or_else(|| {
                format!(
                    "The {} panel does not link to its trusted provider.",
                    tool.label
                )
            })?;
        if let Some(reason) = link.status().blocked_reason() {
            return Err(format!("Cannot open {}: {reason}.", tool.label));
        }
        // The details slot consumes the private row selected on this list. Verify
        // its actual lazy destination as well, before either slot can mount.
        match (details, row.value.details) {
            (None, None) => {}
            (Some((expected, endpoint)), Some(actual))
                if *expected == actual
                    && row
                        .links
                        .get(actual.index())
                        .is_some_and(|link| link.targets_presentation(id, endpoint)) => {}
            _ => {
                return Err(format!(
                    "The {} details provider is incompatible.",
                    tool.label
                ));
            }
        }
        Ok(row.key.clone())
    }
}

fn bind_panel(
    installed: &[InstalledMicro],
    name: &str,
    publication: &str,
) -> Result<Provider, &'static str> {
    const INCOMPATIBLE: &str = "The installed provider is incompatible.";
    const AMBIGUOUS: &str = "The installed panel is ambiguous.";
    let id = MicroId::local(name);
    let mut candidates = installed.iter().filter(|micro| micro.id == id);
    let micro = candidates
        .next()
        .ok_or("No trusted provider is installed.")?;
    if candidates.next().is_some() {
        return Err(AMBIGUOUS);
    }
    let manifest = &micro.sidecar.manifest;
    if micro.sidecar.id != name
        || !matches!(
            manifest.endpoints.get(publication),
            Some(Endpoint::View { props: None, .. })
        )
    {
        return Err(INCOMPATIBLE);
    }
    let mut panels = manifest.contributions.iter().filter(|row| {
        row.key == name
            && manifest.collection_requests.iter().any(|request| {
                request.binding == row.binding
                    && request.access == Some(Access::Write)
                    && request.contract.as_str() == micro_shell_manifest::PANELS
            })
    });
    let row = panels.next().ok_or(INCOMPATIBLE)?;
    if panels.next().is_some() {
        return Err(AMBIGUOUS);
    }
    let panel = Panel::deserialize(&row.value).map_err(|_| INCOMPATIBLE)?;
    let endpoint = |slot: Link| {
        let mut links = row
            .links
            .iter()
            .filter(|link| Link::at(link.index.into()) == slot);
        let link = links.next().ok_or(INCOMPATIBLE)?;
        if slot.index() >= row.links.len()
            || links.next().is_some()
            || !matches!(
                manifest.endpoints.get(&link.endpoint),
                Some(Endpoint::View { props: None, .. })
            )
        {
            return Err(INCOMPATIBLE);
        }
        Ok((slot, link.endpoint.clone()))
    };
    if !panel.sockets.contains(&Socket::List) || endpoint(panel.content)?.1 != publication {
        return Err(INCOMPATIBLE);
    }
    Ok(Provider {
        id,
        content: panel.content,
        details: panel.details.map(endpoint).transpose()?,
    })
}

#[cfg(test)]
mod tests;
