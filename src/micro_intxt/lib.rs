//! intxt: the first intxt application, one panel that browses the open changes of a repository
//! on a forge and opens one to read what the forge says about it. Looking at a change records
//! nothing: no intxt, no Cabinet copy and no link back to the forge.
//!
//! Every forge read goes to the node as this micro's own call to `dispatch.local`, which the
//! host binds to the handles the operator's grants give intxt. The micro holds no capability,
//! no `#net` grant and no forge token, and names none; what it has not been granted answers as
//! missing authority and is shown as that. The forge service on the node owns the network.
//!
//! [`clay_mdk::export_micro!`] exports intxt as the `micro-client` guest on wasm32-wasip3 and
//! as the native `ACTIVATE` entry everywhere else.
mod browse;
mod protocol;
mod state;

use clay_mdk::Context;
use clay_mdk::Error;
use dioxus::prelude::*;
use micro_intxt_manifest::IntxtView;

/// Publish intxt's one presentation.
async fn activate(context: Context) -> Result<(), Error> {
    let provided = context.clone();
    context.publish::<IntxtView>(move || view(&provided))?;
    Ok(())
}

clay_mdk::export_micro!(activate, micro_intxt_manifest::manifest);

/// The panel in its root scope.
fn view(context: &Context) -> Element {
    // The panel uses this micro's context for its calls to the node.
    use_context_provider(|| context.clone());
    rsx! { browse::Browse {} }
}
