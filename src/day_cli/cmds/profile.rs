use std::io::Write;
use std::process::ExitCode;

use big_cabinet_core::drawer::service::ChangeProfile;
use big_cabinet_core::drawer::service::DescribeProfile;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

use crate::lazy;

#[derive(Debug, clap::Subcommand)]
pub enum ProfileCommands {
    /// Print this node's profile
    Show,
    /// Change this node's profile, making it the first time
    ///
    /// An option that is left out stays as it is, and an empty one is removed. Drawers that were
    /// already joined with the profile keep showing the name their managers fetched.
    #[clap(group = clap::ArgGroup::new("text").required(true).multiple(true))]
    Set {
        /// The name shown to the managers of the drawers this node asks to join
        #[arg(long, group = "text")]
        name: Option<String>,
        #[arg(long, group = "text")]
        description: Option<String>,
    },
}

pub async fn run(command: ProfileCommands) -> Res<ExitCode> {
    let client = lazy::node().await?;
    let profile = match command {
        ProfileCommands::Show => client
            .call(DescribeProfile { capability: None })
            .await?
            .profile
            .ok_or_else(|| {
                eyre::eyre!("this node has no profile; make one with `day profile set --name`")
            })?,
        ProfileCommands::Set { name, description } => {
            client
                .call(ChangeProfile {
                    capability: None,
                    display_name: name,
                    description,
                })
                .await?
        }
    };
    let mut out = crate::out::out();
    writeln!(out, "{}", profile.did)?;
    for text in [&profile.display_name, &profile.description]
        .into_iter()
        .flatten()
    {
        writeln!(out, "{text:?}")?;
    }
    Ok(ExitCode::SUCCESS)
}
