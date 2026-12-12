//! Exercise the actual CLI over a serving node's socket, including the flattened list query.

use super::*;
use crate::StaticCommands;
use crate::cmds::invite;
use big_cabinet_core::drawer::service::DefaultDrawer;
use big_cabinet_core::invite::InviteLink;
use clap::Parser;
use std::os::unix::fs::PermissionsExt;

async fn command(client: &NodeClient, args: &[&str]) -> Res<String> {
    let cli =
        crate::Cli::try_parse_from(["day", "invite"].into_iter().chain(args.iter().copied()))?;
    let StaticCommands::Invite { command } = cli.command else {
        unreachable!()
    };
    let mut output = Vec::new();
    invite::execute(client, command, &mut output).await?;
    Ok(String::from_utf8(output).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn issue_lists_and_closes_by_id_without_printing_the_bearer() -> Res<()> {
    let (tmp, dir) = new_node().await;
    dir.update_settings(|settings| {
        settings.peers = Some(crate::context::PeerSettings {
            loopback_only: true,
            ..default()
        });
        Ok(())
    })
    .await?;
    let server = TestServer::start(&dir).await;
    let client = connect(&dir).await?;
    let drawer = client
        .call(DefaultDrawer { capability: None })
        .await?
        .drawer
        .to_string();
    let file = tmp.path().join("invite");
    let issue = [
        "issue",
        &drawer,
        "--output",
        file.to_str().unwrap(),
        "--role",
        "edit",
    ];
    let issued = command(&client, &issue).await?;
    assert_eq!(file.metadata()?.permissions().mode() & 0o777, 0o600);
    let secret = std::fs::read_to_string(&file)?;
    let InviteLink::V1(link) = InviteLink::parse(&secret)?;
    let id = link.invite_drawer.drawer.to_string();
    assert!(issued.contains(&id));
    assert!(!issued.contains(secret.trim()));
    // Refuse an occupied path before minting a second invite.
    assert!(command(&client, &issue).await.is_err());
    let list = command(&client, &["ls", &drawer]).await?;
    assert_eq!(list.lines().count(), 1);
    assert!(list.contains(&id) && list.contains("memberEdit") && list.contains("open"));
    assert!(!list.contains(secret.trim()));
    command(&client, &["close", &drawer, &id]).await?;
    assert!(command(&client, &["ls", &drawer]).await?.contains("closed"));
    client.stop().await?;
    server.stop().await;
    let secrets = secret_utils_rs::SecretStore::boot().await?;
    dir.delete_secrets(&secrets).await?;
    secrets.stop().await?;
    Ok(())
}
