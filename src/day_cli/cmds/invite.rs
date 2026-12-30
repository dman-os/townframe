//! ADR 077. Only the handoff file and stdin carry the bearer. Never render a raw RPC reply.

use std::fs::File;
use std::io::IsTerminal;
use std::io::Read;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::process::ExitCode;

use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::InviteAction;
use big_cabinet_core::drawer::service::InviteNotice;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::ListInvites;
use big_cabinet_core::drawer::service::ManageInvite;
use big_cabinet_core::drawer::service::OpenInvite;
use big_cabinet_core::drawer::service::ProfileFetch;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::invite::KnownInviteGrantRole;
use big_cabinet_core::profile::VerificationStatus;
use utils_rs::default;
use utils_rs::prelude::Res;
use utils_rs::prelude::Timestamp;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::client::CallError;
use crate::client::NodeClient;
use crate::lazy;

#[derive(Debug, clap::Subcommand)]
pub enum InviteCommands {
    /// Issue a drawer invite and write the bearer link to a new private file
    ///
    /// Use a trusted directory and share the file privately. Only the invite id goes to
    /// stdout. Anyone with the file can preview the notice and bid, not join automatically.
    /// The node's default mother keeps the invite, for 30 days unless `--expires-at` says otherwise,
    /// and issuing fails if it does not answer. Without one, keep the issuing node serving with
    /// peers enabled so invitees can reach it.
    Issue {
        /// The target drawer id from `day drawers ls`
        drawer: DrawerId,
        /// New file for the link (mode 0600; no overwrite or stdout)
        #[arg(long, value_name = "FILE")]
        output: PathBuf,
        /// Standing granted on admission
        #[arg(long, value_enum, default_value = "read")]
        role: Role,
        /// Title visible to every link holder
        #[arg(long)]
        title: Option<String>,
        /// Summary visible to every link holder, with or without a title
        #[arg(long)]
        summary: Option<String>,
        /// Expiration time, e.g. 2030-01-01T00:00:00Z
        #[arg(long)]
        expires_at: Option<Timestamp>,
    },
    /// Preview the invite without bidding: `day invite open < private.link`
    ///
    /// Reads one bare link or fragment URL from non-terminal stdin. Never paste it into
    /// a command line. The issuer, or the mother node that keeps the invite, must be reachable for
    /// the initial sync.
    Open,
    /// Bid for access: `day invite submit < private.link`
    ///
    /// Reads one bare link or fragment URL from non-terminal stdin. Each submission
    /// makes a fresh bid, not a grant. Keep this node reachable for admission delivery.
    Submit {
        /// Unverified name to show the managers reviewing this bid
        #[arg(long)]
        display_name: Option<String>,
        /// Present this node's own profile (see `day profile`) in place of a stated name
        #[arg(long, conflicts_with = "display_name")]
        profile: bool,
    },
    /// List invites, pending bid ids and decisions for a drawer
    ///
    /// Use the issuing node: other managers may not have synced the bids. Display names
    /// are unverified unless marked so; check the bid id with the invitee before admitting them.
    Ls { drawer: DrawerId },
    /// Fetch the profile a pending bid presents, so that `day invite ls` can name and verify it
    ///
    /// Waits up to a minute for the node that serves the profile.
    FetchProfile { drawer: DrawerId, bid: DrawerId },
    /// Admit a pending bid at the invite's role, or override it with --role
    ///
    /// Use the drawer, invite and bid ids from `day drawers ls` and `day invite ls`.
    /// The grant commits locally. Delivery is best effort and requires a reachable invitee.
    Admit {
        drawer: DrawerId,
        invite: DrawerId,
        bid: DrawerId,
        #[arg(long, value_enum)]
        role: Option<Role>,
    },
    /// Reject a pending bid by the ids from `day invite ls`
    Reject {
        drawer: DrawerId,
        invite: DrawerId,
        bid: DrawerId,
    },
    /// Close an invite without revoking existing admissions
    Close { drawer: DrawerId, invite: DrawerId },
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum Role {
    Read,
    Edit,
    Curator,
    MemberManager,
}

impl From<Role> for KnownInviteGrantRole {
    fn from(role: Role) -> Self {
        match role {
            Role::Read => Self::MemberRead,
            Role::Edit => Self::MemberEdit,
            Role::Curator => Self::Curator,
            Role::MemberManager => Self::MemberManager,
        }
    }
}

pub async fn run(command: InviteCommands) -> Res<ExitCode> {
    let client = lazy::node().await?;
    execute(&client, command, crate::out::out()).await?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn execute(
    client: &NodeClient,
    command: InviteCommands,
    mut out: impl Write,
) -> Res<()> {
    use InviteCommands::*;
    // An in-process holder has no endpoint. In particular, don't commit a grant here and
    // lose the one opportunity the current protocol has to dial the invitee.
    if matches!(
        command,
        Issue { .. } | Open | Submit { .. } | FetchProfile { .. } | Admit { .. }
    ) {
        eyre::ensure!(
            super::status::node_info(client).await?.peers.is_some(),
            "run `day node start --bg` with a `peers` section in node.json first"
        );
    }
    match command {
        Issue {
            drawer,
            output,
            role,
            title,
            summary,
            expires_at,
        } => {
            super::drawers::ensure_held(client, drawer).await?;
            // Reserve before minting. Keep the same fd across the RPC, never reopen by path.
            let mut file = create_output(&output)?;
            let issued = client
                .call(IssueInvite {
                    capability: None,
                    drawer,
                    grant_role: role.into(),
                    notice: InviteNotice {
                        title,
                        summary,
                        extra: default(),
                    },
                    expires_at,
                    base_url: None,
                    host: None,
                })
                .await
                .map_err(invite_error)?;
            let id = issued.invite_drawer;
            writeln!(file, "{}", issued.invite_link)
                .and_then(|()| file.sync_all())
                .wrap_err_with(|| format!("invite {id} issued but the handoff failed; close it with `day invite close`"))?;
            writeln!(out, "{id}")?;
        }
        Open => {
            let opened = client
                .call(OpenInvite {
                    capability: None,
                    invite_link: stdin_link()?,
                })
                .await
                .map_err(invite_error)?;
            let invite = opened.invite;
            write!(
                out,
                "{}  {}",
                opened.invite_drawer,
                public_text(invite.status.as_str())
            )?;
            if let Some(expiry) = invite.expires_at {
                write!(out, "  expires {expiry}")?;
            }
            writeln!(out)?;
            for text in [invite.notice.title, invite.notice.summary]
                .into_iter()
                .flatten()
            {
                writeln!(out, "{:?}", public_text(&text))?;
            }
        }
        Submit {
            display_name,
            profile,
        } => {
            let submitted = client
                .call(SubmitInviteBid {
                    present_profile: profile,
                    capability: None,
                    invite_link: stdin_link()?,
                    display_name,
                    identity: None,
                })
                .await
                .map_err(invite_error)?;
            writeln!(
                out,
                "invite {}  bid {}  pending",
                submitted.invite_drawer, submitted.invite_realm
            )?;
        }
        Ls { drawer } => {
            super::drawers::ensure_held(client, drawer).await?;
            print_invites(&mut out, list(client, drawer).await?)?;
        }
        FetchProfile { drawer, bid } => fetch_profile(client, drawer, bid, &mut out).await?,
        Admit {
            drawer,
            invite,
            bid,
            role,
        } => {
            manage(
                client,
                drawer,
                InviteAction::AdmitBid {
                    invite_drawer: invite,
                    invite_realm: bid,
                    grant_role: role.map(Into::into),
                },
            )
            .await?;
            writeln!(out, "admitted {bid} locally; delivery is not confirmed")?;
        }
        Reject {
            drawer,
            invite,
            bid,
        } => {
            manage(
                client,
                drawer,
                InviteAction::RejectBid {
                    invite_drawer: invite,
                    invite_realm: bid,
                },
            )
            .await?;
            writeln!(out, "rejected {bid}")?;
        }
        Close { drawer, invite } => {
            manage(
                client,
                drawer,
                InviteAction::Close {
                    invite_drawer: invite,
                },
            )
            .await?;
            writeln!(out, "closed {invite}")?;
        }
    }
    Ok(())
}

async fn list(client: &NodeClient, drawer: DrawerId) -> Res<DrawerInvites> {
    client
        .call(ListInvites {
            capability: None,
            drawer,
        })
        .await
        .map_err(invite_error)
}

async fn fetch_profile(
    client: &NodeClient,
    drawer: DrawerId,
    bid: DrawerId,
    out: &mut impl Write,
) -> Res<()> {
    super::drawers::ensure_held(client, drawer).await?;
    let proxy = list(client, drawer)
        .await?
        .invites
        .iter()
        .flat_map(|invite| &invite.pending_bids)
        .find(|pending| pending.invite_realm == bid)
        .ok_or_else(|| eyre::eyre!("no pending bid {bid}"))?
        .offered_group;
    let fetched = client
        .call(service::FetchProfile {
            capability: None,
            drawer,
            proxy,
        })
        .await
        .map_err(invite_error)?;
    match fetched.outcome {
        ProfileFetch::Held | ProfileFetch::Invalid => {}
        ProfileFetch::NotPresented => writeln!(out, "the bid presents no profile")?,
        ProfileFetch::NoRoute => writeln!(out, "the bid names no node to fetch its profile from")?,
        ProfileFetch::TimedOut => writeln!(out, "the profile did not arrive in time; try again")?,
        ProfileFetch::Unreachable => {
            writeln!(
                out,
                "no node that has the profile answered; try again later"
            )?;
        }
    }
    print_invites(out, list(client, drawer).await?)
}

fn print_invites(out: &mut impl Write, listed: DrawerInvites) -> Res<()> {
    for view in listed.invites {
        write!(
            out,
            "{}  {}  {}",
            view.invite_drawer,
            public_text(view.status.as_str()),
            public_text(view.grant_role.as_str())
        )?;
        if let Some(expiry) = view.expires_at {
            write!(out, "  expires {expiry}")?;
        }
        writeln!(out)?;
        for bid in view.pending_bids {
            write!(out, "  pending  {}", bid.invite_realm)?;
            if let Some(name) = bid.display_name {
                write!(out, "  {:?}", public_text(&name))?;
            }
            match bid.verification {
                VerificationStatus::Verified => write!(out, "  verified")?,
                VerificationStatus::Unavailable => write!(out, "  profile not fetched")?,
                VerificationStatus::Invalid => write!(out, "  profile not valid")?,
                VerificationStatus::ProfileOnly
                | VerificationStatus::Claimed
                | VerificationStatus::NotPresented => {}
            }
            writeln!(out)?;
        }
        for decision in view.admissions {
            writeln!(
                out,
                "  {}  {}",
                public_text(decision.status.as_str()),
                decision.invite_realm
            )?;
        }
    }
    Ok(())
}

async fn manage(client: &NodeClient, drawer: DrawerId, action: InviteAction) -> Res<()> {
    super::drawers::ensure_held(client, drawer).await?;
    client
        .call(ManageInvite {
            capability: None,
            drawer,
            action,
        })
        .await
        .map_err(invite_error)
}

fn create_output(path: &Path) -> Res<File> {
    eyre::ensure!(
        path != Path::new("-"),
        "choose a new private file, not stdout"
    );
    let file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .wrap_err("cannot create private invite file; choose a new path")?;
    eyre::ensure!(
        file.metadata()?.mode() & 0o777 == 0o600,
        "invite file must be readable and writable only by its owner"
    );
    Ok(file)
}

const MAX_LINK_BYTES: usize = 64 * 1024;

fn stdin_link() -> Res<String> {
    let stdin = std::io::stdin();
    read_link(stdin.lock(), stdin.is_terminal())
}

fn read_link(input: impl Read, terminal: bool) -> Res<String> {
    eyre::ensure!(
        !terminal,
        "redirect a private invite file into stdin, not a terminal"
    );
    let mut text = String::new();
    input
        .take(MAX_LINK_BYTES as u64 + 1)
        .read_to_string(&mut text)
        .wrap_err("reading the invite link failed")?;
    eyre::ensure!(text.len() <= MAX_LINK_BYTES, "invite link too long");
    let link = text.trim();
    eyre::ensure!(
        !link.is_empty() && !link.contains(char::is_whitespace),
        "expected one invite link on stdin"
    );
    Ok(link.to_owned())
}

// Notice and display name are written by other peers; either could contain a copied
// link. Even the three public ids alone occupy 128 base64url characters in v1.
pub(crate) fn sensitive_text(text: &str) -> bool {
    text.chars().any(char::is_control)
        || text.contains("#u")
        || text
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
            .any(|word| word.len() >= 128 && word.contains('u'))
}

fn public_text(text: &str) -> &str {
    if sensitive_text(text) {
        "[redacted]"
    } else {
        text
    }
}

// Never attach the server's strings or the original error as a source: main renders
// the entire chain, including transport and untyped refusal bodies.
fn invite_error(error: CallError<DrawersError>) -> eyre::Report {
    use DrawersError::*;
    let reason = match error {
        CallError::Method { error, .. } => match error {
            InvalidInviteLink => "invalid invite link",
            InviteNotFound => "invite or bid not found",
            InviteClosed => "invite is closed",
            InviteExpired => "invite expired",
            DuplicateInviteBid => "bid already decided",
            AmbiguousInviteBid => "could not identify a unique bid",
            HostingUnavailable => "the hosting device did not answer; try again when it is online",
            Denied => "not authorized for this invite",
            _ => "invite operation failed; check drawer access and peer connectivity",
        },
        CallError::Refused { .. } => "node refused the invite request",
        CallError::Transport(_) => "invite request failed in transit; outcome unknown",
    };
    eyre::eyre!(reason)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use serde_json::json;

    use super::*;

    #[test]
    fn an_invite_summary_does_not_require_a_title() {
        use clap::Parser;

        let drawer = big_cabinet_core::DocId::new([1; 32]).to_string();
        crate::Cli::try_parse_from([
            "day",
            "invite",
            "issue",
            &drawer,
            "--output",
            "private.link",
            "--summary",
            "Join us",
        ])
        .unwrap();
    }

    #[test]
    fn invite_links_are_not_cli_arguments() {
        use clap::Parser;
        for verb in ["open", "submit"] {
            assert!(crate::Cli::try_parse_from(["day", "invite", verb]).is_ok());
            assert!(crate::Cli::try_parse_from(["day", "invite", verb, "uSECRET"]).is_err());
            assert!(
                crate::Cli::try_parse_from(["day", "invite", verb, "--link", "uSECRET"]).is_err()
            );
        }
        let drawer = big_cabinet_core::DocId::new([1; 32]).to_string();
        let args = ["day", "invite", "issue", &drawer];
        assert!(crate::Cli::try_parse_from(args).is_err());
        assert!(
            crate::Cli::try_parse_from(args.into_iter().chain(["--output", "private.link"]))
                .is_ok()
        );
    }

    #[test]
    fn usage_errors_and_untrusted_text_do_not_echo_bearers() {
        for verb in ["open", "submit"] {
            let error = crate::parse_args(
                ["day", "invite", verb, "https://example.org/#uSECRET"].map(Into::into),
            )
            .unwrap_err();
            assert!(!error.to_string().contains("uSECRET"));
        }
        let name = format!("untrusted https://example.org/#u{}", "A".repeat(160));
        assert!(!public_text(&name).contains("uAAAA"));
    }

    #[test]
    fn private_handoff_never_replaces_a_file_or_follows_a_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("link");
        let target = dir.path().join("target");
        symlink(&target, &path).unwrap();
        assert!(create_output(&path).is_err());
        assert!(!target.exists());
        std::fs::write(&target, "original").unwrap();
        assert!(create_output(&target).is_err());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "original");
        assert!(create_output(Path::new("-")).is_err());
    }

    #[test]
    fn link_input_requires_a_single_bounded_non_terminal_value() {
        let token = "uSECRET";
        let url = "https://example.org/#uSECRET";
        for text in [token, url] {
            let line = format!("{text}\r\n");
            assert!(read_link(line.as_bytes(), false).unwrap() == text);
            assert!(read_link(line.as_bytes(), true).is_err());
        }
        let long = token.repeat(MAX_LINK_BYTES);
        for text in ["", " \n", "uSECRET\nuOTHER", &long] {
            let error = read_link(text.as_bytes(), false).unwrap_err();
            assert!(!format!("{error:#}").contains(token));
        }
    }

    #[tokio::test]
    async fn raw_exec_cannot_bypass_the_private_handoff() {
        use method_core::Method;
        for method in [IssueInvite::XRPC, OpenInvite::XRPC, SubmitInviteBid::XRPC] {
            let error = crate::cmds::exec::run(method.nsid.into(), None, false, None, None, None)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("day invite"));
        }
    }

    #[test]
    fn node_errors_cannot_echo_the_link() {
        let secret = "https://example.org/#uSECRET";
        let errors = [
            CallError::Method {
                status: 400,
                name: secret.into(),
                error: DrawersError::InvalidInviteLink,
            },
            CallError::Method {
                status: 403,
                name: "MissingAuthority".into(),
                error: DrawersError::Context(method_core::ContextError::MissingAuthority {
                    cartridge: secret.into(),
                    permbind: secret.into(),
                    request: None,
                }),
            },
            CallError::Refused {
                status: 403,
                body: json!({"message": secret}),
            },
            CallError::Transport(eyre::eyre!("{secret}")),
        ];
        for error in errors {
            let safe = invite_error(error);
            assert!(!format!("{safe:#}").contains("uSECRET"));
            assert!(!format!("{safe:?}").contains("uSECRET"));
        }
    }
}
