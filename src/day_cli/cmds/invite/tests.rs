use super::*;
use std::os::unix::fs::symlink;

#[test]
fn invite_links_are_not_cli_arguments() {
    use clap::Parser;
    for verb in ["open", "submit"] {
        assert!(crate::Cli::try_parse_from(["day", "invite", verb]).is_ok());
        assert!(crate::Cli::try_parse_from(["day", "invite", verb, "uSECRET"]).is_err());
        assert!(crate::Cli::try_parse_from(["day", "invite", verb, "--link", "uSECRET"]).is_err());
    }
    let drawer = big_cabinet_core::DocId::new([1; 32]).to_string();
    let args = ["day", "invite", "issue", &drawer];
    assert!(crate::Cli::try_parse_from(args).is_err());
    assert!(
        crate::Cli::try_parse_from(args.into_iter().chain(["--output", "private.link"])).is_ok()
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
            error: DrawersError::InvalidInviteLink(secret.into()),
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
