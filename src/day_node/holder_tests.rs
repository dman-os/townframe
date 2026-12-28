#[cfg(target_os = "linux")]
use secret_utils_rs::LinuxBackend;

use super::*;
use crate::BlobSettings;
use crate::PeerSettings;

fn no_schemas() -> Arc<big_cabinet::SchemaRepo> {
    Arc::new(big_cabinet::SchemaRepo::open(std::iter::empty()).unwrap())
}

/// A holder with no socket takes the lock without a socket path, records no
/// socket and its role, and leaves no boot lock for another process to wait on.
#[tokio::test]
async fn an_unserved_lock_records_its_role_but_no_socket_and_holds_no_boot_lock() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = NodeDir::new(tmp.path().to_path_buf());
    // Initialized only so the probing `try_lock` below can name its own socket.
    dir.init().await.unwrap();
    let _lock = dir.try_lock_unserved(LockRole::Serve).unwrap().unwrap();
    let held = dir.try_lock(LockRole::Command).unwrap().unwrap_err();
    assert_eq!(held.pid, Some(std::process::id()));
    assert_eq!(held.socket, None);
    assert_eq!(held.role, Some(LockRole::Serve));
    // Returns at once instead of blocking: nothing is booting.
    dir.wait_until_serving().unwrap();
}

#[test]
fn the_default_socket_directory_is_the_runtime_directory_or_a_private_one_in_tmp() {
    assert_eq!(
        socket_dir_in(Some(Path::new("/run/user/1000")), 1000),
        Path::new("/run/user/1000/day")
    );
    assert_eq!(socket_dir_in(None, 1000), Path::new("/tmp/day-1000"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn credential_backend_plaintext_upgrade_verifies_and_pins() -> Res<()> {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
    let seed = [52; 32];
    write_v1(&dir, &seed);
    assert!(
        dir.pin_credentials(LinuxBackend::SecretService)
            .await
            .is_err()
    );
    let lock = dir.try_lock(LockRole::Command)?.unwrap();
    dir.migrate(&lock).await?;
    let settings = dir.settings()?;
    assert_eq!(settings.backend()?, LinuxBackend::SecretService);
    let reopened = settings.open_secrets().await?;
    assert_eq!(settings.seed(&reopened).await?, seed);
    reopened.stop().await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn credential_backend_survives_settings_updates() -> Res<()> {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
    dir.init().await?;
    dir.update_settings(|settings| {
        settings.peers = Some(default());
        Ok(())
    })
    .await?;
    let json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.root().join("node.json"))?)?;
    assert_eq!(json["credential_backend"], "secret-service");
    assert!(json.get("identity_seed").is_none());
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn credential_backend_rejects_a_seed_for_a_different_node() -> Res<()> {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().to_owned(), tmp.path().join("run"));
    let id = big_node_core::node_id(&[46; 32]);
    let original = format!(r#"{{"version":2,"node_id":"{id}"}}"#);
    std::fs::write(dir.root().join("node.json"), &original)?;
    let secrets = SecretStore::boot().await?;
    secrets
        .set_secret("big_node.identity", &format!("seed.{id}"), &[47; 32])
        .await?;
    let error = dir
        .pin_credentials(LinuxBackend::SecretService)
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("does not match"));
    assert_eq!(
        std::fs::read_to_string(dir.root().join("node.json"))?,
        original
    );
    secrets.stop().await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn credential_backend_migration_is_explicit_and_never_replaces_a_pin() -> Res<()> {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().to_owned(), tmp.path().join("run"));
    let seed = [51; 32];
    let id = big_node_core::node_id(&seed);
    let original = format!(r#"{{"version":2,"node_id":"{id}","peers":{{}}}}"#);
    std::fs::write(dir.root().join("node.json"), &original)?;
    let lock = dir.try_lock(LockRole::Command)?.unwrap();
    assert!(
        dir.pin_credentials(LinuxBackend::SecretService)
            .await
            .is_err()
    );
    let Err(error) = Booted::boot(&dir, lock, LockRole::Command, no_schemas()).await else {
        panic!("opened without a pin");
    };
    assert!(format!("{error:#}").contains("pin-credentials"));
    assert!(
        dir.pin_credentials(LinuxBackend::SecretService)
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read_to_string(dir.root().join("node.json"))?,
        original
    );
    let secrets = SecretStore::boot().await?;
    big_node_core::IdentityKeyring(&secrets)
        .store(&seed)
        .await?;
    secrets.stop().await?;
    assert!(
        dir.pin_credentials(LinuxBackend::SystemdCreds)
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read_to_string(dir.root().join("node.json"))?,
        original
    );
    dir.pin_credentials(LinuxBackend::SecretService).await?;
    assert!(
        dir.pin_credentials(LinuxBackend::SystemdCreds)
            .await
            .is_err()
    );
    let settings = dir.settings()?;
    assert!(settings.peers.is_some());
    assert_eq!(settings.backend()?, LinuxBackend::SecretService);
    let reopened = settings.open_secrets().await?;
    assert_eq!(settings.seed(&reopened).await?, seed);
    reopened.stop().await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn credential_backend_unavailable_does_not_switch_or_open_storage() -> Res<()> {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
    let mut settings = dir.init().await?;
    settings.credential_backend = Some("systemd-creds".into());
    NodeSettings::write(dir.root(), &settings)?;
    let lock = dir.try_lock(LockRole::Command)?.unwrap();
    let Err(error) = Booted::boot(&dir, lock, LockRole::Command, no_schemas()).await else {
        panic!("switched to the available backend");
    };
    assert!(format!("{error:#}").contains("systemd-creds"));
    assert!(!dir.root().join("node.sqlite").exists());
    assert_eq!(dir.settings()?.backend()?, LinuxBackend::SystemdCreds);
    Ok(())
}

#[tokio::test]
async fn failed_identity_verification_rolls_back_only_the_new_seed() -> Res<()> {
    let tmp = tempfile::tempdir()?;
    let original = NodeDir::new(tmp.path().join("original"));
    let mut settings = original.init().await?;
    let secrets = SecretStore::boot().await?;
    let existing = settings.seed(&secrets).await?;
    let fresh = [53; 32];
    // Read back a different, valid identity instead of the key just deposited.
    let new = NodeDir::new(tmp.path().to_owned());
    let error = settings
        .commit_create(new.root(), &fresh)
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("did not return the identity"));
    assert!(!new.root().join("node.json").exists());
    assert!(
        secrets
            .get_secret(
                "big_node.identity",
                &format!("seed.{}", big_node_core::node_id(&fresh))
            )
            .await?
            .is_none()
    );
    assert_eq!(original.settings()?.seed(&secrets).await?, existing);
    big_node_core::delete_secrets(&secrets, &existing, None).await?;
    secrets.stop().await
}

#[tokio::test]
async fn init_round_trips_identity_seed_through_keyring_without_putting_it_in_node_json() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = NodeDir::new(tmp.path().join("node"));
    let settings = dir.init().await.unwrap();
    let secrets = SecretStore::boot().await.unwrap();

    let seed = settings.seed(&secrets).await.unwrap();
    assert_eq!(big_node_core::node_id(&seed), settings.node_id());
    let node_json = std::fs::read_to_string(dir.root().join("node.json")).unwrap();
    assert!(!node_json.contains("identity_seed"));
    assert!(node_json.contains("node_id"));

    assert_eq!(
        big_node_core::delete_secrets(&secrets, &seed, None)
            .await
            .unwrap(),
        1
    );
    secrets.stop().await.unwrap();
}

/// Under `/tmp` rather than `$TMPDIR`: a socket named by a 64 character node id has little
/// room in `sun_path`, and `$TMPDIR` can be long.
fn short_tempdir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("d")
        .tempdir_in("/tmp")
        .unwrap()
}

fn write_v1(dir: &NodeDir, seed: &[u8; 32]) -> String {
    std::fs::create_dir_all(dir.root()).unwrap();
    let seed_hex = data_encoding::HEXLOWER.encode(seed);
    std::fs::write(
        dir.root().join("node.json"),
        format!(r#"{{"version": 1, "identity_seed": "{seed_hex}", "relay": false, "dev": {{}}}}"#),
    )
    .unwrap();
    seed_hex
}

#[tokio::test]
async fn a_version_one_node_migrates_its_seed_into_the_keyring() {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
    let seed = [9_u8; 32];
    let seed_hex = write_v1(&dir, &seed);
    // Before the migration the file reads as the node it becomes.
    assert_eq!(
        dir.settings().unwrap().node_id(),
        big_node_core::node_id(&seed)
    );

    let lock = dir.try_lock(LockRole::Command).unwrap().unwrap();
    dir.migrate(&lock).await.unwrap();

    let node_json = std::fs::read_to_string(dir.root().join("node.json")).unwrap();
    assert!(!node_json.contains(&seed_hex));
    assert!(!node_json.contains("identity_seed"));
    let mode = std::fs::metadata(dir.root().join("node.json"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    let settings = dir.settings().unwrap();
    let secrets = SecretStore::boot().await.unwrap();
    assert_eq!(settings.seed(&secrets).await.unwrap(), seed);

    // Opening again is a no-op, and the node still opens.
    dir.migrate(&lock).await.unwrap();
    assert_eq!(settings.seed(&secrets).await.unwrap(), seed);
    assert_eq!(
        big_node_core::delete_secrets(&secrets, &seed, None)
            .await
            .unwrap(),
        1
    );
    secrets.stop().await.unwrap();
}

/// A crash after the keyring store and before the rename leaves the version 1 file with the
/// entry already present; migrating again completes it.
#[tokio::test]
async fn a_migration_interrupted_after_the_store_completes_on_the_next_open() {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
    let seed = [11_u8; 32];
    let seed_hex = write_v1(&dir, &seed);
    let secrets = SecretStore::boot().await.unwrap();
    big_node_core::IdentityKeyring(&secrets)
        .store(&seed)
        .await
        .unwrap();

    let lock = dir.try_lock(LockRole::Command).unwrap().unwrap();
    dir.migrate(&lock).await.unwrap();

    assert!(
        !std::fs::read_to_string(dir.root().join("node.json"))
            .unwrap()
            .contains(&seed_hex)
    );
    assert_eq!(dir.settings().unwrap().seed(&secrets).await.unwrap(), seed);
    big_node_core::delete_secrets(&secrets, &seed, None)
        .await
        .unwrap();
    secrets.stop().await.unwrap();
}

/// `blobs.upload_hold_grace_secs` in `node.json` is what `Booted::boot` hands the blob store as the
/// upload hold grace; absent, the store's 24 hour default applies.
#[test]
fn blob_settings_carry_the_upload_hold_grace() {
    let set: BlobSettings = serde_json::from_str(r#"{"upload_hold_grace_secs": 90}"#).unwrap();
    assert_eq!(
        set.upload_hold_grace(),
        Some(std::time::Duration::from_secs(90))
    );
    let absent: BlobSettings = serde_json::from_str("{}").unwrap();
    assert_eq!(absent.upload_hold_grace(), None);
    assert!(absent.is_default());
}

#[test]
fn peer_settings_default_relays_and_hosting_off_and_validate_relay_urls() {
    let absent: PeerSettings = serde_json::from_str("{}").unwrap();
    assert!(absent.relays.is_empty());
    assert!(!absent.accept_anchoring);
    let default_cfg = absent.peers_config().unwrap();
    assert!(default_cfg.relays.is_empty());
    assert!(!default_cfg.accept_anchoring);

    let set: PeerSettings = serde_json::from_str(
        r#"{"relays": ["https://relay.example.org/"], "acceptAnchoring": true}"#,
    )
    .unwrap();
    let cfg = set.peers_config().unwrap();
    assert!(cfg.accept_anchoring);
    assert_eq!(cfg.relays.len(), 1);
    assert_eq!(cfg.relays[0].to_string(), "https://relay.example.org/");

    let invalid: PeerSettings = serde_json::from_str(r#"{"relays": ["not a relay url"]}"#).unwrap();
    assert!(invalid.peers_config().is_err());
}

/// Updating the settings of a version 1 node moves its seed first, so the rewritten file
/// does not strand the identity.
#[tokio::test]
async fn updating_a_version_one_node_keeps_its_seed() {
    let tmp = short_tempdir();
    let dir = NodeDir::with_socket_dir(tmp.path().join("node"), tmp.path().join("run"));
    let seed = [13_u8; 32];
    write_v1(&dir, &seed);

    dir.update_settings(|settings| {
        settings.peers = Some(default());
        Ok(())
    })
    .await
    .unwrap();

    let secrets = SecretStore::boot().await.unwrap();
    let settings = dir.settings().unwrap();
    assert!(settings.peers.is_some());
    assert_eq!(settings.seed(&secrets).await.unwrap(), seed);
    big_node_core::delete_secrets(&secrets, &seed, None)
        .await
        .unwrap();
    secrets.stop().await.unwrap();
}
