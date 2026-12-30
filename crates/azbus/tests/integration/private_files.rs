//! Other users of the computer can't open what Azbus writes.

use azbus::{ServerOptions, start_server};
use azuniverse_clock::SystemClock;
use azuniverse_runtime::boot::{BootOptions, block_on_with};
use azuniverse_runtime::{ADMIN_TOKEN_FILE, ProductEnv, RuntimeArgs, RuntimeDefaults};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

/// A folder in which other users can open files.
fn shared_folder() -> TempDir {
    let folder = TempDir::new().expect("folder");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let everybody_reads = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(folder.path(), everybody_reads).expect("share");
    }
    #[cfg(windows)]
    icacls(folder.path(), &["/grant", "*S-1-5-32-545:(OI)(CI)M"]);
    folder
}

#[cfg(windows)]
fn icacls(path: &Path, arguments: &[&str]) {
    let done = std::process::Command::new("icacls")
        .arg(path)
        .args(arguments)
        .output()
        .expect("icacls");
    assert!(done.status.success(), "{done:?}");
}

#[cfg(unix)]
fn others_can_open(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt as _;
    let mode = std::fs::metadata(path).expect("file").permissions().mode();
    mode & 0o077 != 0
}

#[cfg(windows)]
fn others_can_open(path: &Path) -> bool {
    let folder = TempDir::new().expect("folder");
    let saved = folder.path().join("permissions");
    icacls(path, &["/save", saved.to_str().expect("UTF-8")]);
    let text = std::fs::read(saved).expect("permissions");
    let text: String = text
        .into_iter()
        .filter(|byte| *byte != 0)
        .map(char::from)
        .collect();
    // `BU` stands for the group of all users.
    text.contains(";;;BU)")
}

#[test]
fn other_users_cannot_open_messages_keys_or_recordings() {
    block_on_with(&BootOptions::new("azbus-private-files"), |_| async {
        let shared = shared_folder();
        // On macOS, the temporary folder is behind a link, which `--tls-generate` refuses.
        let folder = std::fs::canonicalize(shared.path()).expect("real path");
        let (data, recordings) = (folder.join("data"), folder.join("recordings"));
        // New folders would be closed on Windows, and with them everything inside.
        let recording = recordings.join("cassette.json");
        for folder in [&data, &recordings] {
            std::fs::create_dir(folder).expect("folder");
        }
        std::fs::write(&recording, "from an earlier version").expect("recording");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let everybody_reads = std::fs::Permissions::from_mode(0o644);
            std::fs::set_permissions(&recording, everybody_reads).expect("share");
        }
        assert!(others_can_open(&recording));
        let runtime = RuntimeArgs {
            admin_port: Some(0),
            location: Some(data.clone()),
            ..RuntimeArgs::default()
        }
        .resolve_in(
            &RuntimeDefaults {
                product: "azbus",
                admin_port: 0,
                location: PathBuf::from("./data"),
            },
            &ProductEnv::default(),
        )
        .expect("runtime");
        let options = ServerOptions {
            runtime,
            amqp_port: 0,
            http_port: 0,
            initial_queues: Vec::new(),
            record_dir: Some(recordings.clone()),
            record_sdk: None,
            tls: Some(azuniverse_tls::Settings::Generate),
            auth: azbus::auth::AuthOptions::default(),
            http_access: azbus::http_guard::HttpAccess::default(),
            admin_access: azuniverse_runtime::AdminAccess::new(),
            import_ms_config: None,
            events_endpoint: None,
            host_registration: None,
            shutdown_on_stdin_eof: false,
            max_message_size: azbus::amqp_conn::DEFAULT_MAX_MESSAGE_SIZE,
        };
        let server = start_server(&options, Arc::new(SystemClock))
            .await
            .expect("start");
        assert!(!others_can_open(&recording), "still open after the start");
        server.stop().await;

        let saved = std::fs::read_to_string(&recording).expect("recording");
        assert!(saved.starts_with('{'), "not replaced: {saved}");
        for file in [
            recording,
            data.join("azbus.db"),
            data.join("local-ca.pem"),
            data.join(ADMIN_TOKEN_FILE),
        ] {
            assert!(!others_can_open(&file), "{}", file.display());
        }
        assert!(data.join("azbus-ca.pem").exists());
    })
    .expect("boot");
}
