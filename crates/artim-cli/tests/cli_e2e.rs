use std::{path::Path, process::Command};

fn artim(registry: &Path, arguments: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_artim"))
        .arg("--registry")
        .arg(registry)
        .args(arguments)
        .output()
        .unwrap()
}

fn success(registry: &Path, arguments: &[&str]) -> String {
    let output = artim(registry, arguments);
    assert!(
        output.status.success(),
        "artim {arguments:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn skills_exports_the_embedded_document_without_loading_settings() {
    let directory = tempfile::tempdir().unwrap();
    let config = directory.path().join(".artim");
    std::fs::create_dir(&config).unwrap();
    std::fs::write(config.join("config.toml"), "[invalid").unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_artim"))
        .current_dir(directory.path())
        .arg("skills")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_eq!(output.stdout, include_bytes!("../skills/artim/SKILL.md"));
}

#[test]
fn shell_completion_generates_a_script_and_answers_its_requests() {
    let directory = tempfile::tempdir().unwrap();
    let config = directory.path().join(".artim");
    std::fs::create_dir(&config).unwrap();
    std::fs::write(config.join("config.toml"), "[invalid").unwrap();

    let command = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_artim"))
            .current_dir(directory.path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        String::from_utf8(output.stdout).unwrap()
    };

    let script = command(&["completion", "fish"]);
    assert!(script.contains("artim' __complete_word__ --shell fish"));

    let candidates = command(&["__complete_word__", "--shell", "fish", "--line", "artim lo"]);
    assert!(
        candidates
            .lines()
            .any(|line| line.split('\t').next() == Some("local"))
    );
}

#[test]
fn cli_loads_registry_from_project_config() {
    let directory = tempfile::tempdir().unwrap();
    let config_directory = directory.path().join(".artim");
    let registry = directory.path().join("registry-from-config");
    std::fs::create_dir(&config_directory).unwrap();
    std::fs::write(
        config_directory.join("config.toml"),
        format!("registry = {:?}\n", registry),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_artim"))
        .current_dir(directory.path())
        .env_remove("ARTIM_REGISTRY")
        .args(["local", "init"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "artim local init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(registry.join("index.sqlite").is_file());
}

#[test]
fn local_files_survive_processes_without_publish() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("offline");
    let input = tmp.path().join("input");
    let output = tmp.path().join("output");
    std::fs::write(&input, b"first").unwrap();
    let src = input.to_str().unwrap();
    success(&root, &["local", "init"]);
    let id = success(
        &root,
        &[
            "local",
            "add",
            src,
            "--metadata",
            r#"{"kind":"model","width":960}"#,
        ],
    );
    let id = id.trim();
    let json = |args: &[&str]| -> serde_json::Value {
        serde_json::from_str(&success(&root, args)).unwrap()
    };
    let first = json(&["local", "inspect", id, "--json"]);
    assert_eq!(first["name"], serde_json::Value::Null);
    assert_eq!(first["size"], 5);
    assert_eq!(first["blake3"], artim_core::blake3(b"first").to_string());
    assert_eq!(first["sha256"], artim_core::sha256(b"first").to_string());
    assert!(
        !artim(&root, &["local", "update", id, "--metadata", "[]"])
            .status
            .success()
    );
    std::fs::write(&input, b"second").unwrap();
    let updated = json(&[
        "local",
        "update",
        id,
        "--file",
        src,
        "--name",
        "model.onnx",
        "--metadata",
        r#"{"width":640}"#,
        "--json",
    ]);
    assert_eq!(updated["id"], id);
    assert_eq!(
        updated["metadata"],
        serde_json::json!({"kind":"model","width":640})
    );
    assert_eq!(updated["name"], "model.onnx");
    assert_eq!(updated["sha256"], artim_core::sha256(b"second").to_string());
    assert_eq!(json(&["local", "list", "--json"])[0], updated);
    assert_eq!(json(&["local", "verify", id, "--json"]), updated);
    assert_eq!(
        json(&[
            "local",
            "sql",
            "SELECT id FROM file_index WHERE metadata ->> 'width' = 640",
            "--json"
        ])["rows"],
        serde_json::json!([[id]])
    );
    success(&root, &["local", "get", id, output.to_str().unwrap()]);
    assert_eq!(std::fs::read(output).unwrap(), b"second");
    success(&root, &["local", "remove", id]);
    assert_eq!(json(&["local", "list", "--json"]), serde_json::json!([]));
    assert_eq!(json(&["local", "gc", "--dry-run", "--json"])["blobs"], 2);
    assert_eq!(json(&["local", "gc", "--json"])["bytes"], 11);
    assert!(!root.join("HEAD").exists());
    assert!(!root.join("staging").exists());
}

#[test]
fn removed_commands_are_not_available() {
    let tmp = tempfile::tempdir().unwrap();
    for cmd in [
        "models",
        "groups",
        "plan",
        "import",
        "import-hf",
        "add-group",
        "store-blob",
        "publish",
        "publish-s3",
        "sync-hf",
        "sync-ms",
        "compact",
        "status",
        "init",
        "add",
        "remove",
        "pull",
        "sql",
        "gc",
        "inspect",
        "list",
    ] {
        let result = artim(tmp.path(), &[cmd, "--help"]);
        assert!(!result.status.success(), "unexpected command {cmd}");
    }
    assert!(!artim(tmp.path(), &["schema", "manifest"]).status.success());
    assert!(!artim(tmp.path(), &["local", "init"]).stdout.is_empty());
    assert!(
        !artim(tmp.path(), &["local", "sql", "DELETE FROM files"])
            .status
            .success()
    );
}

#[test]
fn exports_local_schemas() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    success(root, &["local", "init"]);
    let db: serde_json::Value = serde_json::from_str(&success(root, &["schema", "db"])).unwrap();
    assert_eq!(db["version"], 1);
    assert_eq!(db["tables"]["file_index"]["kind"], "view");
    assert_eq!(db["tables"]["files"]["columns"]["id"]["primary_key"], true);
    assert_eq!(
        db["tables"]["blobs"]["columns"]["sha256"]["declared_type"],
        "TEXT"
    );
    assert_eq!(
        db["tables"]["file_index"]["columns"]["metadata"]["declared_type"],
        "TEXT"
    );
    let output = root.join("config.schema.json");
    success(
        root,
        &["schema", "config", "--output", output.to_str().unwrap()],
    );
    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(output).unwrap()).unwrap();
    assert!(config["properties"].get("registry").is_some());
    assert!(config["properties"].get("registry_url").is_none());
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "requires explicit ARTIM_TEST_S3_TARGET and writes to a unique child prefix"]
fn syncs_s3_file_log() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    let input = dir.path().join("file");
    let target = format!(
        "{}/{}",
        std::env::var("ARTIM_TEST_S3_TARGET")
            .unwrap()
            .trim_end_matches('/'),
        dir.path().file_name().unwrap().to_string_lossy()
    );
    std::fs::write(&input, b"example").unwrap();
    success(&a, &["local", "init"]);
    let id = success(&a, &["local", "add", input.to_str().unwrap()]);
    success(&a, &["local", "push", &target]);
    success(&b, &["local", "pull", &target, "--metadata-only"]);
    success(&a, &["local", "update", id.trim(), "--name", "renamed"]);
    success(&a, &["local", "push", &target]);
    success(&b, &["local", "pull", &target]);
    success(&b, &["local", "verify", id.trim()]);
    assert_eq!(
        success(&a, &["local", "list", "--json"]),
        success(&b, &["local", "list", "--json"])
    );
}
