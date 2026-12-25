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

    let candidates = command(&["__complete_word__", "--shell", "fish", "--line", "artim li"]);
    assert!(
        candidates
            .lines()
            .any(|line| line.split('\t').next() == Some("list"))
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
        .args(["init"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "artim init failed: {}",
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
    success(&root, &["init"]);
    let id = success(
        &root,
        &["add", src, "--metadata", r#"{"kind":"model","width":960}"#],
    );
    let id = id.trim();
    let json = |args: &[&str]| -> serde_json::Value {
        serde_json::from_str(&success(&root, args)).unwrap()
    };
    let first = json(&["inspect", id, "--json"]);
    assert_eq!(first["name"], serde_json::Value::Null);
    assert_eq!(first["size"], 5);
    assert_eq!(first["blake3"], artim::blake3(b"first").to_string());
    assert_eq!(first["sha256"], artim::sha256(b"first").to_string());
    assert!(
        !artim(&root, &["update", id, "--metadata", "[]"])
            .status
            .success()
    );
    std::fs::write(&input, b"second").unwrap();
    let updated = json(&[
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
    assert_eq!(updated["sha256"], artim::sha256(b"second").to_string());
    assert_eq!(json(&["list", "--json"])[0], updated);
    assert_eq!(json(&["verify", id, "--json"]), updated);
    assert_eq!(
        json(&[
            "sql",
            "SELECT id FROM file_index WHERE metadata ->> 'width' = 640",
            "--json"
        ])["rows"],
        serde_json::json!([[id]])
    );
    success(&root, &["get", id, output.to_str().unwrap()]);
    assert_eq!(std::fs::read(output).unwrap(), b"second");
    success(&root, &["remove", id]);
    assert_eq!(json(&["list", "--json"]), serde_json::json!([]));
    assert_eq!(json(&["gc", "--dry-run", "--json"])["blobs"], 2);
    assert_eq!(json(&["gc", "--json"])["bytes"], 11);
    assert!(!root.join("HEAD").exists());
    assert!(!root.join("staging").exists());
}

#[test]
fn removed_commands_are_not_available() {
    let tmp = tempfile::tempdir().unwrap();
    for cmd in [
        "local",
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
    ] {
        let result = artim(tmp.path(), &[cmd, "--help"]);
        assert!(!result.status.success(), "unexpected command {cmd}");
    }
    assert!(!artim(tmp.path(), &["schema", "manifest"]).status.success());
    assert!(!artim(tmp.path(), &["init"]).stdout.is_empty());
    assert!(
        !artim(tmp.path(), &["sql", "DELETE FROM files"])
            .status
            .success()
    );
}

#[test]
fn exports_local_schemas() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    success(root, &["init"]);
    let db: serde_json::Value = serde_json::from_str(&success(root, &["schema", "db"])).unwrap();
    assert_eq!(db["version"], 3);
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

#[test]
fn syncs_directory() {
    let remote = tempfile::tempdir().unwrap();
    sync_files(&format!("file://{}", remote.path().display()));
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "writes to a unique child prefix in ARTIM_TEST_S3_TARGET"]
fn syncs_s3() {
    sync_files(&std::env::var("ARTIM_TEST_S3_TARGET").unwrap());
}

#[test]
#[ignore = "writes to a unique child prefix in ARTIM_HF_REPO"]
fn syncs_hf() {
    sync_files(&format!("hf://{}", std::env::var("ARTIM_HF_REPO").unwrap()));
}

#[test]
#[ignore = "writes to a unique child prefix in ARTIM_MODELSCOPE_REPO"]
fn syncs_ms() {
    sync_files(&format!(
        "ms://{}",
        std::env::var("ARTIM_MODELSCOPE_REPO").unwrap()
    ));
}

fn sync_files(remote: &str) {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    let input = dir.path().join("file");
    let prefix = format!(
        "artim-test-{}",
        dir.path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .trim_start_matches('.')
    );
    let path = format!("{}/{prefix}", remote.trim_end_matches('/'));
    let target: &[&str] = if remote.starts_with("hf://") || remote.starts_with("ms://") {
        &[remote, "--prefix", &prefix]
    } else {
        &[&path]
    };
    std::fs::write(&input, vec![7; 128 * 1024]).unwrap();
    success(&a, &["init"]);
    let id = success(&a, &["add", input.to_str().unwrap()]);
    success(&a, &[&["push"][..], target].concat());
    success(&b, &[&["pull"][..], target, &["--metadata-only"]].concat());
    success(&a, &["update", id.trim(), "--name", "renamed"]);
    success(&a, &[&["push"][..], target].concat());
    success(&b, &[&["pull"][..], target].concat());
    success(&b, &["verify", id.trim()]);
    assert_eq!(
        success(&a, &["list", "--json"]),
        success(&b, &["list", "--json"])
    );
}

#[test]
fn bundle_without_a_primary_file() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    success(root, &["init"]);
    let path = root.join("input");
    std::fs::write(&path, b"abc").unwrap();
    let add = || {
        success(root, &["add", path.to_str().unwrap()])
            .trim()
            .to_owned()
    };
    let a = add();
    let b = add();
    let item = success(
        root,
        &[
            "bundle",
            &format!("part={a}"),
            &format!("part={b}"),
            "--metadata",
            r#"{"step":30}"#,
        ],
    );
    let id = item.trim();
    assert!(id.starts_with("art_"));
    let inspect = || {
        serde_json::from_str::<serde_json::Value>(&success(root, &["inspect", id, "--json"]))
            .unwrap()
    };
    assert_eq!(inspect()["files"].as_array().unwrap().len(), 2);
    assert!(!artim(root, &["remove", &a]).status.success());
    success(
        root,
        &["bundle", "--id", id, "--metadata", r#"{"step":40}"#],
    );
    assert_eq!(inspect()["metadata"]["step"], 40);
    assert_eq!(inspect()["files"].as_array().unwrap().len(), 2);
    success(root, &["remove", id]);
    assert_eq!(success(root, &["artifacts", "--json"]).trim(), "[]");
    success(root, &["verify", &a]);
}
