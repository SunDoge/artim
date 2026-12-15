use artim_core::{Model, ModelRecord};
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

fn write_model(path: &Path, id: &str, precision: &str) {
    let model = Model {
        name: id.into(),
        version: "1.0.0".into(),
        precision: precision.into(),
        variant: if precision == "int8" {
            "nano".into()
        } else {
            "tiny".into()
        },
        input_width: 960,
        input_height: 960,
        ..Default::default()
    };
    write_record(path, id, model, None);
}

fn write_record(path: &Path, id: &str, model: Model, schema: Option<String>) {
    let record = ModelRecord {
        id: id.into(),
        artifact: model,
        schema,
        published_at: None,
    };
    std::fs::write(path, serde_json::to_vec(&record).unwrap()).unwrap();
}

#[test]
fn lists_models_with_properties_and_no_names_or_versions() {
    let dir = tempfile::tempdir().unwrap();
    let registry = dir.path().join("registry");
    let path = dir.path().join("model.json");
    success(&registry, &["init"]);
    write_record(
        &path,
        "model:opaque",
        serde_json::from_str(
            r#"{"arch":"yolox","model_size":"nano","input_width":960,"input_height":960,"format":"onnx"}"#,
        )
        .unwrap(),
        None,
    );
    success(&registry, &["add", path.to_str().unwrap()]);
    success(&registry, &["publish"]);

    let list = success(&registry, &["models"]);
    let columns = list.lines().next().unwrap();
    assert!(columns.starts_with("ARCH  ") && columns.contains("MODEL SIZE"));
    assert!(!columns.contains("VERSION") && !columns.contains("VARIANT"));
    assert!(list.contains("yolox"));
    assert!(list.contains("nano") && list.contains("960x960") && list.contains("model:opaque"));
    #[cfg(feature = "sql")]
    {
        let sql = "SELECT _artim_id, name, version FROM models WHERE arch = 'yolox' AND model_size = 'nano' AND input_width = 960 AND format = 'onnx'";
        let result: serde_json::Value =
            serde_json::from_str(&success(&registry, &["sql", sql])).unwrap();
        assert_eq!(
            result["rows"],
            serde_json::json!([["model:opaque", null, null]])
        );
    }
}

#[cfg(feature = "sql")]
#[test]
fn exports_snapshot_database_schema() {
    let dir = tempfile::tempdir().unwrap();
    let registry = dir.path().join("registry");
    let model_path = dir.path().join("model.json");
    success(&registry, &["init"]);
    let empty = success(&registry, &["publish"]);
    let empty_snapshot = empty.split_whitespace().next().unwrap();
    for (id, fields) in [
        ("model:a", r#"{"quantization":"Q4","enabled":true}"#),
        ("model:b", r#"{"quantization":8}"#),
    ] {
        write_record(&model_path, id, serde_json::from_str(fields).unwrap(), None);
        success(&registry, &["add", model_path.to_str().unwrap()]);
    }
    success(&registry, &["publish"]);
    let output = success(&registry, &["schema", "db"]);
    let db: serde_json::Value = serde_json::from_str(&output).unwrap();
    assert_eq!(db["version"], 1);
    let cols = &db["tables"]["models"]["columns"];
    assert_eq!(
        cols["quantization"]["types"],
        serde_json::json!(["integer", "string"])
    );
    assert_eq!(cols["enabled"]["optional"], true);
    assert_eq!(
        db["tables"]["model_files"]["columns"]["path"]["types"],
        serde_json::json!(["string"])
    );
    let history = success(&registry, &["schema", "db", "--snapshot", empty_snapshot]);
    let history: serde_json::Value = serde_json::from_str(&history).unwrap();
    assert_eq!(history["snapshot_id"], empty_snapshot);
    assert!(
        history["tables"]["models"]["columns"]
            .get("quantization")
            .is_none()
    );
}

#[cfg(feature = "sql")]
#[test]
#[ignore = "reads public Hugging Face metadata and small Git files"]
fn imports_huggingface_variants_under_one_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let registry = dir.path().join("registry");
    let manifest =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/all-minilm-l6-v2/artim.toml");
    success(&registry, &["init"]);
    success(&registry, &["import", manifest.to_str().unwrap()]);
    success(&registry, &["publish"]);
    let query = "SELECT m.format, m.precision, f.path, f.digest, f.uri
        FROM models AS m JOIN model_files AS f ON m._artim_id = f.model_id
        WHERE m.source_checkpoint_id = 'sentence-transformers/all-MiniLM-L6-v2@1110a243fdf4706b3f48f1d95db1a4f5529b4d41'
        ORDER BY m.format, m.precision, f.path";
    let result: serde_json::Value =
        serde_json::from_str(&success(&registry, &["sql", query])).unwrap();
    let rows = result["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 30);
    let expected = [
        ("onnx", "fp32", "onnx/model.onnx"),
        ("onnx", "int8", "onnx/model_qint8_avx512_vnni.onnx"),
        ("safetensors", "fp32", "model.safetensors"),
    ];
    let mut common = None;
    let mut weights = std::collections::HashSet::new();
    for (rows, (format, precision, path)) in rows.as_chunks::<10>().0.iter().zip(expected) {
        assert!(
            rows.iter()
                .all(|row| row[0] == format && row[1] == precision)
        );
        let weight = rows.iter().find(|row| row[2] == path).unwrap();
        assert!(weights.insert(weight[3].as_str().unwrap()));
        let files: Vec<_> = rows
            .iter()
            .filter(|row| row[2] != path)
            .map(|row| row.as_array().unwrap()[2..].to_vec())
            .collect();
        assert!(files.iter().any(|file| file[0] == "tokenizer.json"));
        assert_eq!(&files, common.get_or_insert_with(|| files.clone()));
    }
}

#[cfg(feature = "sql")]
#[test]
fn sql_queries_the_pinned_catalog_and_rejects_writes() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let path = directory.path().join("model.json");
    success(&registry, &["init"]);
    write_model(&path, "first", "int8");
    success(&registry, &["add", path.to_str().unwrap()]);
    let published = success(&registry, &["publish"]);
    let first = published.split_whitespace().next().unwrap();

    write_record(
        &path,
        "second",
        serde_json::from_str(
            r#"{"name":"second","input_width":960,"format":"onnx","dynamic_batch":true}"#,
        )
        .unwrap(),
        None,
    );
    success(&registry, &["add", path.to_str().unwrap()]);
    success(&registry, &["publish"]);

    let statement = "SELECT _artim_id, dynamic_batch FROM models WHERE input_width >= 960 ORDER BY _artim_release_seq";
    let query = |args: &[&str]| -> serde_json::Value {
        serde_json::from_str(&success(&registry, args)).unwrap()
    };
    assert_eq!(
        query(&["sql", statement])["rows"],
        serde_json::json!([["first", null], ["second", 1]])
    );
    assert_eq!(
        query(&[
            "sql",
            "SELECT _artim_id FROM models WHERE input_width >= 960",
            "--snapshot",
            first
        ])["rows"],
        serde_json::json!([["first"]])
    );
    // Only fields present in the pinned snapshot are projected by SQLite.
    let missing = artim(&registry, &["sql", statement, "--snapshot", first]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("no such column: dynamic_batch"));
    for sql in [
        "DELETE FROM models",
        "SELECT * FROM models; DROP TABLE models",
    ] {
        let rejected = artim(&registry, &["sql", sql]);
        assert!(!rejected.status.success());
        assert!(String::from_utf8_lossy(&rejected.stderr).contains("one read-only SELECT"));
    }
}

#[cfg(all(feature = "s3", feature = "sql"))]
#[test]
#[ignore = "requires explicit ARTIM_TEST_S3_TARGET and writes to a unique child prefix"]
fn publishes_and_queries_s3_snapshot_history() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let model = directory.path().join("model.json");
    let target = std::env::var("ARTIM_TEST_S3_TARGET").unwrap();
    let target = format!(
        "{}/{}",
        target.trim_end_matches('/'),
        directory.path().file_name().unwrap().to_string_lossy()
    );
    success(&registry, &["init"]);
    write_model(&model, "first", "int8");
    success(&registry, &["add", model.to_str().unwrap()]);
    let snapshot = success(&registry, &["publish"]);
    let first = snapshot.split_whitespace().next().unwrap();
    write_model(&model, "second", "fp16");
    success(&registry, &["add", model.to_str().unwrap()]);
    success(&registry, &["publish-s3", &target]);
    success(&registry, &["publish-s3", &target]);
    let sql = "SELECT name FROM models ORDER BY _artim_release_seq";
    let both: serde_json::Value =
        serde_json::from_str(&success(&registry, &["sql", sql, "--from", &target])).unwrap();
    let older: serde_json::Value = serde_json::from_str(&success(
        &registry,
        &["sql", sql, "--from", &target, "--snapshot", first],
    ))
    .unwrap();
    assert_eq!(both["rows"], serde_json::json!([["first"], ["second"]]));
    assert_eq!(older["rows"], serde_json::json!([["first"]]));
}

#[test]
fn published_objects_keep_their_json_schema_and_invalid_documents_do_not_advance_head() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let path = directory.path().join("object.json");
    let schema = b"{\n \"type\": \"object\", \"required\": [\"pixel_width\"], \"properties\": {\"pixel_width\": {\"type\": \"integer\"}}\n}\n";
    success(&registry, &["init"]);
    let write_object = |id: &str, document: &[u8]| {
        write_record(
            &path,
            id,
            serde_json::from_slice(document).unwrap(),
            Some(std::str::from_utf8(schema).unwrap().into()),
        );
    };
    write_object("image:valid", br#"{"pixel_width":960}"#);
    success(&registry, &["add", path.to_str().unwrap()]);
    success(&registry, &["publish"]);
    assert_eq!(
        success(&registry, &["inspect", "image:valid", "--schema"]).as_bytes(),
        schema
    );
    let before = success(&registry, &["status"]);
    write_object("image:invalid", br#"{"pixel_width":"960"}"#);
    let output = artim(&registry, &["add", path.to_str().unwrap()]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("/pixel_width"));
    assert_eq!(success(&registry, &["status"]), before);
}

#[cfg(feature = "sql")]
#[test]
fn queries_project_defined_json_fields_by_value_type() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let path = directory.path().join("document.json");
    success(&registry, &["init"]);
    for (version, score) in [
        ("number", serde_json::json!(960)),
        ("string", serde_json::json!("960")),
    ] {
        write_record(
            &path,
            &format!("model:demo@{version}"),
            serde_json::from_value(
                serde_json::json!({ "name": "demo", "version": version, "project_score": score }),
            )
            .unwrap(),
            None,
        );
        success(&registry, &["add", path.to_str().unwrap()]);
    }
    success(&registry, &["publish"]);
    for (filter, version) in [
        ("project_score = 960", "number"),
        ("project_score = '960'", "string"),
    ] {
        let sql = format!("SELECT version FROM models WHERE {filter}");
        let output = success(&registry, &["sql", &sql]);
        let result: serde_json::Value = serde_json::from_str(&output).unwrap();
        assert_eq!(result["rows"], serde_json::json!([[version]]));
    }
}

#[test]
fn models_match_literal_versions_and_compare_semver_precedence() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let path = directory.path().join("model.json");
    success(&registry, &["init"]);
    for version in [
        "1.2",
        "1.10",
        "1.10.0+build",
        "1.10.0-rc.1",
        "1.11.0-rc.1",
        "nano-960",
    ] {
        write_record(
            &path,
            &format!("model:demo@{version}"),
            serde_json::from_value(serde_json::json!({ "name": "demo", "version": version }))
                .unwrap(),
            None,
        );
        success(&registry, &["add", path.to_str().unwrap()]);
    }
    let published = success(&registry, &["publish"]);
    let snapshot = published.split_whitespace().next().unwrap();
    let versions = |flag: &str, version: &str| {
        let output = success(
            &registry,
            &["models", "--name", "demo", "--json", flag, version],
        );
        let listing: serde_json::Value = serde_json::from_str(&output).unwrap();
        assert_eq!(listing["snapshot_id"], snapshot);
        let documents = listing["models"].as_array().unwrap();
        let mut versions: Vec<_> = documents
            .iter()
            .map(|row| {
                let version = row["artifact"]["version"].as_str().unwrap();
                assert_eq!(row["id"], format!("model:demo@{version}"));
                version.to_owned()
            })
            .collect();
        versions.sort();
        versions
    };
    assert_eq!(
        versions("--min-version", "v1.10"),
        ["1.10", "1.10.0+build", "1.11.0-rc.1"]
    );
    assert_eq!(versions("--version", "1.10"), ["1.10"]);
    assert_eq!(versions("--version", "nano-960"), ["nano-960"]);
    assert!(versions("--version", "1.10.0").is_empty());
}

#[test]
fn group_manifest_pins_exact_ids_and_rejects_missing_members() {
    use artim_core::{ArtifactFile, BlobRef};

    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let object = directory.path().join("model.json");
    success(&registry, &["init"]);
    let group = directory.path().join("group.json");
    let group_path = group.to_str().unwrap();
    let mut manifest = serde_json::json!({
        "mode": "vision",
        "runtime": { "name": "llama.cpp" },
        "members": [
            { "name": "llm", "model_id": "model:two", "entrypoint": "model.gguf" },
            { "name": "llm", "model_id": "model:one" }
        ]
    });
    std::fs::write(&group, manifest.to_string()).unwrap();
    let duplicate = artim(&registry, &["add-group", "group:invalid", group_path]);
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("member names must be unique"));

    manifest["members"][1]["name"] = "vision".into();
    std::fs::write(&group, manifest.to_string()).unwrap();
    success(&registry, &["add-group", "group:runtime", group_path]);
    let publish = artim(&registry, &["publish"]);
    assert!(!publish.status.success());
    assert!(String::from_utf8_lossy(&publish.stderr).contains("references missing model"));
    assert!(!registry.join("HEAD").exists());

    for id in ["model:one", "model:two"] {
        let model = Model {
            files: vec![ArtifactFile {
                path: "model.gguf".into(),
                blob: BlobRef {
                    digests: vec![artim_core::sha256(b"test")],
                    size: 4,
                    uris: vec!["https://example.invalid/model.gguf".into()],
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        write_record(&object, id, model, None);
        success(&registry, &["add", object.to_str().unwrap()]);
    }
    success(&registry, &["publish"]);
    let stored: serde_json::Value =
        serde_json::from_str(&success(&registry, &["inspect", "group:runtime"])).unwrap();
    assert_eq!(stored["members"], manifest["members"]);
    let groups: serde_json::Value = serde_json::from_str(&success(&registry, &["groups"])).unwrap();
    assert_eq!(groups[0]["group_id"], "group:runtime");
    assert_eq!(groups[0]["mode"], "vision");
    assert_eq!(groups[0]["runtime"]["name"], "llama.cpp");
    let plan: serde_json::Value =
        serde_json::from_str(&success(&registry, &["plan", "--group", "group:runtime"])).unwrap();
    assert_eq!(plan["snapshot_id"], groups[0]["snapshot_id"]);
    let listing: serde_json::Value =
        serde_json::from_str(&success(&registry, &["groups", "--json"])).unwrap();
    assert_eq!(listing["groups"], groups);
    assert_eq!(listing["snapshot_id"], plan["snapshot_id"]);
    let compact_plan: serde_json::Value = serde_json::from_str(&success(
        &registry,
        &["plan", "--group", "group:runtime", "--json"],
    ))
    .unwrap();
    assert_eq!(compact_plan, plan);
    let inspected: serde_json::Value =
        serde_json::from_str(&success(&registry, &["inspect", "group:runtime", "--json"])).unwrap();
    assert_eq!(inspected["id"], "group:runtime");
    assert_eq!(inspected["snapshot_id"], plan["snapshot_id"]);
    assert_eq!(inspected["kind"], "group");
    assert_eq!(inspected["manifest"], stored);
    assert!(inspected["published_at"].as_str().unwrap().ends_with('Z'));
    assert_eq!(plan["total_bytes"], 8);
    assert_eq!(plan["components"][0]["entrypoint"], "llm/model.gguf");
    assert_eq!(plan["components"][1]["entrypoint"], "vision");
    assert_eq!(
        plan["components"][1]["files"][0]["path"],
        "vision/model.gguf"
    );

    let conflict = artim(
        &registry,
        &["pull", "--group", "group:runtime", "--id", "model:one"],
    );
    assert!(!conflict.status.success());
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("provide exactly one selector"));

    let head = std::fs::read(registry.join("HEAD")).unwrap();
    manifest["members"][0]["entrypoint"] = "../model.gguf".into();
    std::fs::write(&group, manifest.to_string()).unwrap();
    success(&registry, &["add-group", "group:wrong-path", group_path]);
    let rejected = artim(&registry, &["publish"]);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("entrypoint within them"));
    assert_eq!(std::fs::read(registry.join("HEAD")).unwrap(), head);
}

#[test]
fn local_cli_runs_the_complete_snapshot_workflow() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let first_object = directory.path().join("first.json");
    let second_object = directory.path().join("second.json");
    write_model(&first_object, "model:one", "int8");
    write_model(&second_object, "model:two", "fp16");

    assert!(success(&registry, &["init"]).contains("initialized"));
    success(&registry, &["add", first_object.to_str().unwrap()]);
    success(&registry, &["add", second_object.to_str().unwrap()]);
    let publication = success(&registry, &["publish"]);
    let snapshot = publication.split_whitespace().next().unwrap().to_owned();
    assert!(publication.contains("sequence=1"));
    assert!(success(&registry, &["status"]).contains("sequence=1"));
    let status: serde_json::Value =
        serde_json::from_str(&success(&registry, &["status", "--json"])).unwrap();
    assert_eq!(status["snapshot_id"], snapshot);
    assert_eq!(status["sequence"], 1);
    assert!(status["published_at"].as_str().unwrap().ends_with('Z'));
    let summary = success(
        &registry,
        &["models", "--name", "model:one", "--version", "1.0.0"],
    );
    assert!(summary.contains("DOWNLOAD"));
    assert!(summary.contains("model:one"));
    assert!(summary.contains("960x960"));
    assert!(!summary.contains("model:two"));

    assert!(success(&registry, &["inspect", "model:one"]).contains("model:one"));
    let inspected: serde_json::Value =
        serde_json::from_str(&success(&registry, &["inspect", "model:one", "--json"])).unwrap();
    assert_eq!(inspected["id"], "model:one");
    assert_eq!(inspected["kind"], "model");
    assert_eq!(inspected["snapshot_id"], snapshot);
    assert_eq!(inspected["artifact"]["precision"], "int8");
    assert_eq!(inspected["published_at"], status["published_at"]);
    #[cfg(feature = "sql")]
    {
        let sql = "SELECT _artim_published_at FROM models WHERE _artim_published_at >= '2000-01-01T00:00:00.000000000Z'";
        let result: serde_json::Value =
            serde_json::from_str(&success(&registry, &["sql", sql])).unwrap();
        let rows = result["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        for row in rows {
            let time = row[0].as_str().unwrap();
            assert_eq!(time.len(), 30);
            assert!(time.ends_with('Z'));
        }
    }

    let third_object = directory.path().join("third.json");
    write_model(&third_object, "model:three", "int8");
    success(&registry, &["add", third_object.to_str().unwrap()]);
    assert!(success(&registry, &["publish"]).contains("sequence=2"));
    assert!(success(&registry, &["models"]).contains("model:three"));
    let historical = success(&registry, &["models", "--snapshot", &snapshot]);
    assert!(historical.contains("model:one"));
    assert!(historical.contains("model:two"));
    assert!(!historical.contains("model:three"));
    let historical: serde_json::Value = serde_json::from_str(&success(
        &registry,
        &["models", "--snapshot", &snapshot, "--json"],
    ))
    .unwrap();
    assert_eq!(historical["snapshot_id"], snapshot);
    assert_eq!(historical["models"].as_array().unwrap().len(), 2);
    assert_eq!(
        historical["models"][0]["published_at"],
        status["published_at"]
    );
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

    let candidates = command(&["__complete_word__", "--shell", "fish", "--line", "artim mo"]);
    assert!(
        candidates
            .lines()
            .any(|line| line.split('\t').next() == Some("models"))
    );
}

#[test]
fn cli_rejects_invalid_or_conflicting_version_filters() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let output = artim(&registry, &["models", "--min-version", "nano-960"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid minimum version"));

    let output = artim(
        &registry,
        &["models", "--version", "1.0", "--min-version", "1.0"],
    );
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("choose either"));
}

#[cfg(not(feature = "sql"))]
#[test]
fn sql_command_requires_the_sql_feature() {
    let directory = tempfile::tempdir().unwrap();
    let output = artim(directory.path(), &["--help"]);
    assert!(output.status.success());
    assert!(
        !String::from_utf8_lossy(&output.stdout)
            .lines()
            .any(|line| line.trim_start().starts_with("sql "))
    );
}

#[test]
fn hf_import_requires_an_explicit_runtime_manifest_before_network_access() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    success(&registry, &["init"]);
    let output = artim(
        &registry,
        &[
            "import-hf",
            "owner/repository",
            "--name",
            "model",
            "--version",
            "1.0",
        ],
    );
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("requires at least one file"),
        "unexpected error: {}",
        String::from_utf8_lossy(&output.stderr)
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
        .arg("init")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "artim init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(registry.join("staging").is_dir());
}

#[test]
fn project_import_rejects_an_empty_file_manifest_before_network_access() {
    let directory = tempfile::tempdir().unwrap();
    let registry = directory.path().join("registry");
    let manifest = directory.path().join("artim.toml");
    success(&registry, &["init"]);
    std::fs::write(
        &manifest,
        r#"
schema = 1

[[models]]
source = "hf://owner/repository@main"
name = "empty"
version = "1.0.0"
files = []
"#,
    )
    .unwrap();
    let output = artim(&registry, &["import", manifest.to_str().unwrap()]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("has no files"),
        "unexpected error: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn cli_generates_manifest_and_config_json_schemas() {
    for (kind, required_property) in [("manifest", "artifacts"), ("config", "registry")] {
        let output = Command::new(env!("CARGO_BIN_EXE_artim"))
            .args(["schema", kind])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "schema {kind} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let schema: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(schema["properties"].get(required_property).is_some());
    }
}

#[test]
fn publishes_lists_and_installs_non_model_artifacts() {
    use serde_json::{Value, json};
    let dir = tempfile::tempdir().unwrap();
    let registry = dir.path().join("registry");
    let payload = dir.path().join("payload");
    let manifest = dir.path().join("record.json");
    let group = dir.path().join("group.json");
    success(&registry, &["init"]);
    write_model(&manifest, "model:base", "int8");
    success(&registry, &["add", manifest.to_str().unwrap()]);
    let first = success(&registry, &["publish"]);
    let first = first.split_whitespace().next().unwrap();

    std::fs::write(&payload, b"optimizer state").unwrap();
    let blob: Value = serde_json::from_str(&success(
        &registry,
        &["store-blob", payload.to_str().unwrap()],
    ))
    .unwrap();
    for (id, kind, name) in [
        ("checkpoint:training@1.2", "checkpoint", "training"),
        ("dataset:training@1.2", "dataset", "training-data"),
    ] {
        std::fs::write(
            &manifest,
            serde_json::to_vec(&json!({
                "id": id,
                "artifact": {
                    "kind": kind, "name": name, "version": "1.2",
                    "step": 400, "files": [{ "path": "state.bin", "blob": &blob }]
                }
            }))
            .unwrap(),
        )
        .unwrap();
        success(&registry, &["add", manifest.to_str().unwrap()]);
    }

    std::fs::write(
        &group,
        r#"{"mode":"resume","runtime":{"name":"trainer"},"members":[{"name":"checkpoint","artifact_id":"checkpoint:training@1.2","entrypoint":"state.bin"}]}"#,
    )
    .unwrap();
    success(
        &registry,
        &["add-group", "group:resume", group.to_str().unwrap()],
    );
    success(&registry, &["publish"]);

    let output =
        |args: &[&str]| -> Value { serde_json::from_str(&success(&registry, args)).unwrap() };
    let listing = output(&["list", "--json"]);
    assert_eq!(listing["records"].as_array().unwrap().len(), 4);
    assert_eq!(
        output(&["models", "--json"])["models"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let checkpoint = output(&[
        "list",
        "--kind",
        "checkpoint",
        "--min-version",
        "1.1",
        "--json",
    ]);
    assert_eq!(checkpoint["records"][0]["id"], "checkpoint:training@1.2");
    assert_eq!(checkpoint["records"][0]["artifact"]["step"], 400);
    assert_eq!(checkpoint["records"][0]["size"], 15);
    assert_eq!(
        output(&["list", "--snapshot", first, "--json"])["records"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let inspected = output(&["inspect", "checkpoint:training@1.2", "--json"]);
    assert_eq!(inspected["kind"], "checkpoint");
    assert_eq!(inspected["artifact"]["files"][0]["path"], "state.bin");
    let destination = dir.path().join("installed");
    let installed = output(&[
        "pull",
        "training@1.2",
        "--output",
        destination.to_str().unwrap(),
        "--json",
    ]);
    assert_eq!(installed["kind"], "checkpoint");
    assert_eq!(
        std::fs::read(destination.join("state.bin")).unwrap(),
        b"optimizer state"
    );
    let destination = dir.path().join("installed-group");
    let installed = output(&[
        "pull",
        "--id",
        "group:resume",
        "--output",
        destination.to_str().unwrap(),
        "--json",
    ]);
    assert_eq!(installed["kind"], "group");
    assert_eq!(
        std::fs::read(destination.join("checkpoint/state.bin")).unwrap(),
        b"optimizer state"
    );

    #[cfg(feature = "sql")]
    {
        let query = "SELECT a._artim_id, a.kind, a.step, f.path FROM artifacts AS a JOIN artifact_files AS f ON a._artim_id = f.artifact_id WHERE a.kind = 'checkpoint'";
        assert_eq!(
            output(&["sql", query])["rows"],
            json!([["checkpoint:training@1.2", "checkpoint", 400, "state.bin"]])
        );
        let schema = output(&["schema", "db"]);
        assert_eq!(
            schema["tables"]["artifacts"]["columns"]["kind"]["optional"],
            false
        );
        assert_eq!(
            schema["tables"]["artifact_files"]["columns"]["artifact_id"]["optional"],
            false
        );
    }

    success(&registry, &["remove", "dataset:training@1.2"]);
    success(&registry, &["publish"]);
    assert_eq!(
        output(&["list", "--kind", "dataset", "--json"])["records"],
        json!([])
    );
    assert_eq!(
        output(&["list", "--kind", "checkpoint", "--json"])["records"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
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
    for command in ["init", "publish", "gc"] {
        let denied = artim(&root, &[command]);
        assert!(!denied.status.success());
        assert!(String::from_utf8_lossy(&denied.stderr).contains("artim local"));
    }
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
