use artim_core::{Model, ModelRecord};
use artim_huggingface::{HuggingFaceCheckout, HuggingFacePublisher};
use artim_writer::RegistryWriter;

fn model_object() -> ModelRecord {
    let model = Model {
        name: "range-test".into(),
        precision: "int8".into(),
        framework: "burn".into(),
        ..Default::default()
    };
    ModelRecord {
        id: "model:range-test".into(),
        artifact: model,
        schema: None,
        published_at: None,
    }
}

/// This test writes a real Hub commit and is therefore both ignored and environment-gated.
///
/// Required: `HF_TOKEN`, `ARTIM_HF_REPO`.
/// Optional: `ARTIM_HF_PROXY` (for example `http://127.0.0.1:7890`).
#[tokio::test]
#[ignore = "writes a commit to a real Hugging Face repository"]
async fn publishes_and_reads_a_commit_pinned_registry() {
    let _ = dotenvy::dotenv();
    let token = std::env::var("HF_TOKEN").expect("HF_TOKEN must be set");
    let repository = std::env::var("ARTIM_HF_REPO").expect("ARTIM_HF_REPO must be set");
    let proxy = std::env::var("ARTIM_HF_PROXY").ok();
    let directory = tempfile::tempdir().unwrap();
    let writer_root = directory.path().join("writer");
    let reader_root = directory.path().join("reader");
    let registry = RegistryWriter::init(&writer_root).await.unwrap();
    registry.stage_model(model_object()).await.unwrap();
    let snapshot = registry.publish().await.unwrap();

    let mut publisher = HuggingFacePublisher::new(&writer_root, &repository, &token)
        .prefix(format!("artim-integration-test/{}", snapshot.snapshot_id))
        .cache_dir(directory.path().join("publisher-cache"));
    if let Some(proxy) = &proxy {
        publisher = publisher.proxy(proxy);
    }
    let publication = publisher.publish(&snapshot, None).await.unwrap();

    let mut checkout = HuggingFaceCheckout::new(&reader_root, repository, Some(token))
        .revision(&publication.commit_oid)
        .prefix(format!("artim-integration-test/{}", snapshot.snapshot_id))
        .cache_dir(directory.path().join("reader-cache"));
    if let Some(proxy) = proxy {
        checkout = checkout.proxy(proxy);
    }
    let reader = checkout.reader().await.unwrap();
    assert_eq!(reader.snapshot().snapshot_id, snapshot.snapshot_id);
    assert_eq!(
        reader.get("model:range-test").await.unwrap().unwrap().id,
        "model:range-test"
    );

    let error = publisher
        .publish(&snapshot, Some("0000000000000000000000000000000000000000"))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        artim_huggingface::Error::PublishConflict { .. }
    ));
}
