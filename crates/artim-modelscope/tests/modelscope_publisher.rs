use artim_core::{Model, ModelRecord};
use artim_modelscope::{ModelScopeCheckout, ModelScopePublisher};
use artim_writer::RegistryWriter;

fn model_object(id: &str) -> ModelRecord {
    let model = Model {
        name: id.into(),
        precision: "int8".into(),
        framework: "burn".into(),
        ..Default::default()
    };
    ModelRecord {
        id: id.into(),
        artifact: model,
        schema: None,
        published_at: None,
    }
}

/// Writes commits to a real ModelScope repository and is therefore ignored by default.
///
/// Required: `MODELSCOPE_API_TOKEN`, `ARTIM_MODELSCOPE_REPO`.
/// Optional: `ARTIM_MODELSCOPE_PROXY` (for example `http://127.0.0.1:7890`).
#[tokio::test]
#[ignore = "writes commits to a real ModelScope repository"]
async fn publishes_and_reads_stable_commit_pinned_snapshots() {
    let _ = dotenvy::dotenv();
    let token = std::env::var("MODELSCOPE_API_TOKEN").expect("MODELSCOPE_API_TOKEN must be set");
    let repository =
        std::env::var("ARTIM_MODELSCOPE_REPO").expect("ARTIM_MODELSCOPE_REPO must be set");
    let proxy = std::env::var("ARTIM_MODELSCOPE_PROXY").ok();
    let directory = tempfile::tempdir().unwrap();
    let writer_root = directory.path().join("writer");
    let first_reader_root = directory.path().join("reader-first");
    let second_reader_root = directory.path().join("reader-second");
    let branch_reader_root = directory.path().join("reader-branch");
    let registry = RegistryWriter::init(&writer_root).await.unwrap();

    registry
        .stage_model(model_object("model:modelscope-v1"))
        .await
        .unwrap();
    let first_snapshot = registry.publish().await.unwrap();
    let prefix = format!("artim-integration-test/{}", first_snapshot.snapshot_id);
    let mut publisher = ModelScopePublisher::new(&writer_root, &repository, &token).prefix(&prefix);
    if let Some(proxy) = &proxy {
        publisher = publisher.proxy(proxy);
    }
    let first_publication = publisher.publish(&first_snapshot).await.unwrap();

    let mut first_checkout =
        ModelScopeCheckout::new(&first_reader_root, &repository, Some(token.clone()))
            .revision(&first_publication.commit_id)
            .prefix(&prefix);
    if let Some(proxy) = &proxy {
        first_checkout = first_checkout.proxy(proxy);
    }
    let first_reader = first_checkout.reader().await.unwrap();
    assert_eq!(
        first_reader.snapshot().snapshot_id,
        first_snapshot.snapshot_id
    );
    assert_eq!(
        first_reader
            .get("model:modelscope-v1")
            .await
            .unwrap()
            .unwrap()
            .id,
        "model:modelscope-v1"
    );

    registry
        .stage_model(model_object("model:modelscope-v2"))
        .await
        .unwrap();
    let second_snapshot = registry.publish().await.unwrap();
    let second_publication = publisher.publish(&second_snapshot).await.unwrap();
    let mut second_checkout =
        ModelScopeCheckout::new(&second_reader_root, &repository, Some(token))
            .revision(&second_publication.commit_id)
            .prefix(&prefix);
    if let Some(proxy) = proxy {
        second_checkout = second_checkout.proxy(proxy);
    }
    let second_reader = second_checkout.reader().await.unwrap();

    assert!(
        first_reader
            .get("model:modelscope-v2")
            .await
            .unwrap()
            .is_none(),
        "the first commit-pinned reader must retain its historical view"
    );
    assert!(
        second_reader
            .get("model:modelscope-v2")
            .await
            .unwrap()
            .is_some(),
        "the second snapshot must expose the newly published object"
    );

    let mut branch_checkout = ModelScopeCheckout::new(&branch_reader_root, repository, None)
        .revision("master")
        .prefix(&prefix);
    if let Ok(proxy) = std::env::var("ARTIM_MODELSCOPE_PROXY") {
        branch_checkout = branch_checkout.proxy(proxy);
    }
    let branch_reader = branch_checkout.reader().await.unwrap();
    assert_eq!(
        branch_reader.snapshot().snapshot_id,
        second_snapshot.snapshot_id,
        "branch resolution must pin the commit containing the second snapshot"
    );
}
