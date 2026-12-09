use artim_huggingface::{HuggingFaceModelImportSpec, HuggingFaceModelImporter};

#[tokio::test]
#[ignore = "reads tokenizer files at two public Hugging Face revisions"]
async fn unchanged_tokenizer_keeps_its_digest_across_pinned_revisions() {
    let mut blobs = Vec::new();
    for revision in [
        "1110a243fdf4706b3f48f1d95db1a4f5529b4d41",
        "03b24027b56fc13a895539f88b0eeb8393803fa4",
    ] {
        let mut importer = HuggingFaceModelImporter::new("sentence-transformers/all-MiniLM-L6-v2")
            .revision(revision);
        if let Ok(proxy) = std::env::var("ARTIM_HF_PROXY") {
            importer = importer.proxy(proxy);
        }
        let imported = importer
            .import_model(HuggingFaceModelImportSpec {
                object_id: format!("model:{revision}"),
                files: vec!["tokenizer.json".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        let model = imported.object.artifact;
        let blob = &model.files[0].blob;
        assert_eq!(imported.commit_oid, revision);
        assert_eq!(blob.size, 466_247);
        assert_eq!(
            blob.uris,
            [format!(
                "https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/resolve/{revision}/tokenizer.json"
            )]
        );
        blobs.push(blob.clone());
    }
    assert_eq!(blobs[0].digests, blobs[1].digests);
    assert_ne!(blobs[0].uris, blobs[1].uris);
    assert_eq!(
        blobs[0].digests[0].to_string(),
        "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"
    );
}

#[tokio::test]
#[ignore = "reads immutable metadata from the public Anima Hugging Face repository"]
async fn imports_commit_pinned_anima_runtime_without_downloading_weights() {
    let mut importer = HuggingFaceModelImporter::new("circlestone-labs/Anima")
        .revision("6e0b2da2112573380abfb6a1435a60a994b254f2")
        .strip_prefix("split_files");
    if let Ok(proxy) = std::env::var("ARTIM_HF_PROXY") {
        importer = importer.proxy(proxy);
    }
    let imported = importer
        .import_model(HuggingFaceModelImportSpec {
            object_id: "model:anima-turbo@1.1".into(),
            name: "Anima-Turbo".into(),
            version: "1.1".into(),
            precision: "bf16".into(),
            framework: "comfyui".into(),
            description: String::new(),
            release_notes: String::new(),
            files: vec![
                "split_files/diffusion_models/anima-turbo-v1.1.safetensors".into(),
                "split_files/text_encoders/qwen_3_06b_base.safetensors".into(),
                "split_files/vae/qwen_image_vae.safetensors".into(),
            ],
            ..Default::default()
        })
        .await
        .unwrap();

    assert_eq!(
        imported.commit_oid,
        "6e0b2da2112573380abfb6a1435a60a994b254f2"
    );
    let model = imported.object.artifact;
    assert_eq!(model.files.len(), 3);
    assert_eq!(
        model
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect::<Vec<_>>(),
        [
            "diffusion_models/anima-turbo-v1.1.safetensors",
            "text_encoders/qwen_3_06b_base.safetensors",
            "vae/qwen_image_vae.safetensors",
        ]
    );
    assert!(model.files.iter().all(|file| {
        let blob = &file.blob;
        blob.digests.len() == 1
            && blob.uris[0].contains(&format!("/resolve/{}/", imported.commit_oid))
    }));
}
