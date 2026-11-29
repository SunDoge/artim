use artim_reader::ArtimReader;

#[tokio::main]
async fn main() -> Result<(), artim_reader::Error> {
    let base_url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:8000".into());
    let client = ArtimReader::open(base_url).await?;

    for model in client.list_models().await? {
        println!(
            "{} {} {} bytes ({})",
            model.name, model.version, model.total_size, model.object_id
        );
    }
    Ok(())
}
