use common::usage::UsageMeter;
use tracing::{debug, warn};

/// The vector of a text (Amazon Bedrock Titan Embeddings v2), metered and
/// billed to CoderHelm (`common::embed`). The engine itself is given no
/// embedder: a learning is stored with the vector made here.
pub async fn embed_async(
    client: &aws_sdk_bedrockruntime::Client,
    meter: &UsageMeter,
    text: &str,
) -> Result<Vec<f32>, String> {
    let embedding = common::embed::titan_embed(client, meter, text).await?;
    if embedding.len() != common::embed::DIMENSIONS {
        warn!(
            got = embedding.len(),
            "Unexpected embedding dimensions from Titan"
        );
        return Err(format!("a vector of {} numbers", embedding.len()));
    }
    debug!(dims = embedding.len(), "Generated Bedrock embedding");
    Ok(embedding)
}
