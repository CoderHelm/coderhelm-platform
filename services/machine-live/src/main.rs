//! `coderhelm-live [address] [repository folder]`: serves a held machine's
//! terminal until the machine ends.

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let at = args.next().unwrap_or_else(|| "0.0.0.0:7681".into());
    let repo = args.next().unwrap_or_else(|| "/workspace/repo".into());
    let listener = tokio::net::TcpListener::bind(&at).await?;
    axum::serve(listener, machine_live::app(repo.into())).await
}
