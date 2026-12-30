use tokio::net::TcpListener;
use std::io;

#[tokio::main]
async fn main() -> io::Result<()> {
    let address = "127.0.0.1:8080";

    let listener = TcpListener::bind(address).await?;

    let (_stream, addr) = listener.accept().await?;
    println!("Client address: {}", addr);

    Ok(())
}