use tokio::{io::{AsyncWriteExt, BufReader, AsyncBufReadExt}, net::TcpListener};
use std::io;
use std::net::SocketAddr;
use tokio::sync::broadcast::channel;

#[tokio::main]
async fn main() -> io::Result<()> {
    let address = "127.0.0.1:8080";

    let listener = TcpListener::bind(address).await?;

    println!("Listening at port: {address}");

    let (tx, _rx) = channel::<(String, SocketAddr)>(64);
    loop {
        let (stream, addr) = listener.accept().await?;
        println!("Client connected: {addr}");
        let tx = tx.clone();
        let mut rx = tx.subscribe();

        tokio::spawn(async move {
            let (reader, mut writer) = stream.into_split();
            let mut reader = BufReader::new(reader);
            let mut line = String::new();

            loop {
                tokio::select! {
                    result = reader.read_line(&mut line) => {
                        match result {
                            Ok(0) => break,
                            Ok(_) => {
                                let formatted_msg = format!("[{addr}]: {line}");
                                let _ = tx.send((formatted_msg, addr));
                                line.clear();
                            }
                            Err(_) => {
                                eprintln!("Client disconnected.");
                                break;
                            }
                        }
                    }
                    result = rx.recv() => {
                        match result {
                            Ok((msg, sender_addr)) => {
                                if sender_addr != addr {
                                    if writer.write_all(msg.as_bytes()).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Err(_) => break,
                        }
                    }

                }
            }
            println!("Client disconnected: {addr}");
        });
    }
}