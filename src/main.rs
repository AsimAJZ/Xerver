use tokio::{io::{AsyncWriteExt, BufReader, AsyncBufReadExt}, net::{TcpListener, TcpStream}};
use std::io;
use std::net::SocketAddr;
use tokio::sync::broadcast::{channel, Sender};

const ADDRESS: &str = "127.0.0.1:8080";
const CHANNEL_CAPACITY: usize = 64;

#[derive(Clone)]
struct ChatMessage {
    message: String,
    sender: SocketAddr
}

async fn handle_client(stream: TcpStream, addr: SocketAddr, tx: Sender<ChatMessage>) -> io::Result<()>{
    let mut rx = tx.subscribe();
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    loop {
        tokio::select! {
            result = reader.read_line(&mut line) => {
                let byte_read = result?;
                if byte_read == 0 {
                    break;
                }
                let formatted_msg = format!("[{addr}]: {line}");
                let _ = tx.send(ChatMessage {message: formatted_msg, sender: addr,});
                line.clear();
            }
            result = rx.recv() => {
                match result {
                    Ok(ChatMessage { message, sender }) => {
                        if sender != addr {
                            writer.write_all(message.as_bytes()).await?;
                        }
                    }
                    Err(_) => break,
                }
            }

        }
    }
    println!("Client disconnected: {addr}");
    Ok(())
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let listener = TcpListener::bind(ADDRESS).await?;

    println!("Listening at port: {ADDRESS}");

    let (tx, _rx) = channel::<ChatMessage>(CHANNEL_CAPACITY);

    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, addr) = result?;
                println!("Client connected: {addr}");
                let tx = tx.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_client(stream, addr, tx).await {
                        eprintln!("Error with client {addr}, err = {e}");
                    }
                });
            }

            _ = tokio::signal::ctrl_c() => {
                println!("Shutting down Xerver...");
                break;
            }
        }
    }
    Ok(())
}