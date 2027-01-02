use tokio::net::{TcpListener, TcpStream};
use std::io;
use std::net::SocketAddr;
use tokio::sync::broadcast::{channel, Sender};
use tokio_tungstenite::tungstenite::{Message, Result};
use futures_util::{SinkExt, StreamExt};

const ADDRESS: &str = "127.0.0.1:8080";
const CHANNEL_CAPACITY: usize = 64;

#[derive(Clone)]
struct ChatMessage {
    message: String,
    sender: SocketAddr
}

async fn handle_client(stream: TcpStream, addr: SocketAddr, tx: Sender<ChatMessage>) -> Result<()> {
    let ws_stream = tokio_tungstenite::accept_async(stream).await?;
    let mut rx = tx.subscribe();
    let (mut writer, mut reader) = ws_stream.split();

    loop {
        tokio::select! {
            result = reader.next() => {
                match result {
                    Some(Ok(Message::Text(text))) => {
                        println!("Client {addr}: sent a message");
                        let formatted_msg = format!("[{addr}]: {text}");
                        let _ = tx.send(ChatMessage {message: formatted_msg, sender: addr,});
                    },
                    None => break,
                    Some(Ok(Message::Close(_))) => break,
                    Some(Err(e)) => {
                        eprintln!("Error: Reading messages, err = {e}");
                        break;
                    },
                    Some(Ok(_)) => {},
                }
            }
            result = rx.recv() => {
                match result {
                    Ok(ChatMessage { message, sender }) => {
                        if sender != addr {
                            writer.send(Message::text(message)).await?;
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