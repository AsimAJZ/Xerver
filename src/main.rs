use tokio::net::{TcpListener, TcpStream};
use std::io;
use std::net::SocketAddr;
use tokio::sync::broadcast::{channel, Sender};
use tokio_tungstenite::tungstenite::{Message, Result};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};

const ADDRESS: &str = "127.0.0.1:8080";
const CHANNEL_CAPACITY: usize = 64;

#[derive(Deserialize, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientEvent {
    Join { username: String },
    Chat { text: String },
}
#[derive(Serialize, Clone, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ServerEvent {
    Chat { from: String, text: String },
    System { text: String },
    Error { message: String },
}

#[derive(Clone)]
struct BroadcastMsg {
    event: ServerEvent,
    sender: SocketAddr
}

async fn handle_client(stream: TcpStream, addr: SocketAddr, tx: Sender<BroadcastMsg>) -> Result<()> {
    let ws_stream = tokio_tungstenite::accept_async(stream).await?;
    let mut rx = tx.subscribe();
    let (mut writer, mut reader) = ws_stream.split();
    let mut username = addr.to_string();
    loop {
        tokio::select! {
            result = reader.next() => {
                match result {
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<ClientEvent>(&text) {
                            Ok(ClientEvent::Join { username: new_name }) => {
                                username = new_name;
                                let _ = tx.send(BroadcastMsg {
                                    event: ServerEvent::System { text: format!("{username} joined the server") },
                                    sender: addr
                                });
                            },
                            Ok(ClientEvent::Chat {text}) => {
                                println!("Client {addr}: sent a message");
                                let _ = tx.send(BroadcastMsg { 
                                    event: ServerEvent::Chat { from: username.clone(), text },
                                    sender: addr
                                });
                            },
                            Err(e) => {
                                let err_event = ServerEvent::Error{ message: format!("Invalid payload: {e}")};
                                if let Ok(json) = serde_json::to_string(&err_event) {
                                    writer.send(Message::text(json)).await?;
                                }
                            },
                        }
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
                    Ok(BroadcastMsg { event , sender }) => {
                        if sender != addr 
                            && let Ok(json) = serde_json::to_string(&event) {
                                writer.send(Message::text(json)).await?;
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

    let (tx, _rx) = channel::<BroadcastMsg>(CHANNEL_CAPACITY);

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