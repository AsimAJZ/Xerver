use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener}};
use std::io;

#[tokio::main]
async fn main() -> io::Result<()> {
    let address = "127.0.0.1:8080";

    let listener = TcpListener::bind(address).await?;
    let mut buff = [0u8; 64];

    println!("Listening at port: {address}");
    let (mut stream, _addr) = listener.accept().await?;

    loop {
        let n = match stream.read(&mut buff).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) => {
                eprintln!("Error: failed to read data, err = {e:?}");
                break;
            }
        };

        let _write = match stream.write_all(&buff[0..n]).await {
            Ok(()) => (),
            Err(e) => {
                eprintln!("Error: failed to write back to client, err = {e:?}");
                break;
            }
        };
        let text = String::from_utf8_lossy(&buff[0..n]);
        print!("{}", text);
    }
    Ok(())
}