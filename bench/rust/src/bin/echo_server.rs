//! Stock tungstenite echo server: thread per connection, default WebSocketConfig, and `send()`
//! (write + flush) per reply. The Blood example is deliberately tuned (dedicated poller, batched
//! output); see README's e2e caveat — this is not a library-only comparison.
use std::net::TcpListener;
use std::thread;
use tungstenite::{accept, Message};

fn main() {
    let mut args = std::env::args().skip(1);
    let port: u16 = args.next().and_then(|s| s.parse().ok()).unwrap_or(9001);
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("bind");
    eprintln!("rust_echo: ws://127.0.0.1:{port}/ws");
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        thread::spawn(move || {
            let _ = stream.set_nodelay(true);
            let Ok(mut ws) = accept(stream) else { return };
            loop {
                match ws.read() {
                    Ok(Message::Text(t)) => {
                        if ws.send(Message::Text(t)).is_err() { break; }
                    }
                    Ok(Message::Binary(b)) => {
                        if ws.send(Message::Binary(b)).is_err() { break; }
                    }
                    Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                    Ok(Message::Close(_)) => { let _ = ws.flush(); break; }
                    Ok(Message::Frame(_)) => {}
                    Err(tungstenite::Error::ConnectionClosed) | Err(tungstenite::Error::AlreadyClosed) => break,
                    Err(_) => break,
                }
            }
        });
    }
}
