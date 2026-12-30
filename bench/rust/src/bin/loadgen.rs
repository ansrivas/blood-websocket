//! End-to-end echo load generator using tungstenite's client:
//! - `lat`: sequential request/response round-trip latency percentiles.
//! - `thr`: pipelined echo throughput on one connection (windowed sends).
//! - `conns`: concurrent-connection throughput (connections warmed up before timing).
//! Throughput is reported in MB/s = 1,000,000 payload bytes echoed per second.
//! Every reply is checked type-, length-, and byte-for-byte against the sent payload.
use std::sync::{Arc, Barrier};
use std::time::Instant;
use tungstenite::{connect, Message};

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx]
}

fn expect_binary(reply: Message, expected: &[u8], context: &str) -> usize {
    match reply {
        Message::Binary(b) => {
            assert_eq!(b.len(), expected.len(), "{context}: echoed length differs");
            assert!(b.as_ref() == expected, "{context}: echoed payload differs");
            b.len()
        }
        other => panic!("{context}: unexpected reply: {other:?}"),
    }
}

fn echo_window(
    ws: &mut tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<std::net::TcpStream>>,
    msg: &Message,
    expected: &[u8],
    count: u64,
) {
    for _ in 0..count {
        ws.send(msg.clone()).expect("warmup send");
    }
    for _ in 0..count {
        let reply = ws.read().expect("warmup read");
        expect_binary(reply, expected, "warmup");
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        eprintln!("usage: loadgen <lat|thr|conns> ...");
        std::process::exit(2);
    }
    match args[1].as_str() {
        "lat" => {
            let url = &args[2];
            let count: u64 = args[3].parse().unwrap_or(5000);
            let size: usize = args[4].parse().unwrap_or(64);
            let (mut ws, _resp) = connect(url).expect("connect");
            let expected = bytes::Bytes::from(vec![0x61u8; size]);
            let msg = Message::Binary(expected.clone());
            for _ in 0..20 {
                ws.send(msg.clone()).unwrap();
                let reply = ws.read().unwrap();
                expect_binary(reply, &expected, "lat warmup");
            }
            let mut samples = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let t0 = Instant::now();
                ws.send(msg.clone()).expect("send");
                let reply = ws.read().expect("read");
                let ns = t0.elapsed().as_nanos() as u64;
                expect_binary(reply, &expected, "lat");
                samples.push(ns);
            }
            let _ = ws.close(None);
            samples.sort_unstable();
            let total: u64 = samples.iter().sum();
            println!(
                "{{\"mode\":\"lat\",\"count\":{count},\"size\":{size},\"min_ns\":{},\"median_ns\":{},\"p95_ns\":{},\"p99_ns\":{},\"mean_ns\":{},\"total_ms\":{:.1}}}",
                samples[0],
                percentile(&samples, 0.5),
                percentile(&samples, 0.95),
                percentile(&samples, 0.99),
                total / samples.len() as u64,
                total as f64 / 1e6
            );
        },
        "thr" => {
            let url = &args[2];
            let total_mb: f64 = args[3].parse().unwrap_or(128.0);
            let size: usize = args[4].parse().unwrap_or(32768);
            let window: u64 = args[5].parse().unwrap_or(32);
            let (mut ws, _resp) = connect(url).expect("connect");
            let target_bytes = (total_mb * 1_000_000.0) as u64;
            let msg_bytes = (target_bytes / size as u64).max(1);
            let expected = bytes::Bytes::from(vec![0x61u8; size]);
            let msg = Message::Binary(expected.clone());
            // Warm up one window before timing so the first connection/TCP ramp is excluded.
            echo_window(&mut ws, &msg, &expected, window.min(msg_bytes));
            let t_start = Instant::now();
            let mut sent: u64 = 0u64;
            let mut recv_msgs: u64 = 0u64;
            while sent < msg_bytes {
                let batch = window.min(msg_bytes - sent);
                for _ in 0..batch {
                    ws.send(msg.clone()).expect("send");
                }
                for _ in 0..batch {
                    let reply = ws.read().expect("read");
                    expect_binary(reply, &expected, "thr");
                    recv_msgs += 1u64;
                }
                sent += batch;
            }
            let elapsed = t_start.elapsed().as_secs_f64();
            let _ = ws.close(None);
            let mb_s = (recv_msgs * size as u64) as f64 / 1_000_000.0 / elapsed;
            println!(
                "{{\"mode\":\"thr\",\"conns\":1,\"size\":{size},\"window\":{window},\"bytes_echoed\":{},\"seconds\":{elapsed:.3},\"mb_per_s\":{mb_s:.1}}}",
                recv_msgs * size as u64
            );
        },
        "conns" => {
            let url = args[2].clone();
            let conns: u64 = args[3].parse().unwrap_or(4);
            let total_mb: f64 = args[4].parse().unwrap_or(64.0);
            let size: usize = args[5].parse().unwrap_or(16384);
            let window: u64 = args[6].parse().unwrap_or(16);
            let per_conn_bytes = ((total_mb * 1_000_000.0) / conns as f64) as u64;
            let barrier = Arc::new(Barrier::new(conns as usize + 1));
            let mut handles = Vec::new();
            for _ in 0..conns {
                let url = url.clone();
                let barrier = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || -> u64 {
                    let (mut ws, _resp) = connect(&url).expect("connect");
                    let msg_bytes = (per_conn_bytes / size as u64).max(1);
                    let expected = bytes::Bytes::from(vec![0x62u8; size]);
                    let msg = Message::Binary(expected.clone());
                    // Warm up the connection before the shared timing barrier.
                    echo_window(&mut ws, &msg, &expected, 1u64);
                    barrier.wait();
                    let mut sent: u64 = 0u64;
                    while sent < msg_bytes {
                        let batch = window.min(msg_bytes - sent);
                        for _ in 0..batch {
                            ws.send(msg.clone()).expect("send");
                        }
                        for _ in 0..batch {
                            let reply = ws.read().expect("read");
                            expect_binary(reply, &expected, "conns");
                        }
                        sent += batch;
                    }
                    let _ = ws.close(None);
                    msg_bytes * size as u64
                }));
            }
            barrier.wait();
            let t_start = Instant::now();
            let mut total_bytes = 0u64;
            for h in handles {
                total_bytes += h.join().unwrap();
            }
            let elapsed = t_start.elapsed().as_secs_f64();
            let mb_s = total_bytes as f64 / 1_000_000.0 / elapsed;
            println!(
                "{{\"mode\":\"conns\",\"conns\":{conns},\"size\":{size},\"window\":{window},\"bytes_echoed\":{total_bytes},\"seconds\":{elapsed:.3},\"mb_per_s\":{mb_s:.1}}}"
            );
        },
        other => {
            eprintln!("unknown mode {other}");
            std::process::exit(2);
        }
    }
}
