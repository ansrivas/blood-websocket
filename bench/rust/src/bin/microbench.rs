//! Rust/tungstenite counterparts to `bench/src/benches.blood` (same payloads, same work).
use std::hint::black_box;
use std::io::{self, Read, Write};
use std::mem;
use std::time::Instant;

use bytes::Bytes;
use tungstenite::protocol::frame::coding::{Data, OpCode};
use tungstenite::protocol::frame::{Frame, FrameHeader, FrameSocket};
use tungstenite::protocol::{Message, Role, WebSocket, WebSocketConfig};

const PAYLOAD_BYTES: usize = 32_768;
const MASK: [u8; 4] = [0x37, 0xfa, 0x21, 0x3d];

#[derive(Default)]
struct MemStream {
    data: Vec<u8>,
    pos: usize,
    out: Vec<u8>,
}

impl Read for MemStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let avail = self.data.len() - self.pos;
        if avail == 0 {
            return Ok(0);
        }
        let n = avail.min(buf.len());
        buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

impl Write for MemStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn sample_payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i & 0xff) as u8).collect()
}

/// Checksum shared with the Blood benches: length plus the first payload byte, so a truncated
/// or mistyped echo changes the reported value instead of silently counting as work.
fn message_checksum(msg: Message) -> u64 {
    match msg {
        Message::Binary(b) => {
            let first = b.first().copied().unwrap_or(0) as u64;
            (b.len() as u64).wrapping_add(first)
        }
        Message::Text(t) => {
            let first = t.as_bytes().first().copied().unwrap_or(0) as u64;
            (t.len() as u64).wrapping_add(first)
        }
        _ => 1,
    }
}

/// Config whose read buffer just fits one frame. tungstenite zero-fills up to `read_buffer_size`
/// (128 KiB by default) before every read, which would swamp the protocol cost measured here.
fn config(max_frame: usize) -> WebSocketConfig {
    let mut config = WebSocketConfig::default();
    config.read_buffer_size = max_frame + 16;
    config
}

/// Moves the bytes `from` wrote into `to`'s input, reusing both allocations.
fn deliver(from: &mut MemStream, to: &mut MemStream) {
    to.data.clear();
    to.pos = 0;
    mem::swap(&mut to.data, &mut from.out);
}

fn header(mask: Option<[u8; 4]>) -> FrameHeader {
    FrameHeader {
        is_final: true,
        rsv1: false,
        rsv2: false,
        rsv3: false,
        opcode: OpCode::Data(Data::Binary),
        mask,
    }
}

fn bench<F: FnMut() -> u64>(name: &str, bytes_per_iter: u64, mut f: F) {
    // Warmup.
    let mut acc = 0u64;
    for _ in 0..1000 {
        acc = acc.wrapping_add(f());
    }
    let mut ns_samples = Vec::new();
    for _ in 0..7 {
        let iters: u64 = if bytes_per_iter >= 32768 { 300_000 } else { 400_000 };
        let start = Instant::now();
        let mut local = 0u64;
        for _ in 0..iters {
            local = local.wrapping_add(f());
        }
        let elapsed = start.elapsed().as_nanos() as f64;
        ns_samples.push(elapsed / iters as f64);
        acc = acc.wrapping_add(local);
    }
    ns_samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let med = ns_samples[ns_samples.len() / 2];
    let mb_s = (bytes_per_iter as f64) / med * 1e3;
    println!(
        "{name},{med:.1},{mb_s:.1},acc={}",
        black_box(acc)
    );
}

#[derive(Default)]
struct NullSink {
    bytes: u64,
}

impl Write for NullSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.bytes = self.bytes.wrapping_add(buf.len() as u64);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode_loop(mask: Option<[u8; 4]>) -> impl FnMut() -> u64 {
    let payload = Bytes::from(sample_payload(PAYLOAD_BYTES));
    // FrameSocket drives tungstenite's internal in-place masked `format_into_buf`.
    let mut sock = FrameSocket::new(NullSink::default());
    move || {
        let f = Frame::from_payload(header(mask), payload.clone());
        sock.send(f).expect("frame encode");
        black_box(sock.get_ref().bytes & 0xffff)
    }
}

fn decode_loop(masked: bool) -> impl FnMut() -> u64 {
    let payload = Bytes::from(sample_payload(PAYLOAD_BYTES));
    let mut wire: Vec<u8> = Vec::with_capacity(PAYLOAD_BYTES + 16);
    let h = header(if masked { Some(MASK) } else { None });
    Frame::from_payload(h, payload).format(&mut wire).expect("format");
    let wire = wire;
    let role = if masked { Role::Server } else { Role::Client };
    let stream = MemStream { data: wire.clone(), pos: 0, out: Vec::new() };
    let mut ws = WebSocket::from_raw_socket(stream, role, Some(config(PAYLOAD_BYTES)));
    move || {
        ws.get_mut().pos = 0;
        match ws.read() {
            Ok(msg) => message_checksum(msg),
            Err(_) => 1,
        }
    }
}

fn fragmented_text_loop() -> impl FnMut() -> u64 {
    let fragments = 16usize;
    let chunk = 256usize;
    let mut wire: Vec<u8> = Vec::with_capacity(fragments * (chunk + 16));
    let chunk_bytes = Bytes::from(vec![b'a'; chunk]);
    for i in 0..fragments {
        let first = i == 0;
        let last = i + 1 == fragments;
        let h = FrameHeader {
            is_final: last,
            rsv1: false,
            rsv2: false,
            rsv3: false,
            opcode: if first {
                OpCode::Data(Data::Text)
            } else {
                OpCode::Data(Data::Continue)
            },
            mask: Some(MASK),
        };
        Frame::from_payload(h, chunk_bytes.clone()).format(&mut wire).expect("format");
    }
    let wire = wire;
    let stream = MemStream { data: wire, pos: 0, out: Vec::new() };
    let mut ws = WebSocket::from_raw_socket(stream, Role::Server, Some(config(4096 + 16 * 16)));
    move || {
        ws.get_mut().pos = 0;
        match ws.read() {
            Ok(msg) => message_checksum(msg),
            Err(_) => 1,
        }
    }
}

fn main() {
    println!("bench,median_ns_per_iter,mb_per_s,checksum");
    bench("rust_encode_unmasked_32k", PAYLOAD_BYTES as u64, encode_loop(None));
    bench("rust_encode_masked_32k", PAYLOAD_BYTES as u64, encode_loop(Some(MASK)));
    bench("rust_decode_unmasked_32k", PAYLOAD_BYTES as u64, decode_loop(false));
    bench("rust_decode_masked_32k", PAYLOAD_BYTES as u64, decode_loop(true));
    bench("rust_fragmented_text_4k", 4096, fragmented_text_loop());
    // Protocol echo is implemented in a dedicated struct to keep borrows manageable.
    let mut echo = ProtocolEcho::new(8192);
    bench("rust_protocol_binary_echo_8k", 8192, move || echo.step());
    let mut echo64 = ProtocolEcho::new(64);
    bench("rust_protocol_binary_echo_64b", 64, move || echo64.step());
    let mut text64 = TextEcho::new(64);
    bench("rust_protocol_text_echo_64b", 64, move || text64.step());
}

struct ProtocolEcho {
    left: WebSocket<MemStream>,
    right: WebSocket<MemStream>,
    template: Vec<u8>,
}

impl ProtocolEcho {
    fn new(size: usize) -> Self {
        // Both endpoints are servers reading unmasked frames (accept_unmasked_frames), so
        // neither side pays client masking/RNG cost; this mirrors the Blood benchmark.
        let mut config = config(size);
        config.accept_unmasked_frames = true;
        ProtocolEcho {
            left: WebSocket::from_raw_socket(
                MemStream::default(),
                Role::Server,
                Some(config),
            ),
            right: WebSocket::from_raw_socket(
                MemStream::default(),
                Role::Server,
                Some(config),
            ),
            template: vec![0x61u8; size],
        }
    }

    fn step(&mut self) -> u64 {
        let data = self.template.clone();
        self.left
            .write(Message::Binary(Bytes::from(data)))
            .expect("left write");
        self.left.flush().expect("left flush");
        deliver(self.left.get_mut(), self.right.get_mut());
        let msg = self.right.read().expect("right read");
        self.right.write(msg).expect("right write");
        self.right.flush().expect("right flush");
        deliver(self.right.get_mut(), self.left.get_mut());
        black_box(message_checksum(self.left.read().expect("left read")))
    }
}

struct TextEcho {
    left: WebSocket<MemStream>,
    right: WebSocket<MemStream>,
    template: String,
}

impl TextEcho {
    fn new(size: usize) -> Self {
        let mut config = config(size);
        config.accept_unmasked_frames = true;
        TextEcho {
            left: WebSocket::from_raw_socket(MemStream::default(), Role::Server, Some(config)),
            right: WebSocket::from_raw_socket(MemStream::default(), Role::Server, Some(config)),
            template: "a".repeat(size),
        }
    }

    fn step(&mut self) -> u64 {
        let text = self.template.clone();
        self.left
            .write(Message::Text(text.into()))
            .expect("left write");
        self.left.flush().expect("left flush");
        deliver(self.left.get_mut(), self.right.get_mut());
        let msg = self.right.read().expect("right read");
        self.right.write(msg).expect("right write");
        self.right.flush().expect("right flush");
        deliver(self.right.get_mut(), self.left.get_mut());
        black_box(message_checksum(self.left.read().expect("left read")))
    }
}
