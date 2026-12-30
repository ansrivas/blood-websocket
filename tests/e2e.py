#!/usr/bin/env python3
"""End-to-end checks against the Blood WebSocket echo server (`examples/echo`).

Uses only the Python standard library: raw TCP sockets and a minimal RFC 6455 client.
Set ECHO_BIN to override the built binary path (default ./echo).
"""
import base64
import hashlib
import os
import socket
import struct
import subprocess
import sys
import threading
import time

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
BIN = os.environ.get("ECHO_BIN", "./echo")


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def accept_key(key):
    return base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()


class Raw:
    def __init__(self, sock):
        self.sock = sock
        self.buf = b""

    def read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def read_head(self):
        while b"\r\n\r\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise EOFError("connection closed during head")
            self.buf += chunk
        head, _, self.buf = self.buf.partition(b"\r\n\r\n")
        return head.decode()

    def read_frame(self):
        b0, b1 = self.read_exact(2)
        opcode = b0 & 0x0F
        fin = bool(b0 & 0x80)
        masked = bool(b1 & 0x80)
        n = b1 & 0x7F
        if n == 126:
            n = struct.unpack(">H", self.read_exact(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", self.read_exact(8))[0]
        key = self.read_exact(4) if masked else b""
        payload = self.read_exact(n)
        if masked:
            payload = bytes(b ^ key[i & 3] for i, b in enumerate(payload))
        return fin, opcode, masked, payload

    def expect_closed(self):
        if self.buf:
            return False
        self.sock.settimeout(2.0)
        try:
            return self.sock.recv(1) == b""
        except (ConnectionResetError, socket.timeout):
            return False


def encode_frame(opcode, payload=b"", fin=True, mask_key=b"\x11\x22\x33\x44"):
    b0 = (0x80 if fin else 0) | opcode
    n = len(payload)
    if n < 126:
        hdr = bytes([b0, 0x80 | n])
    elif n <= 0xFFFF:
        hdr = bytes([b0, 0x80 | 126]) + struct.pack(">H", n)
    else:
        hdr = bytes([b0, 0x80 | 127]) + struct.pack(">Q", n)
    masked = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
    return hdr + mask_key + masked


def http_get_raw(port, request_bytes):
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    sock.sendall(request_bytes)
    raw = Raw(sock)
    head = raw.read_head()
    sock.close()
    return head


def handshake(port, path="/ws", key=None, extra_headers=None, send_request=True):
    key = key or base64.b64encode(os.urandom(16)).decode()
    lines = [
        f"GET {path} HTTP/1.1",
        f"Host: 127.0.0.1:{port}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        f"Sec-WebSocket-Key: {key}",
        "Sec-WebSocket-Version: 13",
    ]
    if extra_headers:
        lines.extend(extra_headers)
    req = ("\r\n".join(lines) + "\r\n\r\n").encode()
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    sock.sendall(req)
    raw = Raw(sock)
    head = raw.read_head()
    return sock, raw, head, key


def assert_handshake_ok(head, key):
    lines = head.split("\r\n")
    assert lines[0].startswith("HTTP/1.1 101 "), head
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    assert headers.get("upgrade", "").lower() == "websocket", head
    assert headers.get("connection", "").lower() == "upgrade", head
    assert headers.get("sec-websocket-accept") == accept_key(key), head
    return headers


def connect(port, **kw):
    sock, raw, head, key = handshake(port, **kw)
    headers = assert_handshake_ok(head, key)
    sock.settimeout(5)
    return sock, raw, headers


# ===================== Tests =====================


def test_handshake_variants(port):
    # Repeated Connection headers form one list.
    sock, raw, headers = connect(port, extra_headers=["Connection: keep-alive"])
    sock.close()

    sock, raw, headers = connect(port, extra_headers=["Sec-WebSocket-Protocol: chat, superchat"])
    assert "sec-websocket-protocol" not in headers
    sock.close()

    # Case-insensitive header values.
    req = (
        f"GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
        "upgrade: WebSocket\r\nconnection: keep-alive, Upgrade\r\n"
        f"sec-websocket-key: {base64.b64encode(os.urandom(16)).decode()}\r\n"
        "sec-websocket-version: 13\r\n\r\n"
    ).encode()
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    sock.sendall(req)
    head = Raw(sock).read_head()
    assert head.startswith("HTTP/1.1 101 "), head
    sock.close()


def test_pipelined_frame_with_handshake(port):
    key = base64.b64encode(os.urandom(16)).decode()
    req = (
        f"GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
        "Upgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
    ).encode()
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    sock.sendall(req + encode_frame(0x1, b"pipelined"))
    raw = Raw(sock)
    head = raw.read_head()
    assert_handshake_ok(head, key)
    sock.settimeout(5)
    fin, op, masked, payload = raw.read_frame()
    assert fin and op == 0x1 and not masked and payload == b"pipelined"
    sock.sendall(encode_frame(0x8, struct.pack(">H", 1000)))
    _, op, _, _ = raw.read_frame()
    assert op == 0x8
    sock.close()


def test_handshake_rejections(port):
    # Missing upgrade headers.
    head = http_get_raw(port, f"GET /ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n\r\n".encode())
    assert head.startswith("HTTP/1.1 400 "), head
    # Wrong method.
    head = http_get_raw(port, f"POST /ws HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 0\r\n\r\n".encode())
    assert head.startswith("HTTP/1.1 405 "), head
    assert "allow:" in head.lower() and "get" in head.lower(), head
    # Wrong version.
    head = http_get_raw(
        port,
        f"GET /ws HTTP/1.1\r\nHost: example.com\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {base64.b64encode(os.urandom(16)).decode()}\r\n"
        f"Sec-WebSocket-Version: 8\r\n\r\n".encode(),
    )
    assert head.startswith("HTTP/1.1 426 "), head
    assert "sec-websocket-version: 13" in head.lower(), head
    # Invalid key.
    head = http_get_raw(
        port,
        b"GET /ws HTTP/1.1\r\nHost: example.com\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        b"Sec-WebSocket-Key: not-a-valid-key\r\nSec-WebSocket-Version: 13\r\n\r\n",
    )
    assert head.startswith("HTTP/1.1 400 "), head
    # Unknown path.
    head = http_get_raw(port, f"GET /nope HTTP/1.1\r\nHost: example.com\r\n\r\n".encode())
    assert head.startswith("HTTP/1.1 404 "), head


def test_echo_and_control_frames(port):
    sock, raw, _ = connect(port)
    # Text echo.
    sock.sendall(encode_frame(0x1, b"hello"))
    fin, op, masked, payload = raw.read_frame()
    assert fin and op == 0x1 and not masked and payload == b"hello"
    # Empty text.
    sock.sendall(encode_frame(0x1, b""))
    fin, op, masked, payload = raw.read_frame()
    assert op == 0x1 and payload == b""
    # Binary echo.
    data = bytes(range(256)) * 4
    sock.sendall(encode_frame(0x2, data))
    fin, op, masked, payload = raw.read_frame()
    assert op == 0x2 and payload == data
    # Large 70 KiB (>16-bit length) binary echo.
    big = os.urandom(70_000)
    sock.sendall(encode_frame(0x2, big))
    fin, op, masked, payload = raw.read_frame()
    assert op == 0x2 and payload == big
    # Ping -> Pong with max control payload 125 bytes.
    ping = bytes(range(125))
    sock.sendall(encode_frame(0x9, ping))
    fin, op, masked, payload = raw.read_frame()
    assert op == 0xA and payload == ping
    # Fragmented text echo.
    sock.sendall(encode_frame(0x1, b"frag", fin=False))
    sock.sendall(encode_frame(0x0, b"mented", fin=True))
    fin, op, masked, payload = raw.read_frame()
    assert op == 0x1 and payload == b"fragmented"
    # Fragmented binary with interleaved Ping: Pong arrives, then echoed binary.
    sock.sendall(encode_frame(0x2, b"\x00\x01", fin=False))
    sock.sendall(encode_frame(0x9, b"mid"))
    sock.sendall(encode_frame(0x0, b"\x02\x03", fin=True))
    expected = []
    for _ in range(2):
        _, op, _, payload = raw.read_frame()
        expected.append((op, payload))
    assert (0xA, b"mid") in expected and (0x2, b"\x00\x01\x02\x03") in expected, expected
    # Ping and data in the same TCP write: Pong must precede the echoed data frame.
    sock.sendall(encode_frame(0x9, b"ord") + encode_frame(0x1, b"after-ping"))
    _, op1, _, payload1 = raw.read_frame()
    _, op2, _, payload2 = raw.read_frame()
    assert op1 == 0xA and payload1 == b"ord", (op1, payload1)
    assert op2 == 0x1 and payload2 == b"after-ping", (op2, payload2)
    # Clean close handshake.
    sock.sendall(encode_frame(0x8, struct.pack(">H", 1000) + b"bye"))
    fin, op, masked, payload = raw.read_frame()
    assert op == 0x8 and payload[:2] == struct.pack(">H", 1000)
    assert raw.expect_closed()
    sock.close()


def assert_close_code(raw, code):
    fin, op, masked, payload = raw.read_frame()
    assert fin, "control frames must not be fragmented"
    assert op == 0x8, f"expected close frame, got opcode {op}"
    assert not masked, "server close frame must be unmasked"
    assert payload[:2] == struct.pack(">H", code), (code, payload)


def test_protocol_errors_close(port):
    # Unmasked client frame is a protocol error -> 1002 then disconnect.
    sock, raw, _ = connect(port)
    sock.sendall(b"\x81\x02hi")
    assert_close_code(raw, 1002)
    assert raw.expect_closed()
    sock.close()

    # Invalid UTF-8 in a text frame -> 1007 then disconnect.
    sock, raw, _ = connect(port)
    sock.sendall(encode_frame(0x1, b"\xff\xfe"))
    assert_close_code(raw, 1007)
    assert raw.expect_closed()
    sock.close()

    # Malformed one-byte close payload -> 1002 then disconnect.
    sock, raw, _ = connect(port)
    sock.sendall(encode_frame(0x8, b"\x03"))
    assert_close_code(raw, 1002)
    assert raw.expect_closed()
    sock.close()

    # Unmasked frame with 16-bit length -> 1002 then disconnect.
    sock, raw, _ = connect(port)
    sock.sendall(b"\x82\x7e\x00\x05hello")
    assert_close_code(raw, 1002)
    assert raw.expect_closed()
    sock.close()

    # Fragmented text that becomes invalid UTF-8 across fragments -> 1007 then EOF.
    sock, raw, _ = connect(port)
    sock.sendall(encode_frame(0x1, b"ok\xe2\x82", fin=False))
    sock.sendall(encode_frame(0x0, b"\xff", fin=True))
    assert_close_code(raw, 1007)
    assert raw.expect_closed()
    sock.close()

    # Oversized control frame (Ping with 126-byte payload) -> 1002 then EOF.
    sock, raw, _ = connect(port)
    sock.sendall(encode_frame(0x9, b"x" * 126))
    assert_close_code(raw, 1002)
    assert raw.expect_closed()
    sock.close()

    # Disallowed received close status (1005) -> peer reply closes with 1002 then EOF.
    sock, raw, _ = connect(port)
    sock.sendall(encode_frame(0x8, struct.pack(">H", 1005)))
    assert_close_code(raw, 1002)
    assert raw.expect_closed()
    sock.close()

    # Message larger than the example's 1 MiB cap -> 1009 then EOF.
    sock, raw, _ = connect(port)
    sock.sendall(encode_frame(0x2, b"z" * (1024 * 1024 + 1)))
    assert_close_code(raw, 1009)
    assert raw.expect_closed()
    sock.close()


def test_pipelined_many_messages(port):
    sock, raw, _ = connect(port)
    count = 400
    batch = b"".join(encode_frame(0x1, f"m{i}".encode()) for i in range(count))
    sock.sendall(batch)
    for i in range(count):
        fin, op, masked, payload = raw.read_frame()
        assert fin and op == 0x1 and not masked
        assert payload == f"m{i}".encode(), (i, payload)
    sock.sendall(encode_frame(0x8, struct.pack(">H", 1000)))
    _, op, _, _ = raw.read_frame()
    assert op == 0x8
    assert raw.expect_closed()
    sock.close()


def test_paused_reader_backpressure(port):
    sock, raw, _ = connect(port)
    chunk = bytes(range(256)) * 512  # 128 KiB
    count = 8
    frames = b"".join(encode_frame(0x2, chunk) for _ in range(count))
    sock.sendall(frames)  # Do not read replies yet: exercises queued/partial writes.
    for _ in range(count):
        fin, op, masked, payload = raw.read_frame()
        assert fin and op == 0x2 and not masked
        assert payload == chunk
    sock.sendall(encode_frame(0x8, struct.pack(">H", 1000)))
    _, op, _, _ = raw.read_frame()
    assert op == 0x8
    assert raw.expect_closed()
    sock.close()


def test_error_close_delivery(port):
    # A valid message followed by a bad frame in one write: echo first, then Close 1002.
    sock, raw, _ = connect(port)
    sock.sendall(encode_frame(0x1, b"valid") + b"\x81\x02hi")
    _, op, _, payload = raw.read_frame()
    assert op == 0x1 and payload == b"valid", (op, payload)
    assert_close_code(raw, 1002)
    assert raw.expect_closed()
    sock.close()

    # Oversized frame rejected from its header while the client keeps sending: the client must
    # get Close 1009 and a clean EOF, never a TCP reset caused by unread input.
    sock, raw, _ = connect(port)
    sock.sendall(b"\x82\xff" + struct.pack(">Q", 17 << 20) + b"abcd")
    for _ in range(64):
        sock.sendall(b"x" * 65536)
    assert_close_code(raw, 1009)
    assert raw.expect_closed()
    sock.close()

    # A client that never hangs up is dropped by the drain deadline (5 s), not leaked.
    sock, raw, _ = connect(port)
    sock.sendall(b"\x81\x02hi")
    assert_close_code(raw, 1002)
    deadline = time.time() + 8
    while time.time() < deadline:
        try:
            sock.sendall(b"x")
        except OSError:
            break
        time.sleep(0.1)
    else:
        raise AssertionError("failed connection was never dropped")
    sock.close()


def test_error_under_backpressure(port):
    # Echoes the client is not reading, then a bad frame: every echo, then Close. 40 MiB is far
    # more than kernel socket buffers absorb (up to ~13 MiB seen on macOS), so the writer must block.
    count = 40
    sock, raw, _ = connect(port)
    sock.settimeout(20)
    chunk = b"q" * (1 << 20)
    frame = encode_frame(0x2, chunk, mask_key=b"\0\0\0\0")

    def writer():
        for _ in range(count):
            sock.sendall(frame)
        sock.sendall(b"\x81\x02hi")

    thread = threading.Thread(target=writer)
    thread.start()
    time.sleep(0.5)
    assert thread.is_alive(), "server kept reading despite an unread outbox"
    for _ in range(count):
        _, op, _, payload = raw.read_frame()
        assert op == 0x2 and payload == chunk
    assert_close_code(raw, 1002)
    assert raw.expect_closed()
    thread.join()
    sock.close()


def test_concurrent_clients(port):
    errors = []

    def worker(i):
        try:
            sock, raw, _ = connect(port)
            for j in range(15):
                msg = f"client-{i}-msg-{j}".encode()
                sock.sendall(encode_frame(0x1, msg))
                _, op, _, payload = raw.read_frame()
                assert op == 0x1 and payload == msg
            sock.sendall(encode_frame(0x8, struct.pack(">H", 1000)))
            _, op, _, _ = raw.read_frame()
            assert op == 0x8
            sock.close()
        except Exception as exc:  # noqa: BLE001
            errors.append((i, repr(exc)))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(20)
    assert not any(t.is_alive() for t in threads), "worker thread hung"
    assert not errors, errors


def test_clean_close_drains_trailing_input(port):
    # Close plus a large pipelined tail: server must send its Close reply, then close the
    # write side and drain input so the client sees a clean EOF rather than a TCP reset.
    sock, raw, _ = connect(port)
    sock.settimeout(5)
    sock.sendall(encode_frame(0x8, struct.pack(">H", 1000)) + b"x" * 300_000)
    fin, op, masked, payload = raw.read_frame()
    assert fin and op == 0x8 and not masked
    assert payload[:2] == struct.pack(">H", 1000)
    assert not raw.buf
    assert sock.recv(1) == b""
    sock.close()


def test_clean_close_prompt_eof(port):
    # A quiet peer waiting for our FIN must get EOF promptly, not wait for the drain deadline.
    sock, raw, _ = connect(port)
    start = time.monotonic()
    sock.sendall(encode_frame(0x8, struct.pack(">H", 1000)))
    fin, op, masked, payload = raw.read_frame()
    assert fin and op == 0x8 and not masked
    assert payload[:2] == struct.pack(">H", 1000)
    assert not raw.buf
    sock.settimeout(1.0)
    assert sock.recv(1) == b""
    assert time.monotonic() - start < 1.0
    sock.close()


def wait_ready(port, proc):
    deadline = time.time() + 10
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("echo server exited early: " + proc.stderr.read().decode(errors="replace"))
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.3)
            s.close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("echo server did not become ready")


def main():
    port = free_port()
    proc = subprocess.Popen([BIN, str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        wait_ready(port, proc)
        tests = [
            test_handshake_variants,
            test_pipelined_frame_with_handshake,
            test_handshake_rejections,
            test_echo_and_control_frames,
            test_protocol_errors_close,
            test_pipelined_many_messages,
            test_paused_reader_backpressure,
            test_error_close_delivery,
            test_error_under_backpressure,
            test_concurrent_clients,
            test_clean_close_drains_trailing_input,
            test_clean_close_prompt_eof,
        ]
        for test in tests:
            test(port)
            print(f"ok  {test.__name__}")
        print(f"e2e: {len(tests)} passed")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
        if proc.returncode not in (0, -15):
            err = proc.stderr.read().decode(errors="replace")
            if err:
                print(err, file=sys.stderr)


if __name__ == "__main__":
    main()
