#!/usr/bin/env python3
"""Interleaved end-to-end echo benchmark: Blood HTTP-server example vs Rust tungstenite server.

Runs each scenario in alternating Blood/Rust order for multiple rounds, takes the median per
server, and prints markdown tables. Requires ./echo and bench/rust/target/release/{echo_server,loadgen}.
"""
import json
import os
import socket
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BLOOD_BIN = os.environ.get("BLOOD_BIN", os.path.join(ROOT, "echo"))
RUST_ECHO = os.environ.get("RUST_ECHO", os.path.join(ROOT, "bench/rust/target/release/echo_server"))
LOADGEN = os.environ.get("LOADGEN", os.path.join(ROOT, "bench/rust/target/release/loadgen"))
TOTAL_MB = os.environ.get("TOTAL_MB", "256")
ROUNDS = int(os.environ.get("ROUNDS", "9"))
LATENCY_ROUNDS = int(os.environ.get("LATENCY_ROUNDS", "9"))


def pick_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_port(port, proc):
    deadline = time.time() + 10
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early ({proc.returncode})")
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            s.close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"server on port {port} did not become ready")


def run_loadgen(args):
    out = subprocess.check_output([LOADGEN] + args, text=True).strip()
    return json.loads(out.splitlines()[-1])


def main():
    bp, rp = pick_port(), pick_port()
    blood = subprocess.Popen([BLOOD_BIN, str(bp)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    rust = subprocess.Popen([RUST_ECHO, str(rp)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    urls = {"blood": f"ws://127.0.0.1:{bp}/ws", "rust": f"ws://127.0.0.1:{rp}/ws"}
    try:
        wait_port(bp, blood)
        wait_port(rp, rust)
        latency = {"blood": [], "rust": []}
        latency_p99 = {"blood": [], "rust": []}
        throughput = []

        def run_both(args_for):
            for r in range(ROUNDS):
                order = ["blood", "rust"] if r % 2 == 0 else ["rust", "blood"]
                for who in order:
                    res = run_loadgen(args_for(urls[who]))
                    yield who, res

        for r in range(LATENCY_ROUNDS):
            order = ["blood", "rust"] if r % 2 == 0 else ["rust", "blood"]
            for who in order:
                res = run_loadgen(["lat", urls[who], "4000", "64"])
                latency[who].append(res["median_ns"])
                latency_p99[who].append(res["p99_ns"])

        thr_scenarios = [
            ("1 conn, 32 KiB msgs, window 32", TOTAL_MB, lambda u: ["thr", u, TOTAL_MB, "32768", "32"]),
            ("1 conn, 4 KiB msgs, window 32", TOTAL_MB, lambda u: ["thr", u, TOTAL_MB, "4096", "32"]),
            ("1 conn, 1 KiB msgs, window 128 (64 MB)", "64", lambda u: ["thr", u, "64", "1024", "128"]),
            ("1 conn, 64 B msgs, window 256 (16 MB)", "16", lambda u: ["thr", u, "16", "64", "256"]),
            ("8 conns, 16 KiB msgs, window 16", TOTAL_MB, lambda u: ["conns", u, "8", TOTAL_MB, "16384", "16"]),
            ("8 conns, 32 KiB msgs, window 32", TOTAL_MB, lambda u: ["conns", u, "8", TOTAL_MB, "32768", "32"]),
        ]
        rows = []
        for label, _, args_for in thr_scenarios:
            samples = {"blood": [], "rust": []}
            for who, res in run_both(args_for):
                samples[who].append(res["mb_per_s"])
            b_med = statistics.median(samples["blood"])
            r_med = statistics.median(samples["rust"])
            rows.append((label, b_med, r_med, b_med / r_med if r_med else 0.0))

        bl = statistics.median(latency["blood"]) / 1e6
        rl = statistics.median(latency["rust"]) / 1e6
        bl99 = statistics.median(latency_p99["blood"]) / 1e6
        rl99 = statistics.median(latency_p99["rust"]) / 1e6
        print(f"# throughput rounds={ROUNDS}, latency rounds={LATENCY_ROUNDS} (4000 RTT each), total_mb={TOTAL_MB} for large-message rows, MB/s = 10^6 payload bytes echoed/s\n")
        print("## Latency: 64-byte binary echo, 4000 sequential round trips (median of rounds)\n")
        print("| Metric | Blood HTTP echo | Rust tungstenite echo | Blood / Rust |")
        print("| --- | ---: | ---: | ---: |")
        print(f"| Median RTT | {bl * 1e3:.1f} µs | {rl * 1e3:.1f} µs | {bl / rl:.3f}× |")
        print(f"| p99 RTT | {bl99 * 1e3:.1f} µs | {rl99 * 1e3:.1f} µs | {bl99 / rl99:.3f}× |")
        print("\n## Throughput: echoed payload MB/s (median of rounds)\n")
        print("| Workload | Blood HTTP echo | Rust tungstenite echo | Blood / Rust |")
        print("| --- | ---: | ---: | ---: |")
        for label, b, r, ratio in rows:
            print(f"| {label} | {b:.1f} MB/s | {r:.1f} MB/s | {ratio:.2f}× |")
    finally:
        for p in (blood, rust):
            p.terminate()
        for p in (blood, rust):
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    main()
