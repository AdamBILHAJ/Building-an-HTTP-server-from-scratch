#!/usr/bin/env python3
"""
Test suite for http_server_fixed.ts.

Starts the compiled server as a subprocess, then exercises every case the
server is documented to handle:

  - basic GET (default route)
  - POST /echo (body echoed back)
  - HEAD (headers only, no body, correct Content-Length)
  - HTTP/1.1 keep-alive / request pipelining over one connection
  - HTTP/1.0 connection-close semantics
  - malformed request line -> 400
  - malformed header field -> 400
  - oversized header block -> 413
  - invalid Content-Length -> 400
  - body on a GET -> 400 ("Body not allowed")
  - chunked / unknown-length body -> 501 (left unimplemented, on purpose)
  - client disconnect with no data sent -> connection just closes, no crash
  - concurrent connections don't block each other (regression test for the
    "await newConn()" bug)
  - many simultaneous connect()s succeed (regression test for the raw
    socket / unhandled 'error' backlog bug)

Usage:
    python3 test_http_server.py [path_to_compiled_js]

Requires: Node.js on PATH. Uses only the Python standard library.
"""

import socket
import subprocess
import sys
import time
import threading
import os

HOST = "127.0.0.1"
PORT = 1234
SERVER_JS = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "dist", "http_server_fixed.js"
)

PASS = []
FAIL = []


def report(name, ok, detail=""):
    if ok:
        PASS.append(name)
        print(f"[PASS] {name}")
    else:
        FAIL.append(name)
        print(f"[FAIL] {name}  {detail}")


# ---------------------------------------------------------------- helpers --

def raw_request(data: bytes, timeout=2.0, read_bytes=65536) -> bytes:
    """Open a fresh connection, send `data`, read whatever comes back until
    the peer closes or we time out, then close."""
    with socket.create_connection((HOST, PORT), timeout=timeout) as s:
        s.settimeout(timeout)
        s.sendall(data)
        chunks = []
        try:
            while True:
                chunk = s.recv(read_bytes)
                if not chunk:
                    break
                chunks.append(chunk)
        except socket.timeout:
            pass
        return b"".join(chunks)


def parse_status(resp: bytes):
    """Return (status_code, headers_dict, body_bytes) for a raw HTTP response."""
    if b"\r\n\r\n" not in resp:
        return None, {}, resp
    head, body = resp.split(b"\r\n\r\n", 1)
    lines = head.split(b"\r\n")
    status_line = lines[0].decode(errors="replace")
    parts = status_line.split(" ", 2)
    code = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None
    headers = {}
    for line in lines[1:]:
        if b":" in line:
            k, v = line.split(b":", 1)
            headers[k.strip().lower().decode()] = v.strip().decode()
    return code, headers, body


def split_responses(blob: bytes, n: int):
    """Split a buffer containing n concatenated HTTP responses (each using
    Content-Length, no chunked encoding) into n (code, headers, body) tuples."""
    results = []
    rest = blob
    for _ in range(n):
        if b"\r\n\r\n" not in rest:
            break
        head, remainder = rest.split(b"\r\n\r\n", 1)
        code, headers, _ = parse_status(head + b"\r\n\r\n")
        clen = int(headers.get("content-length", "0"))
        body = remainder[:clen]
        rest = remainder[clen:]
        results.append((code, headers, body))
    return results


# --------------------------------------------------------------- server up --

def wait_for_port(host, port, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.2):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def start_server():
    # NOTE: deliberately using DEVNULL rather than PIPE (or a redirected
    # file) for the child's stdout/stderr. Capturing a long-lived child's
    # output through Python in some sandboxed environments can wedge
    # process supervision. We don't need the server's console output for
    # the test to pass/fail -- each test asserts on the HTTP response it
    # gets back over the socket. Run the server manually if you need to
    # see its logs while debugging a failure.
    proc = subprocess.Popen(
        ["node", SERVER_JS],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if not wait_for_port(HOST, PORT):
        proc.kill()
        raise RuntimeError(f"server never opened port {PORT}")
    return proc


# -------------------------------------------------------------------- tests --

def test_basic_get():
    resp = raw_request(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
    code, headers, body = parse_status(resp)
    ok = (code == 200 and body == b"hello world.\n"
          and headers.get("content-length") == "13"
          and "server" in headers)
    report("basic GET returns 200 + body", ok, resp[:200])


def test_echo():
    payload = b"the quick brown fox"
    req = (b"POST /echo HTTP/1.1\r\nHost: x\r\n"
           b"Content-Length: " + str(len(payload)).encode() + b"\r\n\r\n" + payload)
    resp = raw_request(req)
    code, headers, body = parse_status(resp)
    ok = code == 200 and body == payload
    report("POST /echo returns request body", ok, resp[:200])


def test_head():
    resp = raw_request(b"HEAD / HTTP/1.1\r\nHost: x\r\n\r\n")
    code, headers, body = parse_status(resp)
    ok = code == 200 and headers.get("content-length") == "13" and body == b""
    report("HEAD returns headers with Content-Length but empty body", ok, resp[:200])


def test_keepalive_pipelining():
    reqs = b"".join(
        b"GET / HTTP/1.1\r\nHost: x\r\n\r\n" for _ in range(3)
    )
    resp = raw_request(reqs, timeout=1.5)
    parsed = split_responses(resp, 3)
    ok = len(parsed) == 3 and all(c == 200 and b == b"hello world.\n" for c, h, b in parsed)
    report("HTTP/1.1 keep-alive serves 3 pipelined requests on one conn", ok,
           f"got {len(parsed)} responses: {resp[:300]!r}")


def test_http10_closes():
    with socket.create_connection((HOST, PORT), timeout=2.0) as s:
        s.sendall(b"GET / HTTP/1.0\r\nHost: x\r\n\r\n")
        data = b""
        s.settimeout(2.0)
        try:
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
        except socket.timeout:
            pass
        # after receiving the response, a further recv should return b""
        # (closed) rather than hang/timeout, since HTTP/1.0 -> close.
        try:
            s.settimeout(1.0)
            trailing = s.recv(4096)
            closed = trailing == b""
        except socket.timeout:
            closed = False
    code, headers, body = parse_status(data)
    ok = code == 200 and body == b"hello world.\n" and closed
    report("HTTP/1.0 request is served then connection is closed", ok,
           f"data={data[:200]!r} closed={closed}")


def test_bad_request_line():
    resp = raw_request(b"???\r\n\r\n")
    code, _, body = parse_status(resp)
    ok = code == 400
    report("malformed request line -> 400", ok, resp[:200])


def test_bad_header_field():
    resp = raw_request(b"GET / HTTP/1.1\r\nBad Header Name: v\r\n\r\n")
    code, _, _ = parse_status(resp)
    ok = code == 400
    report("malformed header field (space in name) -> 400", ok, resp[:200])


def test_oversized_headers():
    huge_value = b"x" * (9 * 1024)  # > 8KB kMaxHeaderLen
    req = b"GET / HTTP/1.1\r\nHost: x\r\nX-Big: " + huge_value + b"\r\n\r\n"
    resp = raw_request(req)
    code, _, _ = parse_status(resp)
    ok = code == 413
    report("header block > 8KB -> 413", ok, resp[:200])


def test_bad_content_length():
    req = b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: notanumber\r\n\r\n"
    resp = raw_request(req)
    code, _, _ = parse_status(resp)
    ok = code == 400
    report("non-numeric Content-Length -> 400", ok, resp[:200])


def test_body_on_get_rejected():
    req = b"GET / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello"
    resp = raw_request(req)
    code, _, _ = parse_status(resp)
    ok = code == 400
    report("GET with a body (Content-Length > 0) -> 400 'Body not allowed'", ok, resp[:200])


def test_chunked_not_implemented():
    req = (b"POST /echo HTTP/1.1\r\nHost: x\r\n"
           b"Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
    resp = raw_request(req)
    code, _, _ = parse_status(resp)
    ok = code == 501
    report("chunked Transfer-Encoding -> 501 (left unimplemented, as requested)", ok, resp[:200])


def test_unknown_length_not_implemented():
    # POST with no Content-Length and no Transfer-Encoding -> unknown length,
    # also left unimplemented (501). We still need to half-close so the
    # server can react rather than blocking forever waiting for headers we
    # already fully sent.
    with socket.create_connection((HOST, PORT), timeout=2.0) as s:
        s.sendall(b"POST /echo HTTP/1.1\r\nHost: x\r\n\r\nsome body with no length")
        data = b""
        s.settimeout(2.0)
        try:
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
        except socket.timeout:
            pass
    code, _, _ = parse_status(data)
    ok = code == 501
    report("POST with unknown body length (no CL, not chunked) -> 501", ok, data[:200])


def test_client_disconnect_no_data():
    # Open a connection and close it immediately without sending anything.
    # Server should just close cleanly, not crash (verified indirectly by
    # the server still being alive for the next test).
    s = socket.create_connection((HOST, PORT), timeout=2.0)
    s.close()
    time.sleep(0.2)
    # If the server crashed, this next basic request will fail/hang.
    resp = raw_request(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
    code, _, body = parse_status(resp)
    ok = code == 200
    report("client disconnect with no data sent doesn't crash the server", ok, resp[:200])


def test_concurrent_connections_dont_block():
    """Regression test for fix #1 (await newConn in the accept loop).

    Open connection A, send its request line but withhold the final
    \r\n\r\n for a couple seconds (so the server is still waiting on more
    reads for A). Meanwhile open connection B and complete a full request
    quickly. If the server can only handle one client at a time, B will
    stall until A's slow request finishes; with the fix, B should get its
    response almost immediately.
    """
    result = {}

    def slow_client():
        s = socket.create_connection((HOST, PORT), timeout=5.0)
        s.sendall(b"GET / HTTP/1.1\r\nHost: x\r\n")  # incomplete on purpose
        time.sleep(1.5)
        s.sendall(b"\r\n")  # now complete the header block
        s.settimeout(3.0)
        data = b""
        try:
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
                if b"\r\n\r\n" in data:
                    break
        except socket.timeout:
            pass
        result["slow"] = data
        s.close()

    t = threading.Thread(target=slow_client)
    t.start()
    time.sleep(0.3)  # let A connect and send its partial request first

    start = time.time()
    resp = raw_request(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n", timeout=3.0)
    elapsed = time.time() - start
    t.join(timeout=5.0)

    code, _, body = parse_status(resp)
    fast_ok = code == 200 and body == b"hello world.\n"
    # generous threshold: should be nowhere near the ~1.5s the slow client
    # is holding its connection open for
    timing_ok = elapsed < 1.0
    slow_ok = b"200" in result.get("slow", b"")

    ok = fast_ok and timing_ok and slow_ok
    report(
        "second connection isn't blocked by a slow first connection",
        ok,
        f"fast_elapsed={elapsed:.2f}s fast_ok={fast_ok} slow_ok={slow_ok}",
    )


def test_many_simultaneous_connections():
    """Regression test for fix #2 (raw sockets sitting in the backlog with
    no error handler). Fire off many connections at once; all should be
    served successfully with no server crash."""
    N = 25
    results = [None] * N
    threads = []

    def worker(i):
        try:
            resp = raw_request(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n", timeout=5.0)
            code, _, body = parse_status(resp)
            results[i] = (code == 200 and body == b"hello world.\n")
        except Exception:
            results[i] = False

    for i in range(N):
        th = threading.Thread(target=worker, args=(i,))
        threads.append(th)
        th.start()
    for th in threads:
        th.join(timeout=10.0)

    ok = all(results) and None not in results
    report(f"{N} simultaneous connections all succeed", ok, f"results={results}")


def test_server_still_alive_at_end():
    resp = raw_request(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
    code, _, _ = parse_status(resp)
    report("server still responsive after full test run", code == 200, resp[:200])


TESTS = [
    test_basic_get,
    test_echo,
    test_head,
    test_keepalive_pipelining,
    test_http10_closes,
    test_bad_request_line,
    test_bad_header_field,
    test_oversized_headers,
    test_bad_content_length,
    test_body_on_get_rejected,
    test_chunked_not_implemented,
    test_unknown_length_not_implemented,
    test_client_disconnect_no_data,
    test_concurrent_connections_dont_block,
    test_many_simultaneous_connections,
    test_server_still_alive_at_end,
]


def main():
    print(f"Starting server: node {SERVER_JS}")
    proc = start_server()
    try:
        for t in TESTS:
            try:
                t()
            except Exception as e:
                report(t.__name__, False, f"raised {type(e).__name__}: {e}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()

    print()
    print(f"{len(PASS)} passed, {len(FAIL)} failed")
    if FAIL:
        print("Failed tests:", ", ".join(FAIL))
        sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
