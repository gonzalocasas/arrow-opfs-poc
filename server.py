"""Local server for the Arrow IPC (zero-deserialization) PoC.

One port, three server->browser transports plus a browser->server ingest:

  GET  /                 -> static UI
  GET  /meta             -> JSON about the current data.arrow
  GET  /data.arrow       -> stream the mmap'd file with os.sendfile
                            (kernel zero-copy disk -> socket)
  GET  /stream  (Upgrade)-> same bytes over a WebSocket binary frame
  POST /ingest           -> browser sends Arrow IPC; we mmap + read zero-copy

Run:  python server.py [port]   (default 8000)
"""

import base64
import hashlib
import json
import os
import struct
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from zerocopy import read_ipc_zerocopy, ARROW_MIME

HERE = os.path.dirname(os.path.abspath(__file__))
STATIC = os.path.join(HERE, "static")
SHARED = os.path.join(HERE, "shared")
DATA = os.path.join(SHARED, "data.arrow")

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

STATIC_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".map": "application/json",
}


def sendfile_all(out_fd: int, in_fd: int, count: int) -> None:
    """os.sendfile in a loop until the whole file is on the socket."""
    offset = 0
    while offset < count:
        sent = os.sendfile(out_fd, in_fd, offset, count - offset)
        if sent == 0:
            break
        offset += sent


def ws_frame(payload: bytes) -> bytes:
    """Build a single unmasked binary WebSocket frame (server->client)."""
    header = bytearray([0x82])  # FIN + opcode 0x2 (binary)
    n = len(payload)
    if n < 126:
        header.append(n)
    elif n < 65536:
        header.append(126)
        header += struct.pack(">H", n)
    else:
        header.append(127)
        header += struct.pack(">Q", n)
    return bytes(header) + payload


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # quieter logs
        sys.stderr.write("  [srv] " + (fmt % args) + "\n")

    # ---- static + meta -------------------------------------------------
    def _serve_static(self, path: str) -> None:
        rel = "index.html" if path in ("/", "") else path.lstrip("/")
        full = os.path.normpath(os.path.join(STATIC, rel))
        if not full.startswith(STATIC) or not os.path.isfile(full):
            self.send_error(404)
            return
        ext = os.path.splitext(full)[1]
        with open(full, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", STATIC_TYPES.get(ext, "application/octet-stream"))
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _serve_meta(self) -> None:
        if os.path.isfile(DATA):
            meta = {"exists": True, "nbytes": os.path.getsize(DATA)}
        else:
            meta = {"exists": False, "nbytes": 0}
        body = json.dumps(meta).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---- network transport A: HTTP + sendfile --------------------------
    def _serve_data(self) -> None:
        if not os.path.isfile(DATA):
            self.send_error(404, "run producer.py first")
            return
        size = os.path.getsize(DATA)
        self.send_response(200)
        self.send_header("Content-Type", ARROW_MIME)
        self.send_header("Content-Length", str(size))
        # allow the JS timer to read total bytes even with compression proxies
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.flush()
        with open(DATA, "rb") as f:
            sendfile_all(self.connection.fileno(), f.fileno(), size)

    # ---- network transport B: WebSocket --------------------------------
    def _serve_ws(self) -> None:
        key = self.headers.get("Sec-WebSocket-Key")
        if not key:
            self.send_error(400, "not a websocket handshake")
            return
        accept = base64.b64encode(
            hashlib.sha1((key + WS_GUID).encode()).digest()
        ).decode()
        self.close_connection = True
        resp = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        self.wfile.write(resp.encode())
        self.wfile.flush()
        with open(DATA, "rb") as f:
            payload = f.read()
        # one binary frame with the whole Arrow IPC file
        self.wfile.write(ws_frame(payload))
        self.wfile.flush()
        # send a close frame (opcode 0x8) and let the client hang up
        self.wfile.write(bytes([0x88, 0x00]))
        self.wfile.flush()

    def do_GET(self):
        if self.headers.get("Upgrade", "").lower() == "websocket":
            self._serve_ws()
            return
        if self.path == "/meta":
            self._serve_meta()
        elif self.path == "/data.arrow":
            self._serve_data()
        else:
            self._serve_static(self.path)

    # ---- browser -> python (light direction) ---------------------------
    def do_POST(self):
        if self.path != "/ingest":
            self.send_error(404)
            return
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        os.makedirs(SHARED, exist_ok=True)
        ingest = os.path.join(SHARED, "ingest.arrow")
        with open(ingest, "wb") as f:
            f.write(body)
        try:
            _, proof = read_ipc_zerocopy(ingest)
            result = {"ok": True, **proof.as_dict()}
        except Exception as exc:  # surface parse errors to the browser
            result = {"ok": False, "error": repr(exc)}
        out = json.dumps(result).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8000
    httpd = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"serving  http://127.0.0.1:{port}/")
    print(f"data file: {DATA} "
          f"({'present' if os.path.isfile(DATA) else 'MISSING - run producer.py'})")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
