# Arrow near-zero-copy IPC: Python ⇄ Browser (PoC)

A proof-of-concept for moving large columnar data between a Python process and
a web page with **zero deserialization** and **zero-copy reads** on each side,
using [Apache Arrow](https://arrow.apache.org/) IPC, memory-mapped files, and
(optionally) the File System Access API.

## Constraint

The browser is a sandbox. There is **no `mmap`, no shared-memory syscall, and
no way to share JS-heap pages with a foreign OS process.** So true "same
physical pages" zero-copy across the browser↔Python boundary is impossible.

What *is* achievable, and what this PoC demonstrates:

- **Exactly one boundary copy** out of the Python process (over a socket, or
  onto disk). Unavoidable, it's how bytes leave/enter the sandbox.
- **Zero deserialization**: the wire bytes *are* the Arrow columnar layout, so
  the receiver points its column vectors straight at the received buffer with
  no parse step. Proven on both sides:
  - **Python side** (`zerocopy.read_ipc_zerocopy`): after `mmap`, a column's
    data-buffer address falls **inside the mmap region** → the data was never
    copied off disk.
  - **Browser side** (`app.js` / `zeroDeser`): the parsed `Float64Array`'s
    `.buffer` is the **same `ArrayBuffer`** we received → no per-element copy.

This is what "zero-copy IPC" means in practice for columnar workloads: the copy
you can't avoid is cheap and unavoidable; the deserialization you *can* avoid is
the expensive part, and Arrow eliminates it.

## Architecture

```
                         HEAVY: Python → Browser
  ┌─────────┐   build   ┌──────────────┐
  │ numpy   │──zero-copy─▶ pyarrow.Table │
  └─────────┘            └──────┬───────┘
                                │ write once (Arrow IPC *file* format)
                         shared/data.arrow  ── mmap'd, zero-copy read-back
                                │
         ┌──────────────────────┼───────────────────────┐
   A: HTTP + os.sendfile   B: WebSocket          C: File System Access API
   (kernel zero-copy        (binary frame)        (browser reads real-FS file
    disk→socket)                                    the user granted access to)
         └──────────────────────┼───────────────────────┘
                                ▼
                     browser: fetch → ArrayBuffer  (the ONE copy)
                              → Arrow.tableFromIPC  (zero deserialization)

                         LIGHT: Browser → Python
   Arrow.tableFromArrays → tableToIPC → POST /ingest
                              → Python writes file → mmap → zero-copy read
```

Three server→browser transports are benchmarked (the user asked for "both +
benchmark"): the disk-mediated **File System Access** path and the network
paths (**HTTP+sendfile**, **WebSocket**). The browser→Python direction is
deliberately simple (a POST), since it's the light direction.

## Why Arrow IPC *file* format (not stream, not Parquet)

- **Parquet** is compressed on-disk storage, decoding costs CPU, so it's the
  opposite of zero-copy for message passing.
- **Arrow IPC stream** is for pipes/sockets (sequential).
- **Arrow IPC file** is random-access, which is what enables a true
  memory-mapped zero-copy read (`pyarrow.ipc.open_file` over an mmap). This PoC
  uses the file format everywhere so both transports and the mmap read agree.

## Run it

```bash
cd arrow-opfs-poc

# Python deps
uv venv
uv pip install -r requirements.txt

# JS deps (arrow-js is already vendored in static/vendor/, this is only
# needed to re-run the Node stand-in test)
npm install

# 1. produce a big Arrow file (default 5M rows; here 2M ≈ 64 MB)
uv run producer.py 2000000

# 2. serve it
uv run server.py 8000
# open http://127.0.0.1:8000/ and click the buttons
```

### Verify without a browser

`test_browser.mjs` uses the real `arrow-js` in Node as a browser stand-in and
hits every endpoint, checking zero-deserialization:

```bash
node test_browser.mjs
# A HTTP+sendfile : 64.0MB  ...ms  ...MB/s  rows=2000000  zero-deser=true
# B WebSocket     : 64.0MB  ...ms  ...MB/s  rows=2000000  zero-deser=true
# D ingest (br->py): { ok: true, ..., inside_mmap: true }
```

### The File System Access path (transport C)

Chromium-only, needs a user gesture. Click **"C · File System Access"**, then in
the picker select the `arrow-opfs-poc/shared/` directory. The browser reads
`data.arrow` straight off the real filesystem (the same file Python mmaps): no socket involved. This is the purest "one copy out of the sandbox" story:
Python's copy is the disk write, the browser's copy is the disk read.

> Note on **OPFS**: the Origin Private File System (`createSyncAccessHandle`) is
> fast but *sandboxed* — a foreign Python process has no path to it. That's why
> the disk path here uses the **File System Access API** against a real,
> user-granted directory, not OPFS. OPFS only helps when both ends are
> browser-internal (page ⇄ Worker ⇄ Wasm), where `SharedArrayBuffer` gives you
> genuine in-process shared memory.

## Files

| file | role |
|------|------|
| `zerocopy.py` | Arrow build + the mmap zero-copy read with address-range proof |
| `producer.py` | writes `shared/data.arrow` and prints the read-back proof |
| `server.py`   | static UI + `/data.arrow` (sendfile) + `/stream` (WS) + `/ingest` |
| `static/app.js` | three transports, benchmark table, browser→Python ingest |
| `test_browser.mjs` | Node stand-in that verifies the endpoints headlessly |

## Measured (Apple Silicon, 2M rows / 64 MB, localhost)

|transport           |      bytes |         ms |         MB/s  | rows      | zero-deser?  |
|--------------------|-----------:|:----------:|--------------:|:----------|--------------|
| HTTP + sendfile	   |    64.0 MB |       90.6 |	        706	 | 2,000,000 |	yes ✓       |
| WebSocket	         |    64.0 MB |      194.7 |	        329	 | 2,000,000 |	yes ✓       |
| File System Access |    64.0 MB |       43.1 |	        1485 | 2,000,000 |	yes ✓       |

Numbers are illustrative (localhost, includes arrow-js table construction).
The point is not the MB/s but the ✓: no deserialization on either side.
