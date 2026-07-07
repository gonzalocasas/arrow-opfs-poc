// Stand-in for the browser: exercises every endpoint with the real arrow-js
// and checks zero-deserialization (column data aliasing the received bytes).
import * as Arrow from "apache-arrow";

const BASE = "http://127.0.0.1:8000";

function zeroDeser(table, sourceBuffer) {
  const values = table.getChild("x").data[0].values;
  return values.buffer === sourceBuffer;
}

async function http() {
  const t0 = performance.now();
  const resp = await fetch(`${BASE}/data.arrow`);
  const buf = await resp.arrayBuffer();
  const table = Arrow.tableFromIPC(new Uint8Array(buf));
  const ms = performance.now() - t0;
  console.log(`A HTTP+sendfile : ${(buf.byteLength/1e6).toFixed(1)}MB  ${ms.toFixed(1)}ms  `
    + `${((buf.byteLength/1e6)/(ms/1000)).toFixed(0)}MB/s  rows=${table.numRows}  `
    + `zero-deser=${zeroDeser(table, buf)}`);
}

async function ws() {
  const t0 = performance.now();
  const socket = new WebSocket(`ws://127.0.0.1:8000/stream`);
  socket.binaryType = "arraybuffer";
  await new Promise((resolve, reject) => {
    socket.onmessage = (ev) => {
      const buf = ev.data;
      const table = Arrow.tableFromIPC(new Uint8Array(buf));
      const ms = performance.now() - t0;
      console.log(`B WebSocket     : ${(buf.byteLength/1e6).toFixed(1)}MB  ${ms.toFixed(1)}ms  `
        + `${((buf.byteLength/1e6)/(ms/1000)).toFixed(0)}MB/s  rows=${table.numRows}  `
        + `zero-deser=${zeroDeser(table, buf)}`);
      socket.close();
      resolve();
    };
    socket.onerror = reject;
  });
}

async function ingest() {
  const n = 100_000;
  const id = new Int32Array(n), x = new Float64Array(n);
  for (let i = 0; i < n; i++) { id[i] = i; x[i] = Math.sin(i); }
  const table = Arrow.tableFromArrays({ id, x });
  const ipc = Arrow.tableToIPC(table, "file");
  const resp = await fetch(`${BASE}/ingest`, {
    method: "POST",
    headers: { "Content-Type": "application/vnd.apache.arrow.file" },
    body: ipc,
  });
  console.log("D ingest (br->py):", await resp.json());
}

await http();
await ws();
await ingest();
