// Arrow's vendored bundle is UMD, loaded via a classic <script> in index.html,
// so it lives on window.Arrow (importing a UMD file as an ES module throws
// "Cannot read properties of undefined (reading 'Arrow')").
const Arrow = window.Arrow;

const tbody = document.querySelector("#results tbody");

// Does the parsed table's column data alias the received bytes? If the
// Float64Array view shares the ArrayBuffer we fetched, no per-element
// deserialization happened -- the vector points straight into the wire bytes.
function zeroDeser(table, sourceBuffer) {
  const col = table.getChild("x");
  const values = col.data[0].values; // Float64Array for a Float64 column
  return values.buffer === sourceBuffer;
}

function addRow(name, bytes, ms, table, zc) {
  const mbps = (bytes / 1e6) / (ms / 1000);
  const tr = document.createElement("tr");
  tr.innerHTML = `
    <td>${name}</td>
    <td class="num">${(bytes / 1e6).toFixed(1)} MB</td>
    <td class="num">${ms.toFixed(1)}</td>
    <td class="num">${mbps.toFixed(0)}</td>
    <td class="num">${table.numRows.toLocaleString()}</td>
    <td class="${zc ? "ok" : "bad"}">${zc ? "yes ✓" : "no (copied)"}</td>`;
  tbody.appendChild(tr);
}

// ---- Transport A: HTTP fetch (Python side uses os.sendfile) -----------
async function viaHttp() {
  const t0 = performance.now();
  const resp = await fetch("/data.arrow", { cache: "no-store" });
  const buf = await resp.arrayBuffer();            // the one boundary copy
  const bytes = new Uint8Array(buf);
  const table = Arrow.tableFromIPC(bytes);         // zero deserialization
  const ms = performance.now() - t0;
  addRow("A · HTTP + sendfile", buf.byteLength, ms, table, zeroDeser(table, buf));
}

// ---- Transport B: WebSocket -------------------------------------------
function viaWs() {
  return new Promise((resolve, reject) => {
    const proto = location.protocol === "https:" ? "wss" : "ws";
    const ws = new WebSocket(`${proto}://${location.host}/stream`);
    ws.binaryType = "arraybuffer";
    const t0 = performance.now();
    ws.onmessage = (ev) => {
      const buf = ev.data;                          // ArrayBuffer, one copy
      const table = Arrow.tableFromIPC(new Uint8Array(buf));
      const ms = performance.now() - t0;
      addRow("B · WebSocket", buf.byteLength, ms, table, zeroDeser(table, buf));
      ws.close();
      resolve();
    };
    ws.onerror = (e) => reject(e);
  });
}

// ---- Transport C: File System Access API (read real-FS file) ----------
let dirHandle = null;
async function viaFsa() {
  if (!window.showDirectoryPicker) {
    alert("File System Access API not available (use Chromium).");
    return;
  }
  if (!dirHandle) {
    dirHandle = await window.showDirectoryPicker(); // pick the shared/ dir
  }
  const t0 = performance.now();
  const fh = await dirHandle.getFileHandle("data.arrow");
  const file = await fh.getFile();
  const buf = await file.arrayBuffer();             // copy off disk into JS
  const table = Arrow.tableFromIPC(new Uint8Array(buf));
  const ms = performance.now() - t0;
  addRow("C · File System Access", buf.byteLength, ms, table, zeroDeser(table, buf));
}

// ---- Browser -> Python: build a table, POST it ------------------------
async function ingest() {
  const out = document.querySelector("#ingest-out");
  out.textContent = "building + sending…";
  const n = 100_000;
  const id = new Int32Array(n);
  const x = new Float64Array(n);
  for (let i = 0; i < n; i++) { id[i] = i; x[i] = Math.sin(i); }
  const table = Arrow.tableFromArrays({ id, x });
  const ipc = Arrow.tableToIPC(table, "file");      // file format for mmap read
  const resp = await fetch("/ingest", {
    method: "POST",
    headers: { "Content-Type": "application/vnd.apache.arrow.file" },
    body: ipc,
  });
  const proof = await resp.json();
  out.classList.remove("muted");
  out.textContent = JSON.stringify(proof, null, 2);
}

function wire(id, fn) {
  const el = document.querySelector(id);
  el.onclick = async () => {
    el.disabled = true;
    try { await fn(); } catch (e) { console.error(e); alert(e.message || e); }
    finally { el.disabled = false; }
  };
}

wire("#btn-http", viaHttp);
wire("#btn-ws", viaWs);
wire("#btn-fsa", viaFsa);
wire("#btn-ingest", ingest);
