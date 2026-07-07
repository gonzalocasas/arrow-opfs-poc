"""Core Arrow helpers shared by the producer, the server and the CLI reader.

The interesting bit is `read_ipc_zerocopy`, which proves that after a
memory-mapped read the numpy/Arrow column data lives *inside* the mmap'd
region -- i.e. no bytes were copied on the read side.
"""

from __future__ import annotations

import mmap
import time
from dataclasses import dataclass

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc

# Arrow IPC "file" format (random-access) is what allows true zero-copy
# memory-mapped reads; the "stream" format is meant for pipes/sockets.
ARROW_MIME = "application/vnd.apache.arrow.file"


def build_table(rows: int) -> pa.Table:
    """Build a numeric table of `rows` rows, zero-copy from numpy arrays.

    Primitive numpy arrays without nulls wrap into Arrow without copying, so
    the only real allocation here is numpy generating the random data.
    """
    rng = np.random.default_rng(42)
    ids = np.arange(rows, dtype=np.int64)
    x = rng.random(rows, dtype=np.float64)
    y = rng.random(rows, dtype=np.float64)
    z = rng.random(rows, dtype=np.float64)
    return pa.table(
        {
            "id": pa.array(ids),
            "x": pa.array(x),
            "y": pa.array(y),
            "z": pa.array(z),
        }
    )


def write_ipc_file(table: pa.Table, path: str) -> int:
    """Serialize `table` to Arrow IPC *file* format on disk. Returns byte size."""
    with pa.OSFile(path, "wb") as sink:
        with ipc.new_file(sink, table.schema) as writer:
            writer.write_table(table)
    with pa.OSFile(path, "rb") as f:
        return f.size()


@dataclass
class ZeroCopyProof:
    rows: int
    nbytes: int
    read_seconds: float
    mmap_base: int
    mmap_end: int
    column_addr: int
    inside_mmap: bool
    checksum: float

    def as_dict(self) -> dict:
        return {
            "rows": self.rows,
            "nbytes": self.nbytes,
            "read_seconds": round(self.read_seconds, 6),
            "mmap_base": hex(self.mmap_base),
            "mmap_end": hex(self.mmap_end),
            "column_addr": hex(self.column_addr),
            "inside_mmap": self.inside_mmap,
            "checksum": self.checksum,
        }


def read_ipc_zerocopy(path: str) -> tuple[pa.Table, ZeroCopyProof]:
    """Memory-map an Arrow IPC file and read it with zero copies.

    We mmap the file *ourselves* so we know the exact address range, then wrap
    that same mmap as an Arrow buffer (zero-copy) and read the table. The proof
    is that a column's data buffer address falls inside [mmap_base, mmap_end).
    """
    t0 = time.perf_counter()
    f = open(path, "rb")
    mm = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)

    # Address range of the mapping (numpy handles read-only buffers fine).
    region = np.frombuffer(mm, dtype=np.uint8)
    base = region.ctypes.data
    end = base + region.nbytes

    # Wrap the *same* mmap as an Arrow buffer without copying, then read.
    src = pa.py_buffer(mm)
    reader = ipc.open_file(pa.BufferReader(src))
    table = reader.read_all()
    read_seconds = time.perf_counter() - t0

    # Data buffer of the first chunk of column "x" (buffers()[0] is the null
    # bitmap, [1] is the values); its address must sit inside the mmap.
    col = table.column("x").chunk(0)
    col_addr = col.buffers()[1].address
    inside = base <= col_addr < end

    # Touch the data so we know it is genuinely readable through the mapping.
    checksum = float(pc.sum(table.column("x")).as_py())

    proof = ZeroCopyProof(
        rows=table.num_rows,
        nbytes=region.nbytes,
        read_seconds=read_seconds,
        mmap_base=base,
        mmap_end=end,
        column_addr=col_addr,
        inside_mmap=inside,
        checksum=round(checksum, 4),
    )
    # Keep mm/f alive by stashing on the table's schema metadata is overkill;
    # the caller holds `table`, and the buffers keep the mmap referenced.
    return table, proof
