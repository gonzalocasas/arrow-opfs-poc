"""Produce a big Arrow IPC file for the browser to consume.

    python producer.py [rows]

Writes shared/data.arrow (Arrow IPC *file* format). The server streams this
same file to the browser, and the File System Access path lets the browser
read it directly off disk.
"""

import sys
import os

from zerocopy import build_table, write_ipc_file, read_ipc_zerocopy

SHARED = os.path.join(os.path.dirname(__file__), "shared")
DATA = os.path.join(SHARED, "data.arrow")


def main() -> None:
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 5_000_000
    os.makedirs(SHARED, exist_ok=True)

    table = build_table(rows)
    nbytes = write_ipc_file(table, DATA)
    print(f"wrote {DATA}")
    print(f"  rows   : {rows:,}")
    print(f"  size   : {nbytes / 1e6:.1f} MB")

    # Round-trip proof: read it back zero-copy via mmap.
    _, proof = read_ipc_zerocopy(DATA)
    print("  zero-copy read-back proof:")
    for k, v in proof.as_dict().items():
        print(f"    {k:12s}: {v}")


if __name__ == "__main__":
    main()
