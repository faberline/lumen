#!/usr/bin/env python3
"""Remove the `.profraw` files that a killed test process left truncated.

A `.profraw` file of an instrumented binary is written once, when the process
exits. A test that kills a child process (SIGKILL) while the exit handler
writes the file leaves a file cut short. `llvm-profdata merge` then fails for
the whole run (faberline/lumen#549).

The fast checks catch an empty file, a file shorter than the header and a
wrong magic. With `--profdata`, `llvm-profdata` also judges each file that
passes them, and a file is removed only when it fails with one of the texts
`file header is corrupt`, `truncated profile data` or
`malformed instrumentation profile data`. Any other `llvm-profdata` failure
fails the script.

The script deletes only those files, one warning line each, and keeps every
valid file. It fails when no valid file is left, so a run without coverage
data cannot pass. It does not retry, skip or ignore any other error.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

MAGIC = b"\x81rforpl\xff"  # INSTR_PROF_RAW_MAGIC_64, little endian
MIN_SIZE = 64
CORRUPT_MARKERS = (
    "file header is corrupt",
    "truncated profile data",
    "malformed instrumentation profile data",
)


class ProfdataError(Exception):
    """`llvm-profdata` failed for a reason that is not a corrupt profile."""


def invalid_reason(path: str) -> str | None:
    """Return why the profile file at `path` is invalid, or None when it is valid."""
    size = os.path.getsize(path)
    if size == 0:
        return "empty"
    if size < MIN_SIZE:
        return f"shorter than the header ({size} bytes)"
    with open(path, "rb") as f:
        header = f.read(len(MAGIC))
    if header != MAGIC:
        return "wrong magic"
    return None


def profdata_reason(profdata: str, path: str) -> str | None:
    """Ask `llvm-profdata` about one file: return the corruption text, or None when it is valid."""
    try:
        result = subprocess.run(
            [profdata, "merge", "-sparse", "-o", os.devnull, path],
            capture_output=True,
            text=True,
        )
    except OSError as error:
        raise ProfdataError(f"cannot run {profdata}: {error}") from error
    if result.returncode == 0:
        return None
    for marker in CORRUPT_MARKERS:
        if marker in result.stderr:
            return marker
    raise ProfdataError(result.stderr.strip())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dir", required=True, help="directory of the .profraw files")
    parser.add_argument(
        "--profdata",
        default=None,
        help="path of llvm-profdata; when set, it judges each file that passes the fast checks",
    )
    args = parser.parse_args()

    if not os.path.isdir(args.dir):
        print(f"profraw_prune: no such directory: {args.dir}", file=sys.stderr)
        return 1

    valid = 0
    removed = 0
    for name in sorted(os.listdir(args.dir)):
        path = os.path.join(args.dir, name)
        if not name.endswith(".profraw") or not os.path.isfile(path):
            continue
        reason = invalid_reason(path)
        if reason is None and args.profdata:
            try:
                reason = profdata_reason(args.profdata, path)
            except ProfdataError as error:
                if str(error).startswith("cannot run"):
                    print(f"profraw_prune: {error}", file=sys.stderr)
                else:
                    print(
                        f"profraw_prune: llvm-profdata failed for {name}: {error}",
                        file=sys.stderr,
                    )
                return 1
        if reason is None:
            valid += 1
            continue
        os.remove(path)
        removed += 1
        print(
            f"::warning::profraw_prune: removed {name} ({reason}): "
            "the process that wrote it was killed while it wrote the profile"
        )

    print(f"profraw_prune: {valid} valid, {removed} removed")
    if valid == 0:
        print(f"profraw_prune: no valid profile file in {args.dir}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
