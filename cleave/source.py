"""Chunked change detection for CSV exports (v0.3).

Hashing every row of a full export is the fixed cost that made Cleave lose to
cheap vectorized pipelines (paper §6.4). For a newline-delimited CSV file most
of that work can be skipped: split the raw bytes into content-defined chunks
of lines, hash each chunk's bytes, and parse only chunks that were not in the
previous export. A full recompute has to parse the whole file; Cleave parses
only what changed.

Chunk boundaries depend only on line content (a fingerprint of each line's
first and last 8 bytes), so inserting or deleting lines moves at most the
chunks around the edit (content-defined chunking, as in rsync-style dedup).
Correctness does not depend on the boundary choice: chunks are compared by a
128-bit BLAKE2b digest of their bytes, and the rows of added and removed
chunks are reduced to a net bag difference, which is exact.

Not handled (the caller falls back to a full read): quoted fields that contain
newlines, blank lines, files whose parse does not give one row per line.
"""
from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

from .bag import Table, diff

_K1, _K2 = np.uint64(0x9E3779B97F4A7C15), np.uint64(0xC2B2AE3D27D4EB4F)


@dataclass
class ChunkIndex:
    """What Cleave remembers about the last export it read."""
    header: bytes
    dtypes: dict                      # column -> dtype string, from the first full parse
    digests: list                     # one per chunk, in file order
    row_chunk: np.ndarray             # chunk number of each stored source row
    avg_lines: int = 64
    extra: dict = field(default_factory=dict)


@dataclass
class ScanResult:
    source: Table                     # the new export as a bag of rows
    ins: Table
    dele: Table
    index: ChunkIndex
    chunks_total: int
    chunks_parsed: int
    rows_parsed: int
    mode: str                         # "full" | "chunks" | "chunks-full" (most chunks changed)
    seconds: dict


def _lines(buf: np.ndarray):
    """Header end, and start/end (exclusive, without the newline) of every data line."""
    nl = np.flatnonzero(buf == 10)
    if len(nl) == 0:
        raise ValueError("no header line")
    if nl[0] > 0 and buf[nl[0] - 1] == 13:
        raise ValueError("CRLF line endings")
    starts = nl + 1
    ends = np.append(nl[1:], len(buf))
    if starts[-1] >= len(buf):              # trailing newline: no last line
        starts, ends = starts[:-1], ends[:-1]
    return int(nl[0]), starts, ends


def _boundaries(buf: np.ndarray, starts: np.ndarray, ends: np.ndarray, avg: int) -> np.ndarray:
    """Indices of lines that end a chunk: a content fingerprint of the line is 0 mod avg,
    or the chunk reached 8*avg lines."""
    pad = np.concatenate([buf, np.zeros(16, np.uint8)])
    win = np.lib.stride_tricks.sliding_window_view(pad, 8)
    take = lambda pos: np.ascontiguousarray(win[pos]).view(np.uint64).ravel()  # noqa: E731
    head = take(starts)
    tail = take(np.maximum(ends - 8, starts))
    with np.errstate(over="ignore"):
        x = head * _K1 ^ tail * _K2 ^ (ends - starts).astype(np.uint64)
        x ^= x >> np.uint64(29)
        x *= _K1
        x ^= x >> np.uint64(32)
    cut = (x % np.uint64(avg)) == 0
    cut[-1] = True
    idx = np.flatnonzero(cut)
    # cap chunk length
    out, prev = [], -1
    for i in idx:
        while i - prev > 8 * avg:
            prev += 8 * avg
            out.append(prev)
        out.append(i)
        prev = i
    return np.asarray(out, dtype=np.int64)


def _quotes_ok(buf: np.ndarray, starts: np.ndarray, ends: np.ndarray) -> bool:
    """Every line has an even number of double quotes (no quoted newlines)."""
    q = np.flatnonzero(buf == 34)
    if len(q) == 0:
        return True
    return bool(((np.searchsorted(q, ends) - np.searchsorted(q, starts)) % 2 == 0).all())


def _parse(header: bytes, parts: list, dtypes: dict) -> pd.DataFrame:
    data = header + b"\n" + b"\n".join(parts) + b"\n"
    return pd.read_csv(io.BytesIO(data), dtype=dtypes)


def scan_csv(path: str | Path, prev_source: Optional[Table], prev: Optional[ChunkIndex],
             avg_lines: int = 64, full_parse_above: float = 0.35) -> ScanResult:
    """Read a CSV export and return the new source bag plus the change since `prev`."""
    import time
    t = {}
    t0 = time.perf_counter()
    raw = Path(path).read_bytes()
    buf = np.frombuffer(raw, dtype=np.uint8)
    hend, starts, ends = _lines(buf)
    if len(starts) == 0:
        raise ValueError("no data lines")
    header = raw[:hend]
    if not _quotes_ok(buf, starts, ends):
        raise ValueError("quoted fields contain newlines; chunking unsupported")
    cuts = _boundaries(buf, starts, ends, avg_lines)
    chunk_first = np.r_[0, cuts[:-1] + 1]
    mv = memoryview(raw)
    spans = [(int(starts[a]), int(ends[b])) for a, b in zip(chunk_first, cuts)]
    digests = [hashlib.blake2b(mv[s:e], digest_size=16).digest() for s, e in spans]
    t["split_and_hash"] = time.perf_counter() - t0

    first = prev is None or prev_source is None or prev.header != header
    if first:
        t1 = time.perf_counter()
        df = pd.read_csv(io.BytesIO(raw))
        if len(df) != len(starts):
            raise ValueError("rows do not map one to one to lines")
        dtypes = {c: str(d) for c, d in df.dtypes.items()}
        row_chunk = np.repeat(np.arange(len(cuts)), cuts - chunk_first + 1)
        src = Table.of(df)
        t["parse_and_row_hash"] = time.perf_counter() - t1
        idx = ChunkIndex(header, dtypes, digests, row_chunk, avg_lines)
        empty = Table.empty_like(src)
        return ScanResult(src, empty, empty, idx, len(digests), len(digests), len(df), "full", t)

    t1 = time.perf_counter()
    # match new chunks to old chunks with the same digest (multiset, in order)
    queue: dict = {}
    for k, d in enumerate(prev.digests):
        queue.setdefault(d, []).append(k)
    new_of_old = np.full(len(prev.digests), -1, dtype=np.int64)
    parse = []
    for j, d in enumerate(digests):
        q = queue.get(d)
        if q:
            new_of_old[q.pop(0)] = j
        else:
            parse.append(j)
    removed_old = np.flatnonzero(new_of_old < 0)
    t["match"] = time.perf_counter() - t1

    if len(parse) > full_parse_above * len(digests):
        # most chunks changed: one read_csv beats parsing many small pieces
        t2 = time.perf_counter()
        df = pd.read_csv(io.BytesIO(raw), dtype=prev.dtypes)
        if len(df) != len(starts):
            raise ValueError("rows do not map one to one to lines")
        src = Table.of(df)
        ins, dele = diff(prev_source, src)
        t["full_parse_and_diff"] = time.perf_counter() - t2
        row_chunk = np.repeat(np.arange(len(cuts)), cuts - chunk_first + 1)
        idx = ChunkIndex(header, prev.dtypes, digests, row_chunk, avg_lines)
        return ScanResult(src, ins, dele, idx, len(digests), len(digests), len(df), "chunks-full", t)

    t2 = time.perf_counter()
    removed_mask = np.isin(prev.row_chunk, removed_old)
    dele_rows = prev_source.take(removed_mask)
    kept = prev_source.take(~removed_mask)
    kept_chunk = new_of_old[prev.row_chunk[~removed_mask]]
    if parse:
        part = _parse(header, [mv[spans[j][0]:spans[j][1]].tobytes() for j in parse], prev.dtypes)
        sizes = (cuts - chunk_first + 1)[parse]
        if len(part) != int(sizes.sum()):
            raise ValueError("rows do not map one to one to lines")
        added = Table.of(part)
        added_chunk = np.repeat(np.asarray(parse, dtype=np.int64), sizes)
    else:
        added = Table.empty_like(prev_source)
        added_chunk = np.empty(0, dtype=np.int64)
    t["parse_changed"] = time.perf_counter() - t2

    t3 = time.perf_counter()
    if len(added) and len(kept):
        src = Table(pd.concat([kept.df, added.df], ignore_index=True), np.concatenate([kept.h, added.h]))
    else:
        src = added if len(added) else kept
    row_chunk = np.concatenate([kept_chunk, added_chunk])
    ins, dele = diff(dele_rows, added)     # net change: identical rows cancel
    t["assemble"] = time.perf_counter() - t3
    idx = ChunkIndex(header, prev.dtypes, digests, row_chunk, avg_lines)
    return ScanResult(src, ins, dele, idx, len(digests), len(parse), len(added), "chunks", t)
