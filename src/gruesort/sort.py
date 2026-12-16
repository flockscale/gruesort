"""CloudSort on grue. Set GRUE_RECORD for the sampled, bounded Daytona merge.

Attach to a running grue cluster through a node on this machine, then sort:

  GRUE_ATTACH=<node addr>,<node work dir>,<node id> python sort.py --reducers 48 --trials 3
"""
import argparse
import csv
import json
import os
import struct
import sys
import time

EXO = os.path.expanduser("~/exo")
OUT = "/mnt/ssd/grue-out"
_POOL = None
_S3 = None
PART = int(os.environ.get("GRUE_S3_PART_MB", "100")) << 20
IO_THREADS = int(os.environ.get("GRUE_S3_THREADS", "8"))
UP_INFLIGHT = int(os.environ.get("GRUE_UP_INFLIGHT", "4"))  # output parts uploading at once per reducer
SEGMENT_PARTS = 9000


def _s3():
    global _S3
    if _S3 is None:
        import boto3
        from botocore.config import Config

        # boto3 >= 1.36 adds a CRC32 of every upload by default (~4% of reduce CPU on Graviton2); turning that
        # off alone makes it sign each part with a SHA-256 of the body instead. Over HTTPS neither is needed.
        _S3 = boto3.client("s3", config=Config(max_pool_connections=64, retries={"max_attempts": 10, "mode": "adaptive"},
                                               request_checksum_calculation="when_required", response_checksum_validation="when_required",
                                               s3={"payload_signing_enabled": False}))
    return _S3


def _size(path: str) -> int:
    if not path.startswith("s3://"):
        return os.path.getsize(path)
    b, key = path[5:].split("/", 1)
    return _s3().head_object(Bucket=b, Key=key)["ContentLength"]


def _load(path: str, buf=None):
    """One input file, into `buf` if given: a local path, or s3://bucket/key read with parallel ranged GETs."""
    import numpy as np

    if buf is None:
        buf = np.empty(_size(path), dtype=np.uint8)
    if not path.startswith("s3://"):
        with open(path, "rb") as f:
            n, mv = 0, memoryview(buf)
            while n < len(mv):
                got = f.readinto(mv[n:])
                if not got:
                    raise IOError(f"short read of {path}")
                n += got
        return buf
    from concurrent.futures import ThreadPoolExecutor

    b, key = path[5:].split("/", 1)

    def get(o):
        # botocore retries the request, not a body that breaks mid-read: retry the whole range.
        part = memoryview(buf)[o:o + PART]
        for attempt in range(5):
            body = _s3().get_object(Bucket=b, Key=key, Range=f"bytes={o}-{o + len(part) - 1}")["Body"]
            try:
                n = 0
                while n < len(part):
                    got = body.readinto(part[n:])
                    if not got:
                        raise IOError(f"short read of {path}")
                    n += got
                return
            except Exception:
                if attempt == 4:
                    raise
                time.sleep(0.5 * 2 ** attempt)
            finally:
                body.close()

    with ThreadPoolExecutor(IO_THREADS) as ex:
        list(ex.map(get, range(0, len(buf), PART)))
    return buf


def _save(path: str, chunks, tr=None) -> int:
    """Each chunk is one part. Start another segment only if there is more data."""
    from collections import deque
    from concurrent.futures import ThreadPoolExecutor

    tr = {} if tr is None else tr
    clk = time.perf_counter
    it = iter(chunks)
    chunk = next(it, None)
    n = segment = 0
    if not path.startswith("s3://"):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        while True:
            with open(f"{path}-{segment:06d}", "wb") as f:
                for _ in range(SEGMENT_PARTS):
                    if chunk is None:
                        break
                    n += f.write(chunk)
                    chunk = next(it, None)
            if chunk is None:
                return n
            segment += 1

    bucket, base = path[5:].split("/", 1)
    s3 = _s3()
    if chunk is None:
        s3.put_object(Bucket=bucket, Key=base + "-000000", Body=b"")
        return 0

    def put(number, data):
        etag = s3.upload_part(**upload, PartNumber=number, Body=data)["ETag"]
        return {"PartNumber": number, "ETag": etag}

    while chunk is not None:
        key = f"{base}-{segment:06d}"
        pending, parts = deque(), []
        upload = dict(Bucket=bucket, Key=key, UploadId=s3.create_multipart_upload(Bucket=bucket, Key=key)["UploadId"])
        try:
            with ThreadPoolExecutor(IO_THREADS) as ex:
                for number in range(1, SEGMENT_PARTS + 1):
                    t = clk()
                    data = bytes(chunk)  # the merger reuses its buffer
                    tr["copy"] = tr.get("copy", 0) + clk() - t
                    n += len(data)
                    pending.append(ex.submit(put, number, data))
                    del data
                    if len(pending) >= UP_INFLIGHT:
                        t = clk()
                        parts.append(pending.popleft().result())
                        tr["wait"] = tr.get("wait", 0) + clk() - t
                    t = clk()
                    chunk = next(it, None)
                    tr["merge"] = tr.get("merge", 0) + clk() - t
                    if chunk is None:
                        break
                t = clk()
                while pending:
                    parts.append(pending.popleft().result())
                s3.complete_multipart_upload(**upload, MultipartUpload={"Parts": parts})
                tr["drain"] = tr.get("drain", 0) + clk() - t
        except BaseException:
            s3.abort_multipart_upload(**upload)
            raise
        segment += 1
    return n


def _out_path(out: str, j: int) -> str:
    """Output j. On S3, spread over 16 key prefixes: one prefix throttles (SlowDown) at 20+ writers."""
    return f"{out}/{j % 16:x}/output-{j:010x}" if out.startswith("s3://") else f"{out}/output-{j:010x}"


def _sortlib(use_isort=False):
    if use_isort:
        import isort
        return isort
    p = EXO + "/cloudsort/sortlib"
    if p not in sys.path:
        sys.path.insert(0, p)
    import sortlib

    return sortlib


def gsample(path: str, n: int):
    """The keys (first 8 bytes) of `n` records of one input file, in runs of 500 at random places."""
    import numpy as np

    rng, dt, run = np.random.default_rng(), [("key", ">u8"), ("rest", "V92")], 500
    if path.startswith("s3://"):
        b, key = path[5:].split("/", 1)
        recs = _s3().head_object(Bucket=b, Key=key)["ContentLength"] // 100

        def read(o):
            return _s3().get_object(Bucket=b, Key=key, Range=f"bytes={o * 100}-{(o + run) * 100 - 1}")["Body"].read()
    else:
        mm = np.memmap(path, dtype=np.uint8, mode="r")
        recs = len(mm) // 100

        def read(o):
            return mm[o * 100:(o + run) * 100].tobytes()
    raw = b"".join(read(int(o)) for o in rng.integers(0, recs - run, max(1, n // run)))
    return np.frombuffer(raw, dtype=dt)["key"].astype("u8")


def sampled_bounds(files: list, r: int, n: int) -> list:
    """Daytona rules: key ranges from sampling every input file equally, not from assuming uniform keys."""
    import grue
    import numpy as np

    f = grue.remote(gsample)
    keys = np.sort(np.concatenate(grue.get([f.remote(p, n) for p in files])))
    return [0] + [int(keys[len(keys) * i // r]) for i in range(1, r)]


# Daytona: any fixed record size and key position, e.g. GRUE_RECORD=64,4,12 (64-byte records, a 12-byte
# key at offset 4). GRUE_KEY_TYPE defaults to bytes. Workers need gsortlib on PYTHONPATH.
# GRUE_SPLIT=k: maps cut their runs into k pieces per reducer, as at 100 TB (25,000 runs, ~80 KB pieces)
# without 100 TB of data. Default 1.
SPLIT = int(os.environ.get("GRUE_SPLIT", "1"))
RECORD = tuple(int(x) for x in os.environ["GRUE_RECORD"].split(",")) if os.environ.get("GRUE_RECORD") else None
KEY_TYPE = os.environ.get("GRUE_KEY_TYPE", "bytes")


def gsample_any(path: str, n: int) -> list:
    """Random windows of up to 500 whole records, with wraparound at EOF."""
    import random

    rs, ko, kl = RECORD
    count, tail = divmod(_size(path), rs)
    if tail:
        raise ValueError(f"partial record in {path}")
    if not count:
        return []

    def read(start, length):
        if path.startswith("s3://"):
            bucket, key = path[5:].split("/", 1)
            body = _s3().get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{start + length - 1}")["Body"]
            try:
                return body.read()
            finally:
                body.close()
        with open(path, "rb") as f:
            f.seek(start)
            return f.read(length)

    keys = []
    while len(keys) < n:
        pos, take = random.randrange(count), min(500, count, n - len(keys))
        first = min(take, count - pos)
        raw = read(pos * rs, first * rs)
        if first < take:
            raw += read(0, (take - first) * rs)
        if len(raw) != take * rs:
            raise IOError(f"short sample read of {path}")
        keys.extend(raw[i:i + kl] for i in range(ko, len(raw), rs))
    return keys


def _any_bounds(samples, r):
    from bisect import bisect_left, bisect_right
    from fractions import Fraction

    signed = KEY_TYPE == "i64le"
    keys = sorted(int.from_bytes(k, "little", signed=True) if signed else k for ks in samples for k in ks)
    minimum = (-2**63).to_bytes(8, "little", signed=True) if signed else bytes(RECORD[2])
    if not keys:
        return [minimum] * r
    bounds = [minimum]
    for i in range(1, r):
        rank = len(keys) * i
        k = keys[rank // r]
        lo, hi = bisect_left(keys, k), bisect_right(keys, k)
        # Split the local occurrences of k in the same proportion as the sample.
        frac = Fraction(rank - lo * r, (hi - lo) * r).limit_denominator(2**32 - 1)
        raw = k.to_bytes(8, "little", signed=True) if signed else k
        bounds.append((raw, frac.numerator, frac.denominator))
    return bounds


def _load_all(path):
    """One input file, or several (a list) loaded side by side into one buffer."""
    from concurrent.futures import ThreadPoolExecutor

    import numpy as np

    paths = path if isinstance(path, list) else [path]
    sizes = [_size(p) for p in paths]
    stride = RECORD[0] if RECORD else 100
    for p, size in zip(paths, sizes):
        if size % stride:
            raise ValueError(f"partial record in {p}")
    buf = np.empty(sum(sizes), dtype=np.uint8)
    if not paths:
        return buf
    offs = np.cumsum([0, *sizes])
    with ThreadPoolExecutor(len(paths)) as ex:
        list(ex.map(lambda t: _load(paths[t], buf[offs[t]:offs[t + 1]]), range(len(paths))))
    return buf


MAX_PIECE = int(os.environ.get("GRUE_MAX_PIECE_BYTES", "102400"))
RED_INPUT = int(os.environ.get("GRUE_RED_INPUT_BYTES", "2560000000"))
REFILL = int(os.environ.get("GRUE_REFILL_INFLIGHT", "32"))
# Reserve a length, never a payload prefix. A real block of this length goes
# through a one-piece descriptor. Appended pieces are always raw records.
_DESC = ">4sIIIQ"  # magic, first, count, map block count, payload bytes
_DESC_SIZE = struct.calcsize(_DESC)


def _piece_cap(runs, rs):
    if not 1 <= runs < 2**31 or rs <= 0 or REFILL < 0:
        raise ValueError("invalid fan-in, record size or GRUE_REFILL_INFLIGHT")
    cap = min(MAX_PIECE, RED_INPUT // runs) // rs * rs
    if cap <= 0 or RED_INPUT < runs * _DESC_SIZE:
        raise ValueError("need a whole record per piece and room for one head or descriptor per run")
    return cap


def _descriptor(raw, slots, cap, rs):
    if len(raw) != _DESC_SIZE:
        raise ValueError("invalid descriptor length")
    magic, first, count, limit, size = struct.unpack(_DESC, raw)
    if (magic != b"GRU1" or first < slots or first + count > limit
            or not size or size % rs or count != (size + cap - 1) // cap
            or (size <= cap and size != _DESC_SIZE)):
        raise ValueError("invalid shuffle descriptor")
    return first, size


def gmap_any(path, bounds: list, cap):
    import grue
    import gsortlib

    # Fresh buffers per map: numpy maps big arrays with huge pages, so they cost few faults, and an idle
    # worker holding 4 GB of reused buffers is memory grue's admission cannot see (it OOMed a node).
    sorted_buf, parts = gsortlib.sort_and_partition(_load_all(path), *RECORD, KEY_TYPE, bounds)
    mv = memoryview(sorted_buf)
    rs = RECORD[0]
    slots = len(parts) * SPLIT
    blocks, descriptors = [None] * slots, []
    slot = 0
    for off, size in parts:
        # Front-load the remainder so empty pieces occur only at the end.
        q, rem = divmod(size // rs, SPLIT)
        for d in range(SPLIT):
            length = (q + (d < rem)) * rs
            end = off + length
            if length <= cap and length != _DESC_SIZE:
                blocks[slot] = mv[off:end]
            else:
                first = len(blocks)
                blocks.extend(mv[i:min(end, i + cap)] for i in range(off, end, cap))
                descriptors.append((slot, first, len(blocks) - first, length))
            slot += 1
            off = end
    for slot, first, count, size in descriptors:
        blocks[slot] = struct.pack(_DESC, b"GRU1", first, count, len(blocks), size)
    return grue.Blocks(blocks)


class _MergeInputs:
    """One head per run, plus at most one speculative read per selected run."""

    def __init__(self, fetch, ids, block, slots, cap, pool):
        from threading import Lock

        self.fetch, self.ids, self.slots, self.cap, self.pool = fetch, ids, slots, cap, pool
        runs = len(ids)
        self.slot = [block * SPLIT] * runs
        self.end = (block + 1) * SPLIT
        self.tail = [None] * runs
        self.ready = [None] * runs
        self.pinned = [0] * runs
        self.pending = {}
        self.lock = Lock()
        self.live = self.peak = self.overflows = self.longest = 0
        self.ahead = 0
        self.stall = 0.0  # seconds the merge waited on fetches (profiling)

    def _read(self, i):
        # Only one thread advances run i. Futures never own payloads.
        overflow = False
        if self.tail[i] is None:
            data = self.fetch(self.ids[i], self.slot[i])
            self.slot[i] += 1
            if len(data) == _DESC_SIZE:
                self.tail[i] = _descriptor(data, self.slots, self.cap, RECORD[0])
                overflow = self.tail[i][1] > self.cap
                del data
            elif len(data) > self.cap or len(data) % RECORD[0]:
                raise ValueError("invalid ordinary block length")
        if self.tail[i] is not None:
            index, left = self.tail[i]
            data = self.fetch(self.ids[i], index)
            if len(data) != min(self.cap, left):
                raise ValueError("wrong shuffle piece length")
            left -= len(data)
            self.tail[i] = (index + 1, left) if left else None
        with self.lock:
            self.overflows += overflow
            self.live += len(data)
            self.peak = max(self.peak, self.live)
            self.ready[i] = data

    def prefetch(self, start):
        runs = len(self.ids)
        list(self.pool.map(self._read, [*range(start, runs), *range(start)]))
        # With one slot, later pieces can only shrink. With multiple slots
        # a later slot could grow, so reserve a full head for each run.
        slot_bytes = max(self.cap, _DESC_SIZE)
        reserved = self.live if SPLIT == 1 else runs * slot_bytes
        self.ahead = min(REFILL, (RED_INPUT - reserved) // slot_bytes)

    def get(self, i, depth):
        if depth:
            # gsortlib drops its export before calling back.
            with self.lock:
                self.live -= self.pinned[i]
            self.pinned[i] = 0
        t = time.perf_counter()
        if i in self.pending:
            self.pending.pop(i).result()
        elif self.ready[i] is None:
            if self.tail[i] is None and self.slot[i] == self.end:
                return None
            self._read(i)
        self.stall += time.perf_counter() - t
        data, self.ready[i] = self.ready[i], None
        self.pinned[i] = len(data)
        if data:
            self.longest = max(self.longest, depth)
            if len(self.pending) < self.ahead and (self.tail[i] or self.slot[i] < self.end):
                self.pending[i] = self.pool.submit(self._read, i)
        return data


def gred_any(j: int, ids: list, block: int, out: str, cap, slots):
    import socket
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import closing

    import grue
    import gsortlib

    # Round up to whole records so nonfinal S3 parts always reach 5 MiB.
    target = max(5 << 20, PART) if out.startswith("s3://") else PART
    batch = (target + RECORD[0] - 1) // RECORD[0]
    with ThreadPoolExecutor(int(os.environ.get("GRUE_FETCH_THREADS", "16"))) as pool:
        t0 = time.perf_counter(); tr = {}
        inputs = _MergeInputs(grue.get_block, ids, block, slots, cap, pool)
        if os.environ.get("GRUE_PREFETCH", "1") == "1":
            inputs.prefetch(j % len(ids) if os.environ.get("GRUE_FETCH_ROTATE", "1") == "1" else 0)
        tr["prefetch"] = time.perf_counter() - t0
        t1 = time.perf_counter()
        with closing(gsortlib.merge_partitions(len(ids), inputs.get, batch, *RECORD, KEY_TYPE)) as chunks:
            tr["first"] = time.perf_counter() - t1  # creating the merger (first batch is pulled inside _save)
            n = _save(_out_path(out, j), chunks, tr)
        tr["stall"] = inputs.stall; tr["total"] = time.perf_counter() - t0
    stats = dict(overflow_count=inputs.overflows, max_live_fetched_bytes=inputs.peak,
                 longest_refill_chain=inputs.longest, partition_bytes=n,
                 **{f"t_{k}": round(v, 4) for k, v in tr.items()})
    if os.environ.get("GRUE_REDUCE_TRACE") == "1":
        with open("/tmp/grue_reduce_trace.jsonl", "a") as f:
            f.write(json.dumps(dict(j=j, **stats)) + "\n")
    return j, socket.gethostname(), n, stats


def _part_records(out):
    """Records per output part: GRUE_S3_PART_MB, at least S3's 5 MiB minimum, in whole 100-byte records."""
    return ((max(5 << 20, PART) if out.startswith("s3://") else PART) + 99) // 100


def gmap(path, r, use_isort=False):
    """Sort and partition one input file, or several (a list) as one run: at 100 TB, 50,000 files
    would exceed the merger's 32,767-run limit, so two files per map make 25,000 runs."""
    import grue

    sl = _sortlib(use_isort)
    part = _load_all(path)
    bounds = r if isinstance(r, list) else sl.get_boundaries(r)
    blocks = sl.sort_and_partition(part, bounds)
    blocks += [(0, 0)] * (len(bounds) - len(blocks))  # it stops early if the last ranges are empty
    return grue.Blocks([memoryview(part[o:o + s]) for o, s in blocks])


def gred(j: int, ids: list, block: int, out: str, use_isort=False):
    global _POOL
    import socket
    from concurrent.futures import ThreadPoolExecutor

    import grue
    import numpy as np

    sl = _sortlib(use_isort)
    if _POOL is None:
        _POOL = ThreadPoolExecutor(int(os.environ.get("GRUE_FETCH_THREADS", "16")))
    k = j % len(ids) if os.environ.get("GRUE_FETCH_ROTATE", "1") == "1" else 0  # reducers start on different peers
    t0, blocks = time.perf_counter(), []
    tr = {"start": time.time()}
    sp = SPLIT if not RECORD else 1  # each reducer merges `sp` consecutive pieces of every map's run
    want = [(i, block * sp + t) for i in ids[k:] + ids[:k] for t in range(sp)]
    for b in _POOL.map(lambda w: grue.get_block(*w), want):
        blocks.append(np.frombuffer(b, dtype=np.uint8))
        if len(blocks) == len(want) // 2:
            tr["half"] = time.perf_counter() - t0
    tr["fetch"] = time.perf_counter() - t0
    blocks = [b for b in blocks if b.size]
    n = _save(_out_path(out, j), sl.merge_partitions(len(blocks), lambda i, d: blocks[i] if d == 0 else None, _part_records(out)), tr)
    if os.environ.get("GRUE_REDUCE_TRACE") == "1":  # one JSON line per reducer, on its host
        tr.update(j=j, total=time.perf_counter() - t0, bytes=n)
        with open("/tmp/grue_reduce_trace.jsonl", "a") as f:
            f.write(json.dumps({k: round(v, 3) if isinstance(v, float) else v for k, v in tr.items()}) + "\n")
    return j, socket.gethostname(), n


def _clean_outputs(_i: int) -> int:
    import glob

    n = 0
    for f in glob.glob(f"{OUT}/**/output-*", recursive=True):
        try:
            os.unlink(f)
            n += 1
        except FileNotFoundError:
            pass
    return n


def _balanced_maps(m, margs, cpus, mem_mb, slack=1.02):
    """Run the maps with no node taking more than `slack` times an even share. Map outputs spill to local
    disk, and free work stealing let the fastest node take ~10% more than average: at 100 TB that overflows
    its disk. Each node is refilled with a placement hint as its own maps finish, until it reaches the cap."""
    import math

    import grue

    nodes = [n for n in grue.get_client().list_nodes() if not n.draining]
    # One slot of slack per node: a hinted node that briefly looks full sends the map elsewhere, past the cap.
    slots = {n.node_id: min(n.total_resources.cpus // cpus, n.total_resources.memory_mb // mem_mb) - 1 for n in nodes}
    slots = {k: v for k, v in slots.items() if v > 0}
    cap = math.ceil(len(margs) / len(slots) * slack)
    given, owner, maps, pending = dict.fromkeys(slots, 0), {}, [], []

    def give(nid):
        r = m.options(node=nid).remote(*margs[len(maps)])
        maps.append(r); owner[r] = nid; given[nid] += 1; pending.append(r)

    for nid, k in slots.items():
        for _ in range(k):
            if len(maps) < len(margs):
                give(nid)
    while pending:  # a failed map is "ready" too; it fails its reducers
        ready, pending[:] = grue.wait(pending, num_returns=1, timeout=60)
        for r in ready:
            if len(maps) < len(margs) and given[owner[r]] < cap:
                give(owner[r])
    print("maps per node", sorted(given.values()), flush=True)
    return maps


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--reducers", type=int, default=48)
    p.add_argument("--trials", type=int, default=3)
    p.add_argument("--isort", action="store_true", help="use the Indy in-place kernel on every worker")
    p.add_argument("--sample", type=int, default=0, help="Daytona: keys sampled per input file to pick ranges")
    p.add_argument("--out", default=os.path.expanduser("~/exo_compare.jsonl"))
    a = p.parse_args()
    if a.isort and (RECORD or a.sample):
        p.error("--isort requires fixed Indy ranges and 100-byte records")
    map_args = reduce_args = (True,) if a.isort else ()
    with open(os.environ.get("GRUE_MANIFEST", "/mnt/ssd/exo/input-manifest.csv")) as f:
        files = [row[3] for row in csv.reader(f)]
    per = int(os.environ.get("GRUE_MAP_FILES", "1"))
    if per < 1 or not files or len(files) % per or a.reducers < 1 or SPLIT < 1:
        p.error("need positive reducers, SPLIT and MAP_FILES dividing a nonempty manifest")
    runs = len(files) // per
    if PART <= 0 or IO_THREADS <= 0 or UP_INFLIGHT <= 0 or int(os.environ.get("GRUE_FETCH_THREADS", "16")) <= 0:
        p.error("part size, thread counts and upload concurrency must be positive")
    # Stress tests only. Collapse the first K ranges into reducer K-1.
    collapse = int(os.environ.get("GRUE_TEST_BAD_BOUNDARIES", "0"))
    if collapse and not (RECORD and 2 <= collapse <= a.reducers):
        p.error("GRUE_TEST_BAD_BOUNDARIES requires Daytona and 2..reducers ranges")
    window = int(os.environ.get("GRUE_REDUCE_WINDOW", a.reducers))
    if window < 1:
        p.error("GRUE_REDUCE_WINDOW must be positive")
    if RECORD:
        if a.sample <= 0 or len(RECORD) != 3 or a.reducers * SPLIT >= 2**32:
            p.error("Daytona needs positive --sample, record size/offset/key length and uint32 slots")
        rs, ko, kl = RECORD
        if not (kl > 0 and 0 <= ko <= rs - kl and (KEY_TYPE == "bytes" or (KEY_TYPE in ("u64be", "i64le") and kl == 8))):
            p.error("invalid GRUE_RECORD or GRUE_KEY_TYPE")
        cap = _piece_cap(runs, rs)
        if os.environ.get("GRUE_SORT_OUT", OUT).startswith("s3://") and (PART + rs - 1) // rs * rs > 5 << 30:
            p.error("record-aligned S3 part exceeds 5 GiB")
        map_args, reduce_args = (cap,), (cap, a.reducers * SPLIT)
        print(f"Daytona runs={runs} cap={cap} input_bytes={RED_INPUT} refill={REFILL} part_bytes={PART} "
              f"test_bad_boundaries={collapse}", flush=True)
    elif not a.isort and runs * SPLIT > 32767:
        p.error("too many runs for sortlib's int16 merger")
    import grue

    addr, work_dir, _node_id = os.environ["GRUE_ATTACH"].split(",")
    grue.init(address=addr, node_sock=work_dir + "/node.sock", shm_dir=work_dir + "/shm")
    try:

        mc = int(os.environ.get("GRUE_MAP_CPUS", "1"))
        # Declare real memory so grue admits only what fits: a map holds its whole run (per x 2 GB input
        # files) plus sorting space; a reducer holds its fetched pieces (~2 GB) plus merge and upload buffers.
        map_mb = int(os.environ.get("GRUE_MAP_MEM_MB", str(per * 2048 * 2 + 1024)))
        red_mb = int(os.environ.get("GRUE_RED_MEM_MB", "5120" if RECORD else "3072"))
        opts = dict(auto_resize_on_oom=True, max_oom_retries=2)
        m = grue.remote(gmap_any if RECORD else gmap, cpus=mc, memory_mb=map_mb, **opts)
        rd = grue.remote(gred_any if RECORD else gred, memory_mb=red_mb, **opts)
        grue.get([grue.remote(lambda i: i).remote(i) for i in range(48)])
        clean = grue.remote(_clean_outputs)
        for trial in range(-1, a.trials):
            # Like Exoshuffle's harness: delete the previous trial's output (and its dirty
            # page cache) on every node before timing, so trials don't pay for writeback.
            grue.get([clean.remote(i) for i in range(48)])
            t0 = time.perf_counter()
            if RECORD:
                samples = grue.get([grue.remote(gsample_any).remote(f, a.sample) for f in files])
                bounds = _any_bounds(samples, a.reducers)
                del samples
                if collapse:
                    bounds[:collapse] = [bounds[0]] * collapse
            else:
                bounds = sampled_bounds(files, a.reducers * SPLIT, a.sample) if a.sample else a.reducers * SPLIT
            sample_s = time.perf_counter() - t0 if a.sample else 0
            print(f"sample_s={sample_s:.3f}", flush=True)
            if isinstance(bounds, list):
                bounds = grue.put(bounds)  # one copy, not one serialized into every map's arguments
            margs = [(files[i] if per == 1 else files[i:i + per], bounds, *map_args) for i in range(0, len(files), per)]
            if os.environ.get("GRUE_MAP_BALANCE", "1") == "1":
                maps = _balanced_maps(m, margs, mc, map_mb)
            else:
                maps = [m.remote(*x) for x in margs]
                pending = maps
                while pending:  # the control plane caps one wait at an hour; a failed map fails its reducers
                    _, pending = grue.wait(pending, num_returns=len(pending), timeout=60)
            ids = grue.put([x.object_id for x in maps])  # one copy, not one per reducer
            t_map = time.perf_counter() - t0
            out = f"{os.environ.get('GRUE_SORT_OUT', OUT)}/t{trial + 1}"  # fresh outputs every trial
            # Bound pending scheduler work during cold block lookups. Keep maps alive throughout.
            if window >= a.reducers:
                res = grue.get([rd.remote(j, ids, j, out, *reduce_args) for j in range(a.reducers)])
            else:
                res = [None] * a.reducers
                pending, next_j = [], 0
                while pending or next_j < a.reducers:
                    while len(pending) < window and next_j < a.reducers:
                        pending.append(rd.remote(next_j, ids, next_j, out, *reduce_args))
                        next_j += 1
                    ready, pending = grue.wait(pending, num_returns=1, timeout=60)
                    if ready:
                        for result in grue.get(ready):
                            res[result[0]] = result
            dt = time.perf_counter() - t0
            del maps
            total = sum(r[2] for r in res)
            row = {"engine": "grue-isort" if a.isort else "grue-sortlib", "trial": trial, "s": round(dt, 3), "map_s": round(t_map, 3), "bytes": total,
                   "nodes": int(os.environ.get("NODES", "3")), "maps": runs, "reducers": a.reducers, "sample": a.sample, "max_out": max(r[2] for r in res)}
            row["sample_s"] = round(sample_s, 3)
            if RECORD:
                row.update(piece_bytes=cap, test_bad_boundaries=collapse,
                           overflow_count=sum(r[3]["overflow_count"] for r in res),
                           max_live_fetched_bytes=max(r[3]["max_live_fetched_bytes"] for r in res),
                           longest_refill_chain=max(r[3]["longest_refill_chain"] for r in res),
                           max_partition_bytes=row["max_out"])
            print(json.dumps(row), flush=True)
            if trial >= 0:
                with open(a.out, "a") as f:
                    f.write(json.dumps(row) + "\n")
    finally:
        grue.shutdown()


if __name__ == "__main__":
    main()
