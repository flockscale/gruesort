"""The shuffle layout, bounded merge, uploads and validation against fakes, the price model, and the demo end to end."""
import io
import os
import random
import struct
import sys
import unittest
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pytest

from gruesort import config, demo, sort
from gruesort import gensort as val


def layout(buf, sizes, rs, cap, split=1):
    offsets = []
    pos = 0
    for size in sizes:
        offsets.append((pos, size))
        pos += size
    assert pos == len(buf)
    fake = SimpleNamespace(sort_and_partition=lambda *args: (buf, offsets))
    with patch.dict(sys.modules, grue=SimpleNamespace(Blocks=list), gsortlib=fake), \
            patch.multiple(sort, RECORD=(rs, 0, 1), SPLIT=split, _load_all=lambda path: buf):
        return sort.gmap_any("file", [bytes(1)] * len(sizes), cap)


class Pieces(unittest.TestCase):
    def test_budget(self):
        with patch.multiple(sort, MAX_PIECE=102400, RED_INPUT=2560000000):
            self.assertEqual(sort._piece_cap(25000, 100), 102400)
            self.assertEqual(sort._piece_cap(50000, 200), 51200)
            self.assertEqual(sort._piece_cap(1, 99), 102366)
            with self.assertRaises(ValueError):
                sort._piece_cap(25000, 102401)
        with patch.multiple(sort, MAX_PIECE=13, RED_INPUT=240):
            self.assertEqual(sort._piece_cap(10, 4), 12)
        with patch.object(sort, "RED_INPUT", 999):
            with self.assertRaises(ValueError):
                sort._piece_cap(10, 100)

    def test_layout_and_escape(self):
        # Even a byte-for-byte valid descriptor must survive as ordinary data.
        collision = struct.pack(sort._DESC, b"GRU1", 4, 2, 6, 96)
        for rs in (1, 3, 8, 12, 24):
            buf = bytearray(b"x" * 48 + collision + b"y" * 120)
            blocks = layout(buf, [48, 0, 24, 120], rs, 48)
            self.assertEqual(list(map(len, blocks)), [48, 0, 24, 24, 24, 48, 48, 24])
            self.assertEqual(sort._descriptor(blocks[2], 4, 48, rs), (4, 24))
            self.assertEqual(sort._descriptor(blocks[3], 4, 48, rs), (5, 120))
            payload = blocks[:2] + blocks[4:]
            self.assertTrue(all(x.obj is buf for x in payload))
            self.assertEqual(b"".join(payload), buf)
        buf = bytearray(1000)
        blocks = layout(buf, [300, 700], 100, 300)
        self.assertEqual(list(map(len, blocks)), [300, 24, 300, 300, 100])
        self.assertEqual(sort._descriptor(blocks[1], 2, 300, 100), (2, 700))

    def test_invalid(self):
        for fields in [(b"oops", 2, 2, 4, 64), (b"GRU1", 1, 2, 4, 64),
                       (b"GRU1", 2, 2, 3, 64), (b"GRU1", 2, 1, 4, 64),
                       (b"GRU1", 2, 2, 4, 63), (b"GRU1", 2, 1, 4, 16)]:
            with self.assertRaises(ValueError):
                sort._descriptor(struct.pack(sort._DESC, *fields), 2, 32, 4)
        with patch.multiple(sort, RECORD=(4, 0, 1), SPLIT=1):
            for blocks in [[bytes(3)], [bytes(36)], [bytes(24)], layout(bytes(64), [64], 4, 32)]:
                if len(blocks) > 1:
                    blocks[1] = bytes(28)
                inputs = sort._MergeInputs(lambda _, j: blocks[j], [0], 0, 1, 32, None)
                with self.assertRaises(ValueError):
                    inputs.get(0, 0)

    def test_adversarial_refill(self):
        # Independently measure returned buffer lifetimes, including descriptors
        # and completed asynchronous reads, while exhausting runs round-robin.
        runs, cap = 8, 64
        data = [bytes([i]) * (cap * 300 + 24) for i in range(runs)]
        for split, spare, limit in [(1, 0, 32), (1, 2, 32), (3, 8, 2), (1, 8, 0)]:
            budget = (runs + spare) * cap
            tables = [layout(x, [len(x)], 4, cap, split) for x in data]
            live = peak = 0
            lock = Lock()

            def release(n):
                nonlocal live
                with lock:
                    live -= n

            def fetch(i, j):
                nonlocal live, peak
                block = memoryview(bytes(tables[i][j]))
                with lock:
                    live += len(block)
                    peak = max(peak, live)
                weakref.finalize(block, release, len(block))
                return block

            with patch.multiple(sort, RECORD=(4, 0, 1), SPLIT=split, RED_INPUT=budget, REFILL=limit), \
                    ThreadPoolExecutor(4) as pool:
                inputs = sort._MergeInputs(fetch, range(runs), 0, split, cap, pool)
                inputs.prefetch(3)
                heads = [inputs.get(i, 0) for i in range(runs)]
                self.assertEqual(len(inputs.pending), min(limit, spare))
                result = [bytearray() for _ in data]
                depth = 0
                while any(heads):
                    depth += 1
                    for i in range(runs):
                        result[i].extend(heads[i])
                        heads[i] = None
                        heads[i] = inputs.get(i, depth)
                        self.assertLessEqual(len(inputs.pending), min(limit, spare))
                self.assertEqual(result, data)
                self.assertEqual(inputs.longest, depth - 1)
                self.assertEqual(inputs.overflows, runs * split)
                self.assertEqual(inputs.live, 0)
                self.assertLessEqual(inputs.peak, budget)
            self.assertEqual(live, 0)
            self.assertLessEqual(peak, budget)

    def test_synchronous_and_empty(self):
        tables = [layout(bytes(n), [n], 4, 32, 3) for n in (0, 4, 288)]
        with patch.multiple(sort, RECORD=(4, 0, 1), SPLIT=3):
            inputs = sort._MergeInputs(lambda i, j: tables[i][j], range(3), 0, 3, 32, None)
            self.assertFalse(inputs.get(0, 0))
            self.assertEqual(len(inputs.get(1, 0)), 4)
            self.assertFalse(inputs.get(1, 1))
            self.assertEqual(sum(len(inputs.get(2, d)) for d in range(9)), 288)
            self.assertIsNone(inputs.get(2, 9))

    def test_reducer(self):
        # Model the kernel's release-before-refill contract without NumPy.
        def merge(n, get, batch, *spec):
            heads = [get(i, 0) for i in range(n)]
            depth = [0] * n
            while any(heads):
                i = min((i for i in range(n) if heads[i]), key=lambda i: heads[i][0])
                yield heads[i][:1]
                heads[i] = heads[i][1:]
                if not heads[i]:
                    heads[i] = None
                    depth[i] += 1
                    heads[i] = get(i, depth[i])

        data = [bytes(range(i, 256, 3)) for i in range(3)] + [bytes(24), b""]
        tables = [layout(x, [0, len(x)], 1, 32) for x in data]
        fetched = []

        def fetch(i, j):
            fetched.append((i, j))
            return tables[i][j]

        with TemporaryDirectory() as out, patch.dict(sys.modules, grue=SimpleNamespace(get_block=fetch),
                gsortlib=SimpleNamespace(merge_partitions=merge)), patch.multiple(sort, RECORD=(1, 0, 1),
                RED_INPUT=192, SPLIT=1), patch.dict(os.environ, GRUE_REDUCE_TRACE="0", GRUE_FETCH_THREADS="1",
                GRUE_PREFETCH="1", GRUE_FETCH_ROTATE="1"):
            _, _, n, stats = sort.gred_any(1, range(5), 1, out, 32, 2)
            self.assertEqual(fetched[0], (1, 1))
            self.assertEqual(n, 280)
            self.assertEqual(stats["overflow_count"], 3)
            self.assertEqual(stats["longest_refill_chain"], 2)
            self.assertLessEqual(stats["max_live_fetched_bytes"], 192)
            self.assertEqual(next(Path(out).glob("output-*")).read_bytes(), bytes(sorted(b"".join(data))))

    def test_native_merge(self):
        rng = random.Random(41)
        records = [i.to_bytes(4, "big") for i in range(3001)]
        rng.shuffle(records)
        bounds = [bytes(4), (2500).to_bytes(4, "big")]
        fake = SimpleNamespace(Blocks=list, get_block=lambda i, j: tables[i][j])
        with TemporaryDirectory() as out, patch.dict(sys.modules, grue=fake), \
                patch.dict(os.environ, GRUE_REDUCE_TRACE="0", GRUE_PREFETCH="1"), \
                patch.multiple(sort, RECORD=(4, 0, 4), KEY_TYPE="bytes", SPLIT=2, PART=256,
                               RED_INPUT=640, _load_all=lambda i: bytearray(b"".join(records[i::8]))):
            tables = [sort.gmap_any(i, bounds, 64) for i in range(8)]
            for j in range(2):
                result = sort.gred_any(j, list(range(8)), j, out, 64, 4)
                self.assertLessEqual(result[3]["max_live_fetched_bytes"], 640)
            self.assertEqual(b"".join(x.read_bytes() for x in sorted(Path(out).glob("output-*"))),
                             b"".join(sorted(records)))


class FakeS3:
    def __init__(self, failure=None):
        self.failure = failure
        self.uploads, self.done, self.aborted = {}, {}, []

    def create_multipart_upload(self, Bucket, Key):
        self.uploads[Key] = {}
        return {"UploadId": Key}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):
        if self.failure == (Key, PartNumber):
            raise IOError("failed part")
        self.uploads[UploadId][PartNumber] = Body
        return {"ETag": str(PartNumber)}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):
        parts = self.uploads[UploadId]
        assert Key == UploadId
        assert MultipartUpload["Parts"] == [
            {"PartNumber": i, "ETag": str(i)} for i in range(1, len(parts) + 1)]
        if self.failure == Key:
            raise IOError("failed completion")
        self.done[Key] = b"".join(parts[i] for i in sorted(parts))

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self.aborted.append(UploadId)

    def put_object(self, Bucket, Key, Body):
        self.done[Key] = Body


class Output(unittest.TestCase):
    base = "a/output-000000002a"
    path = "s3://bucket/" + base

    def test_rotation(self):
        def chunks(n):
            buf = bytearray(1)
            for i in range(n):
                buf[0] = i % 256
                yield memoryview(buf)

        for n in (0, 3, 7, 9001):
            limit = 3 if n < 9000 else 9000
            s3 = FakeS3()
            with patch.multiple(sort, _S3=s3, SEGMENT_PARTS=limit, UP_INFLIGHT=2), TemporaryDirectory() as tmp:
                self.assertEqual(sort._save(self.path, chunks(n)), n)
                expected = {f"{self.base}-{i // limit:06d}": bytes(j % 256 for j in range(i, min(n, i+limit)))
                            for i in range(0, max(1, n), limit)}
                self.assertEqual(s3.done, expected)
                self.assertEqual(sort._save(tmp + "/" + self.base, chunks(n)), n)
                self.assertEqual({str(p.relative_to(tmp)): p.read_bytes() for p in Path(tmp).glob("a/*")}, expected)

    def test_abort(self):
        failed = self.base + "-000001"
        for failure in ((failed, 1), failed):
            s3 = FakeS3(failure)
            with patch.multiple(sort, _S3=s3, SEGMENT_PARTS=2), self.assertRaises(IOError):
                sort._save(self.path, [memoryview(b"x")] * 4)
            self.assertEqual(s3.aborted, [failed])
            self.assertEqual(s3.done, {self.base + "-000000": b"xx"})

    def test_validation_windows(self):
        def get_object(Bucket, Key, IfMatch, Range):
            if IfMatch != "v1":
                raise IOError("PreconditionFailed")
            start, end = map(int, Range[6:].split("-"))
            return {"Body": io.BytesIO(objects[Key][start:end+1])}

        def valsort(args, **kw):
            args[2].write_bytes(args[3].read_bytes()[:1])

        objects = {"0/output-0000000000-000000": b"a"*100 + b"b"*100,
                   "0/output-0000000000-000001": b"c"*100, "1/output-0000000001-000000": b""}
        with TemporaryDirectory() as tmp, patch.object(val, "WINDOW", 100), \
                patch.object(val.subprocess, "run", valsort):
            for item in objects.items():
                val.summarize(SimpleNamespace(get_object=get_object), "bucket", (item[0], len(item[1]), "v1"), Path(tmp))
            self.assertEqual(b"".join(p.read_bytes() for p in sorted(Path(tmp).glob("*.sum"))), b"abc")
            self.assertEqual(len(list(Path(tmp).iterdir())), 3)
            with self.assertRaises(IOError):  # replaced since it was listed
                val.summarize(SimpleNamespace(get_object=get_object), "bucket", ("0/output-0000000000-000000", 200, "v2"), Path(tmp))

    def test_summaries_of_another_run_are_refused(self):
        key = "r/t0/0/output-0000000000-000000"
        item = (key, 100, "v1")
        with TemporaryDirectory() as tmp, patch.multiple(val, install=lambda: None, s3_client=lambda: None):
            (Path(tmp) / val.summary_name("bucket", item)).write_bytes(b"")
            for uri, now in [("s3://other/r/t0", item), ("s3://bucket/r/t0", ("q" + key, 100, "v1")),
                             ("s3://bucket/r/t0", (key, 100, "v2")), ("s3://bucket/r/t0", (key, 200, "v1"))]:
                with patch.object(val, "list_output", lambda *a: [now]), self.assertRaisesRegex(SystemExit, "not of exactly"):
                    val.check_run(uri, 1, "unused", tmp)

    def test_generate_refuses_to_overwrite(self):
        def paginate(**kw):
            return [{"Contents": [{"Key": "in/1/input-0000000001"}]}]

        s3 = SimpleNamespace(get_paginator=lambda _: SimpleNamespace(paginate=paginate))
        with TemporaryDirectory() as tmp, patch.multiple(val, install=lambda: None, s3_client=lambda: s3):
            with self.assertRaisesRegex(SystemExit, "already holds 1"):
                val.make_input("s3://b/in", 4, 1, 2, 10, True, tmp + "/x", 1)

    def test_validation_order(self):
        rows = [("z/output-0000000000-000000", 100, "e"), ("z/output-0000000000-000001", 200, "e"),
                ("a/output-0000000001-000000", 0, "e")]
        self.assertEqual(val.ordered(reversed(rows), 2), rows)
        for bad in [rows[1:], rows[:2], rows * 2, [rows[0], ("output-0000000000-000002", 100), rows[2]]]:
            with self.assertRaises(ValueError):
                val.ordered(bad, 2)


def test_checksum_ignores_order_but_not_mixed_records():
    recs = np.random.default_rng(1).integers(0, 256, (1000, 100), dtype=np.uint8)
    assert demo.checksum(recs[::-1]) == demo.checksum(recs)
    mixed = recs.copy()
    mixed[:2, 10:] = recs[1::-1, 10:]  # two records swap payloads but keep their keys
    assert demo.checksum(mixed) != demo.checksum(recs)


def test_wide_records():
    demo.checksum(np.zeros((3, 5000), dtype=np.uint8))


def test_refuses_to_delete_old_outputs(tmp_path, monkeypatch):
    monkeypatch.setattr(sort, "OUT", str(tmp_path))
    config.refuse_old_outputs()
    (tmp_path / "t0").mkdir()
    (tmp_path / "t0/output-0000000000-000000").write_text("precious")
    with pytest.raises(SystemExit):
        config.refuse_old_outputs()


@pytest.mark.parametrize("wall, map_s, dollars", [  # the three uniform runs and the skewed one, as reported in the paper
    (3791.966, 1965.937, 73.37), (3921.631, 1975.475, 75.70), (3902.931, 2108.640, 75.31), (5494.491, 2163.755, 103.93)])
def test_reported_costs(wall, map_s, dollars):
    assert round(config.cost(wall, map_s, 50_000, 50_000, 40)["per_100TB"], 2) == dollars


@pytest.mark.parametrize("layout, skew", [("100,0,10", False), ("100,0,10", True), ("37,30,5", False)])
def test_sorts_on_two_local_nodes(layout, skew):
    demo.run(0.05, layout, skew, keep=False)
