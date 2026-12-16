"""The C++ kernel. All expected orders come from NumPy."""
import subprocess
import sys
import weakref
from pathlib import Path

import numpy as np

from gsortlib import merge_partitions, sort_and_partition

FORMATS = [(100, 0, 10, "bytes"), (64, 4, 12, "bytes"), (37, 30, 5, "bytes"),
           (200, 100, 32, "bytes"), (128, 16, 16, "bytes"), (16, 0, 16, "bytes"),
           (100, 8, 8, "i64le"), (100, 0, 8, "u64be")]


def keys(a, spec):
    _, off, width, kind = spec
    dtype = {"bytes": f"V{width}", "i64le": "<i8", "u64be": ">u8"}[kind]
    return np.ascontiguousarray(a[:, off:off+width]).view(dtype).ravel()


def check_sorted(original, flat, spec, expected):
    assert np.array_equal(keys(flat.reshape(original.shape), spec), expected)
    def canonical(a):
        return np.sort(a.ravel().view(f"V{spec[0]}")).tobytes()
    before, after = canonical(original), canonical(flat)
    assert after == before


def exercise(spec, mode, n):
    rs, off, width, kind = spec
    rng = np.random.default_rng(167)
    a = rng.integers(256, size=(n, rs), dtype=np.uint8)
    k = a[:, off:off+width]
    if mode == "equal":
        k[:] = 0
    elif mode == "skew":
        k[:n*9//10, :-1] = 7
        k[:n//2] = 7
    elif mode == "tail":
        # Several small radix bins with only the final four bits varying.
        if kind == "i64le":
            k = k[:, ::-1]
        k[:, 0] %= 16
        k[:, 1:-1] = 7
        k[:, -1] %= 16
    elif kind == "i64le":
        for row, v in zip(k, [0, -1, 1, -2**63, 2**63-1]):
            row[:] = np.frombuffer(v.to_bytes(8, "little", signed=True), np.uint8)
    else:
        k[0], k[1] = 0, 255

    gold = a[np.argsort(keys(a, spec), kind="stable")]
    ordered = keys(gold, spec)
    minimum = (-2**63).to_bytes(8, "little", signed=True) if kind == "i64le" else bytes(width)
    bounds = [minimum, minimum]
    cuts = [0, 0]
    for rank in (n//4, n//2, n*3//4, n-1):
        key = gold[rank, off:off+width].tobytes()
        bounds.append(key)
        cuts.append(int(ordered.searchsorted(ordered[rank])))
    cuts.append(n)
    flat = a.copy().ravel()
    result, parts = sort_and_partition(flat, *spec, bounds)
    assert parts == [(x*rs, (y-x)*rs) for x, y in zip(cuts, cuts[1:])]
    assert result is flat
    check_sorted(a, result, spec, ordered)

    # Splitting the original array in order makes run-id tie breaking stable.
    runs = []
    for run in np.array_split(a, 7):
        runs.append(run[np.argsort(keys(run, spec), kind="stable")])
    runs.extend([a[:0], a[:0]])
    calls = [0] * len(runs)

    def get(i, d):
        assert d == calls[i]
        calls[i] += 1
        piece = runs[i][d*41:(d+1)*41]
        return piece.tobytes() if len(piece) or i % 2 else None

    batches = [x.copy() for x in merge_partitions(len(runs), get, 113, *spec)]
    assert all(x.size == 113 * rs for x in batches[:-1])
    assert np.array_equal(np.concatenate(batches), gold.ravel())
    assert calls == [(len(run)+40)//41 + 1 for run in runs]


def test_formats():
    for spec in FORMATS:
        for mode in ("random", "skew", "equal"):
            exercise(spec, mode, 65539 if mode == "random" else 2047)


def test_key_widths():
    for width in range(1, 65):
        exercise((width+3, 3, width, "bytes"), "skew", 521)
    exercise((1, 0, 1, "bytes"), "random", 131077)
    exercise((138, 9, 129, "bytes"), "skew", 150003)
    for spec in ((21, 2, 8, "i64le"), (70, 1, 69, "bytes")):
        exercise(spec, "tail", 65537)


def test_large_stride():
    # Even one record exceeds the entire scratch budget.
    rs = 7*1024**2
    a = np.empty((3, rs), np.uint8)
    a[:] = [[2], [1], [3]]
    _, parts = sort_and_partition(a.ravel(), rs, rs-1, 1, "bytes", [b"\0", b"\x03"])
    assert parts == [(0, 2*rs), (2*rs, rs)]
    assert (a == [[1], [2], [3]]).all()


def test_skew():
    # Like gensort -s, replace varying lengths of the high end of the
    # key by zeroes or ones. Include a large bucket with a shared prefix.
    rng = np.random.default_rng(910)
    for spec in [(100, 0, 10, "bytes"), (200, 100, 32, "bytes"), (19, 3, 8, "i64le")]:
        rs, off, width, kind = spec
        a = rng.integers(256, size=(310007, rs), dtype=np.uint8)
        k = a[:, off:off+width]
        if kind == "i64le":
            k = k[:, ::-1]
        k[:160000, :-3] = 0
        for i in range(width):
            k[160000+i::width, :i] = 255 if i % 2 else 0
        minimum = bytes(7)+b"\x80" if kind == "i64le" else bytes(width)
        # Deliberately unaligned view with canaries on both sides.
        padded = np.pad(a.ravel(), 1, constant_values=99)
        result, _ = sort_and_partition(padded[1:-1], *spec, [minimum])
        assert padded[0] == padded[-1] == 99
        check_sorted(a, result, spec, np.sort(keys(a, spec)))


def test_long_ties():
    n = 180007
    for spec in [(200, 100, 32, "bytes"), (17, 9, 8, "u64be"), (21, 1, 8, "i64le")]:
        rs, off, width, kind = spec
        a = np.random.default_rng(47).integers(256, size=(n, rs), dtype=np.uint8)
        k = a[:, off:off+width]
        k[:] = 0x42
        key = k[0].tobytes()
        minimum = bytes(7)+b"\x80" if kind == "i64le" else bytes(width)
        den = 0xffffffff
        nums = [0, 1, den//3, den//3, den//2, den-1, den]
        bounds = [minimum] + [(key, num, den) for num in nums]
        for side in [0, 731]:
            k[:side] = 0
            k[side:2*side] = 0x7f
            cuts = [0] + [side + (n-2*side)*num//den for num in nums] + [n]
            result, parts = sort_and_partition(a.copy().ravel(), *spec, bounds)
            assert parts == [(x*rs, (y-x)*rs) for x, y in zip(cuts, cuts[1:])]
            check_sorted(a, result, spec, np.sort(keys(a, spec)))


def test_split_ties():
    spec = 3, 1, 1, "bytes"
    bounds = [b"\0", b"a", (b"a", 1, 3), (b"a", 2, 3), (b"a", 1, 1), b"z"]
    a = np.zeros((103, 3), np.uint8)
    a[:, 0] = np.arange(len(a))
    a[:, 1] = 97
    a[3, 1], a[5, 1] = 0, 255
    result, parts = sort_and_partition(a.ravel(), *spec, bounds)
    assert [size//3 for _, size in parts] == [1, 33, 34, 34, 0, 1]
    assert np.array_equal(np.sort(result.reshape(-1, 3)[1:-1, 0]), np.delete(np.arange(len(a)), [3, 5]))
    a[:, 1] = 97
    _, parts = sort_and_partition(a.ravel(), *spec, bounds)
    assert parts[1:4] == [(0, 102), (102, 102), (204, 105)]


def test_absent_fractional_bounds():
    prefix = bytes(8)
    bounds = [bytes(9), (prefix+b"a", 1, 2), (prefix+b"b", 1, 0xFFFFFFFF), (prefix+b"z", 1, 1)]
    _, parts = sort_and_partition(bytearray(prefix+b"b"), 9, 0, 9, "bytes", bounds)
    assert parts == [(0, 0), (0, 0), (0, 9), (9, 0)]


def test_empty_and_many_runs():
    spec = 2, 0, 2, "bytes"
    empty = np.empty(0, np.uint8)
    result, parts = sort_and_partition(empty, *spec, [bytes(2)]*3)
    assert result is empty and result.size == 0 and result.dtype == np.uint8 and parts == [(0, 0)]*3
    pieces = [b"abcd", b"ef", b"ghij", None]
    batches = merge_partitions(1, lambda i, d: pieces[d], 2, *spec)
    assert list(map(bytes, batches)) == [b"abcd", b"efgh", b"ij"]
    for n in (0, 3):
        assert list(merge_partitions(n, lambda i, d: None, 8, *spec)) == []
    n = 65536
    batches = merge_partitions(n, lambda i, d: None if d else (n-1-i).to_bytes(2, "big"), 8192, *spec)
    assert b"".join(map(bytes, batches)) == np.arange(n, dtype=">u2").tobytes()


def test_release_and_reuse():
    refs = {}

    def get(i, d):
        if d:
            assert refs[i]() is None
        if d == 3:
            raise RuntimeError("read failed")
        a = np.full(3, d, dtype=np.uint8)
        refs[i] = weakref.ref(a)
        return a

    for close in (True, False):
        it = merge_partitions(2, get, 3, 1, 0, 1, "bytes")
        first = next(it)
        assert np.shares_memory(first, next(it))
        if close:
            it.close()
        else:
            try:
                list(it)
                assert False
            except RuntimeError as exc:
                assert str(exc) == "read failed"
        assert all(ref() is None for ref in refs.values())


def test_map_reuse():
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace
    from unittest.mock import patch

    from gruesort import sort as driver

    rng = np.random.default_rng(82)
    previous = []
    with TemporaryDirectory() as tmp, patch.dict(sys.modules, grue=SimpleNamespace(Blocks=list)), \
            patch.multiple(driver, RECORD=(4, 0, 1), SPLIT=2, KEY_TYPE="bytes"):
        paths = [Path(tmp, str(i)).as_posix() for i in range(2)]
        for n in (65536, 31, 0, 70000, 70000, 65537):
            a = rng.integers(256, size=(n, 4), dtype=np.uint8)
            for path, half in zip(paths, np.array_split(a, 2)):
                half.tofile(path)
            blocks = driver.gmap_any(paths, [b"\0", b"\x80"], 102400)
            buf = blocks[0].obj
            assert len(blocks) == 4 and all(x.obj is buf for x in blocks)
            spec = 4, 0, 1, "bytes"
            check_sorted(a, buf, spec, np.sort(keys(a, spec)))
            gold = buf.tobytes()
            assert b"".join(blocks) == gold
            assert sum(map(len, blocks[:2])) == 4 * np.count_nonzero(a[:, 0] < 128)
            previous.append((blocks, gold))
        for blocks, gold in previous:
            assert b"".join(blocks) == gold


def test_invalid():
    data = np.zeros(8, np.uint8)
    for fn in [
        lambda: sort_and_partition(np.frombuffer(bytes(8), np.uint8), 1, 0, 1, "bytes", [b"\0"]),
        lambda: sort_and_partition(data, 4, 2, 3, "bytes", [bytes(3)]),
        lambda: sort_and_partition(data, 4, 0, 4, "u64be", [bytes(4)]),
        lambda: sort_and_partition(data, 3, 0, 1, "bytes", [b"\0"]),
        lambda: sort_and_partition(data, 1, 0, 1, "bytes", [b"\0", (b"a", 1, 2**32)]),
        lambda: list(merge_partitions(1, lambda i, d: b"a", 1, 3, 0, 1, "bytes")),
        lambda: list(merge_partitions(1, None, 0, 1, 0, 1, "bytes")),
        *(lambda b=b: sort_and_partition(data, 1, 0, 1, "bytes", b)
          for b in ([], [b"x"], [b""], [b"\0", b"z", b"a"], [b"\0", (b"a", 1, 2), b"a"])),
    ]:
        try:
            fn()
            assert False
        except ValueError:
            pass


# Streams 256 MiB in small pieces, in its own process. Retaining consumed pieces would exceed the memory limit.
STREAM = '''
import os
import resource
import sys

# Linux can carry the launching test runner's peak RSS through exec.
# Fork before loading NumPy to measure only the stream process.
if sys.platform == "linux":
    pid = os.fork()
    if pid:
        sys.exit(0 if os.waitpid(pid, 0)[1] == 0 else 1)

import numpy as np

from gsortlib import merge_partitions

piece = 4096
depths = 512
runs = 8


def get(i, d):
    if d == depths:
        return None
    a = np.empty((piece, 2), dtype="<u8")
    a[:, 0] = 0
    a[:, 1] = (i*depths+d)*piece + np.arange(piece)
    return a.view(np.uint8).ravel()


pos = 0
for block in merge_partitions(runs, get, 32768, 16, 0, 8, "bytes"):
    values = block.view("<u8").reshape(-1, 2)
    assert (values[:, 0] == 0).all()
    assert np.array_equal(values[:, 1], np.arange(pos, pos+len(values)))
    pos += len(values)
assert pos == runs*piece*depths
if sys.platform == "linux":
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(f"stream peak {peak/1024:.1f} MiB", flush=True)
    assert peak < 128*1024
'''


def test_rss():
    subprocess.run([sys.executable, "-c", STREAM], check=True)
