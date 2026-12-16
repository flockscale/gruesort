"""Get the official gensort 1.5, make this node's share of the input with it, and validate output with its valsort."""

import csv
import hashlib
import io
import os
import re
import shutil
import subprocess
import tarfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

URL = "http://www.ordinal.com/try.cgi/gensort-1.5.tar.gz"
SHA256 = "7f7573783d8298cef3dd4aa1db8225c914de1a0cfed283965ea20b69838a67ad"
HOME = Path(os.environ.get("GRUESORT_HOME", Path.home() / ".gruesort"))
TOOLS = HOME / "gensort-1.5"
WINDOW = 2_000_000_000  # bytes validated at a time, per thread


def install() -> None:
    """gensort is GPL, so it is not in this package: download the source, check its hash, compile it."""
    if (TOOLS / "valsort").exists():
        return
    data = urllib.request.urlopen(URL, timeout=60).read()
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise SystemExit(f"{URL} does not have the expected SHA-256")
    HOME.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        tar.extractall(HOME, filter="data")
    subprocess.run(["make", "-s", "USE_SUMP_PUMP=0", "gensort", "valsort"], cwd=TOOLS, check=True)


def s3_client():
    import boto3
    from botocore.config import Config

    return boto3.client("s3", config=Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=80))


def split_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("s3://"):
        raise SystemExit(f"expected s3://bucket/prefix, got {uri}")
    bucket, _, prefix = uri[5:].partition("/")
    return bucket, prefix.strip("/")


def make_input(dest: str, files: int, index: int, nodes: int, records: int, skew: bool, scratch: str, jobs: int) -> list:
    """Generate and upload files index, index + nodes, ...: file i starts at record i * records. Returns manifest rows."""
    install()
    s3, (bucket, prefix) = s3_client(), split_uri(dest)
    mine = {i: f"{prefix}/{i & 15:x}/input-{i:010x}" for i in range(index, files, nodes)}
    taken = {o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/")
             for o in p.get("Contents", [])} & set(mine.values())
    if taken:
        raise SystemExit(f"{dest} already holds {len(taken)} of these input files: use a new name")
    os.makedirs(scratch, exist_ok=True)

    def one(i: int) -> tuple:
        key = mine[i]
        path = f"{scratch}/{os.path.basename(key)}"
        try:
            p = subprocess.run([TOOLS / "gensort", *(["-s"] if skew else []), "-c", f"-b{i * records}", str(records), path],
                               check=True, capture_output=True, text=True)
            s3.upload_file(path, bucket, key)
            return f"{i:010x}", "", "", f"s3://{bucket}/{key}", records * 100, p.stderr.strip()
        finally:
            Path(path).unlink(missing_ok=True)

    with ThreadPoolExecutor(jobs) as pool:
        return list(pool.map(one, mine))


def require_empty(uri: str) -> None:
    bucket, prefix = split_uri(uri)
    if s3_client().list_objects_v2(Bucket=bucket, Prefix=prefix + "/", MaxKeys=1)["KeyCount"]:
        raise SystemExit(f"{uri} already holds objects: use a new name")


def ordered(objects, reducers: int) -> list:
    """Ignore the distribution prefix. Require reducers 0..R-1, each with segments 0..N."""
    rows = sorted(objects, key=lambda item: os.path.basename(item[0]))
    last, segment, previous = -1, -1, 0
    for key, size, *_ in rows:
        match = re.fullmatch(r"output-([0-9a-f]{10})-([0-9]{6})", os.path.basename(key))
        if not match or size < 0 or size % 100:
            raise ValueError(f"bad segment {key} ({size} bytes)")
        j, s = int(match[1], 16), int(match[2])
        if (j, s) not in ((last + 1, 0), (last, segment + 1)) or (s and (not size or not previous)):
            raise ValueError(f"missing, duplicate or empty continuation at {key}")
        last, segment, previous = j, s, size
    if last + 1 != reducers:
        raise ValueError(f"expected {reducers} reducers, found {last + 1}")
    return rows


def list_output(s3, uri: str, reducers: int) -> list:
    bucket, prefix = split_uri(uri)
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/")
    return ordered(((o["Key"], o["Size"], o["ETag"]) for p in pages for o in p.get("Contents", [])), reducers)


def summary_name(bucket: str, item) -> str:
    """Names the exact object a summary describes: another bucket, key, size or version gives another name."""
    identity = hashlib.sha256(repr((bucket, *item)).encode()).hexdigest()
    return f"{os.path.basename(item[0])}.{identity}.sum"


def summarize(s3, bucket: str, item, directory: Path) -> None:
    """valsort -o over one output object, in windows. Empty objects get an empty summary. Reading fails if the object is
    no longer the version that was listed."""
    key, size, etag = item
    dest = directory / summary_name(bucket, item)
    tmp, part, summary = (dest.with_suffix(x) for x in (".tmp", ".part", ".partial"))
    try:
        with tmp.open("wb") as out:
            for start in range(0, size, WINDOW):
                end = min(start + WINDOW, size)
                for attempt in range(3):
                    try:
                        body = s3.get_object(Bucket=bucket, Key=key, IfMatch=etag, Range=f"bytes={start}-{end - 1}")["Body"]
                        with closing(body), part.open("wb") as f:
                            shutil.copyfileobj(body, f, 1 << 20)
                            if f.tell() != end - start:
                                raise IOError(f"short download of {key}")
                        break
                    except Exception:
                        if attempt == 2:
                            raise
                subprocess.run([TOOLS / "valsort", "-o", summary, part], check=True, capture_output=True)
                out.write(summary.read_bytes())
        os.replace(tmp, dest)
    finally:
        for path in (tmp, part, summary):
            path.unlink(missing_ok=True)


def validate_share(uri: str, reducers: int, index: int, nodes: int, directory: str, jobs: int) -> int:
    install()
    s3, d = s3_client(), Path(directory)
    if d.exists() and any(d.iterdir()):
        raise SystemExit(f"{d} is not empty: summaries of another run would be taken for this one's")
    d.mkdir(parents=True, exist_ok=True)
    mine = list_output(s3, uri, reducers)[index::nodes]
    with ThreadPoolExecutor(jobs) as pool:
        list(pool.map(lambda item: summarize(s3, split_uri(uri)[0], item, d), mine))
    return len(mine)


def check_run(uri: str, reducers: int, manifest: str, directory: str) -> str:
    """Every output object, at its current version, has a summary, the order holds across all of them, and records, bytes and checksum equal the
    input's. Returns valsort's report, or raises."""
    install()
    rows = list_output(s3_client(), uri, reducers)
    d = Path(directory)
    paths = [d / summary_name(split_uri(uri)[0], item) for item in rows]
    if set(paths) != set(d.glob("*.sum")):
        raise SystemExit("the summaries are not of exactly these output objects and versions")
    combined = d / "all"
    with combined.open("wb") as out:
        for path in paths:
            out.write(path.read_bytes())
    p = subprocess.run([TOOLS / "valsort", "-s", combined], capture_output=True, text=True)
    report = " ".join((p.stderr + p.stdout).split())
    with open(manifest) as f:
        inputs = list(csv.reader(f))
    size, total = sum(int(r[4]) for r in inputs), sum(int(r[5], 16) for r in inputs)
    records, output_sum = re.search(r"Records: (\d+)", report), re.search(r"Checksum: ([0-9a-f]+)", report)
    if (p.returncode or "SUCCESS" not in report or not records or not output_sum or int(records[1]) != size // 100
            or int(output_sum[1], 16) != total or sum(n for _, n, _ in rows) != size):
        raise SystemExit(f"INVALID: {report} | input records {size // 100} checksum {total:x}")
    return f"VALID: {report} | input checksum {total:x} matches"
