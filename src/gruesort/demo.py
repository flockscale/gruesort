"""`gruesort demo`: start a two-node grue cluster on this machine, sort generated files, check the result, stop."""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np

from gruesort import config

NODES, FILES, REDUCERS = 2, 24, 24
SORT = Path(__file__).with_name("sort.py")


def checksum(recs) -> int:
    """Hashes each whole record and adds the hashes, so the order of the records does not matter but moving bytes from
    one record to another does."""
    weights = np.random.default_rng(12345).integers(1, 2**63, recs.shape[1], dtype=np.uint64)
    total = 0
    with np.errstate(over="ignore"):
        for i in range(0, len(recs), 100_000):  # in slices: the products are eight times the size of the records
            h = (recs[i:i + 100_000] * weights).sum(axis=1, dtype=np.uint64)
            for shift, multiplier in ((30, 0xBF58476D1CE4E5B9), (27, 0x94D049BB133111EB)):  # SplitMix64's mixing steps
                h = (h ^ (h >> np.uint64(shift))) * np.uint64(multiplier)
            total += int((h ^ (h >> np.uint64(31))).sum(dtype=np.uint64))
    return total % 2**64


def generate(directory: str, files: int, per_file: int, rs: int, ko: int, kl: int, skew: bool = False) -> tuple[int, int]:
    """Write files i0, i1, ... and the manifest m.csv. With `skew`, 90% of keys share their first half."""
    os.makedirs(directory, exist_ok=True)
    total = 0
    with open(f"{directory}/m.csv", "w") as manifest:
        for f in range(files):
            rng = np.random.default_rng(f)
            recs = rng.integers(0, 256, (per_file, rs), dtype=np.uint8)
            if skew:
                recs[rng.random(per_file) < 0.9, ko:ko + kl // 2] = 7
            recs.tofile(f"{directory}/i{f}")
            total = (total + checksum(recs)) % 2**64
            manifest.write(f"{f},,,{directory}/i{f}\n")
    return files * per_file, total


def check(directory: str, rs: int, ko: int, kl: int) -> tuple[int, int, bool]:
    """(records, checksum, whether keys are in order within and across the files, taken in name order)."""
    total, count, last, in_order = 0, 0, None, True
    for name in sorted(x for x in os.listdir(directory) if x.startswith("output-")):
        recs = np.fromfile(f"{directory}/{name}", dtype=np.uint8).reshape(-1, rs)
        if not len(recs):
            continue
        keys = np.ascontiguousarray(recs[:, ko:ko + kl]).view(f"V{kl}").ravel()
        in_order &= bool((np.argsort(keys, kind="stable") == np.arange(len(keys))).all())
        if last is not None:
            in_order &= bytes(last) <= bytes(keys[0])
        last, count, total = keys[-1], count + len(recs), (total + checksum(recs)) % 2**64
    return count, total, in_order


def _ports() -> int:
    """A base port b with b, b+1, b+2 and the nodes' data ports (+1000) free."""
    for base in range(20000, 60000, 10):
        try:
            for p in (base, base + 1, base + 2, base + 1001, base + 1002):
                with socket.socket() as s:
                    s.bind(("127.0.0.1", p))
            return base
        except OSError:
            continue
    raise SystemExit("no free ports")


def _wait_for_nodes(address: str, procs: list, root: Path) -> None:
    import grue

    for _ in range(150):
        for p in procs:
            if p.poll() is not None:
                logs = "\n".join(f.read_text(errors="replace")[-1000:] for f in root.glob("*.log"))
                raise SystemExit(f"a grue process exited with {p.returncode}:\n{logs}")
        try:
            grue.init(address=address)
            joined = len(grue.get_client().list_nodes())
            grue.shutdown()
            if joined == NODES:
                return
        except grue.GrueError:
            pass
        time.sleep(0.2)
    raise SystemExit(f"the grue nodes did not start; logs are in {root}")


def run(gigabytes: float, layout: str, skew: bool, keep: bool) -> None:
    config.refuse_old_outputs()
    rs, ko, kl = map(int, layout.split(","))
    per_file = int(gigabytes * 1e9 / FILES / rs)
    file_mb = per_file * rs // 1_000_000
    task_mb, cpus = max(512, 8 * file_mb), max(2, min(8, (os.cpu_count() or 2) // NODES))
    shared = Path("/dev/shm")
    roomy = shared.is_dir() and shutil.disk_usage(shared).free > 2 << 30  # containers often have only 64 MiB
    root = Path(tempfile.mkdtemp(prefix="gruesort-", dir="/tmp"))  # short: Unix socket paths have a length limit
    work = Path(tempfile.mkdtemp(prefix="gruesort-", dir=shared)) if roomy else root
    env = {**os.environ, **config.NODE, "GRUE_REDUCE_TRACE": "0", "GRUE_RECORD": layout, "GRUE_SORT_OUT": str(root / "out")}
    grue = [sys.executable, "-m", "grue.cli"]
    procs, base = [], _ports()
    print(f"{gigabytes:g} GB of {rs}-byte records, key at {ko}, {kl} bytes; {NODES} nodes x {cpus} CPUs; files in {root}", flush=True)
    try:
        want = generate(str(root / "in"), FILES, per_file, rs, ko, kl, skew)

        def start(name, *args):
            with open(root / f"{name}.log", "wb") as log:
                procs.append(subprocess.Popen([*grue, *args], env=env, stdout=log, stderr=log, start_new_session=True))

        start("control", "control", "--listen", f"127.0.0.1:{base}")
        for k in range(1, NODES + 1):
            (work / f"n{k}").mkdir()
            start(f"node-{k}", "node", "--listen", f"127.0.0.1:{base + k}", "--control-addr", f"127.0.0.1:{base}",
                  "--node-id", f"node-{k}", "--cpus", str(cpus), "--memory-mb", str(cpus * task_mb),
                  "--max-objstore-mb", "512", "--work-dir", str(work / f"n{k}"), "--spill-dir", str(root / f"spill{k}"))
        _wait_for_nodes(f"127.0.0.1:{base + 1}", procs, root)
        driver = {**env, **config.DRIVER, "GRUE_RECORD": layout, "GRUE_MAP_FILES": "1", "GRUE_MANIFEST": str(root / "in/m.csv"),
                  "GRUE_MAP_MEM_MB": str(task_mb), "GRUE_RED_MEM_MB": str(task_mb), "NODES": str(NODES),
                  "GRUE_ATTACH": f"127.0.0.1:{base + 1},{work}/n1,node-1"}
        p = subprocess.run([sys.executable, "-u", str(SORT), "--reducers", str(REDUCERS), "--sample", str(config.SAMPLE),
                            "--trials", "0"], env=driver, stdout=subprocess.PIPE, text=True, timeout=1800)
        line = next((x for x in p.stdout.splitlines() if x.startswith("{")), None)
        if p.returncode or not line:
            raise SystemExit(f"the sort failed (exit {p.returncode}); logs are in {root}\n{p.stdout}")
        n, total, in_order = check(str(root / "out/t0"), rs, ko, kl)
        ok = (n, total) == want and in_order
        print(f"sorted in {json.loads(line)['s']} s | records {n} of {want[0]} | in order {in_order} | "
              f"checksum {'matches' if total == want[1] else 'DIFFERS'}")
        print("DEMO OK" if ok else "DEMO FAILED")
        if not ok:
            raise SystemExit(1)
    except BaseException:
        keep = True
        raise
    finally:
        for sig in (signal.SIGTERM, signal.SIGKILL):
            for p in reversed(procs):
                try:
                    os.killpg(p.pid, sig)
                except (ProcessLookupError, PermissionError):  # macOS: EPERM if it already exited
                    pass
            time.sleep(1)
        if work != root:
            shutil.rmtree(work, ignore_errors=True)
        if not keep:
            shutil.rmtree(root, ignore_errors=True)
