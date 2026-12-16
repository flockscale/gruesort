"""`gruesort demo` sorts on this machine. The other commands are the steps of a cluster run; reproduce/cluster.sh
runs them over SSH in order, with the CloudSort 2026 settings from config.py."""

import argparse
import csv
import os
import socket
import sys
from pathlib import Path

from gruesort import config


def _address() -> str:
    """This machine's address on the route out."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect(("10.255.255.255", 1))
        return s.getsockname()[0]


def _ram_mb() -> int:
    return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") >> 20


def node(a) -> None:
    config.refuse_old_outputs()
    ip = a.ip or _address()
    memory = a.memory_mb or _ram_mb() - a.object_store_mb - config.RESERVED_MB
    for d in (a.work_dir, a.spill_dir):
        os.makedirs(d, exist_ok=True)
    os.execve(sys.executable, [
        sys.executable, "-m", "grue.cli", "node", "--listen", f"{ip}:7001", "--control-addr", a.control,
        "--node-id", f"node-{a.index}", "--cpus", str(a.cpus or os.cpu_count()), "--memory-mb", str(memory),
        "--max-objstore-mb", str(a.object_store_mb), "--work-dir", a.work_dir, "--spill-dir", a.spill_dir,
    ], {**os.environ, **config.NODE, "GRUE_SORT_OUT": a.output})


def sort(a) -> None:
    env = {**os.environ, **config.DRIVER, "GRUE_SORT_OUT": a.output, "GRUE_MANIFEST": a.manifest, "NODES": str(a.nodes),
           "GRUE_ATTACH": f"{a.ip or _address()}:7001,{a.work_dir},node-0"}
    if a.map_mem_mb:
        env["GRUE_MAP_MEM_MB"] = str(a.map_mem_mb)
    if a.reduce_mem_mb:
        env["GRUE_RED_MEM_MB"] = str(a.reduce_mem_mb)
    os.execve(sys.executable, [sys.executable, "-u", str(Path(__file__).with_name("sort.py")), "--trials", "0",
                               "--reducers", str(a.reducers), "--sample", str(config.SAMPLE)], env)


def main() -> None:
    p = argparse.ArgumentParser(prog="gruesort", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("demo", help="sort generated data on this machine and check it")
    c.add_argument("--gb", type=float, default=1.0)
    c.add_argument("--record", default=config.RECORD, help="record bytes,key offset,key bytes (default %(default)s)")
    c.add_argument("--skew", action="store_true", help="90%% of keys share their first half")
    c.add_argument("--keep", action="store_true", help="keep the files and logs")

    c = sub.add_parser("node", help="start this machine's grue node with the sort's settings (runs in the foreground)")
    c.add_argument("--control", required=True, help="control plane, host:port")
    c.add_argument("--index", type=int, required=True)
    c.add_argument("--output", required=True, help="s3://bucket/prefix")
    c.add_argument("--cpus", type=int)
    c.add_argument("--memory-mb", type=int, help="for tasks (default: RAM minus the object store and 4 GiB)")
    c.add_argument("--object-store-mb", type=int, default=config.OBJECT_STORE_MB)
    c.add_argument("--spill-dir", default="/mnt/ssd/grue-spill")

    s = sub.add_parser("sort", help="run the sort through the grue node on this machine")
    s.add_argument("--manifest", required=True)
    s.add_argument("--output", required=True, help="s3://bucket/prefix; objects go under prefix/t0/")
    s.add_argument("--reducers", type=int, required=True)
    s.add_argument("--nodes", type=int, required=True, help="only recorded in the result line")
    s.add_argument("--map-mem-mb", type=int)
    s.add_argument("--reduce-mem-mb", type=int)
    for x in (c, s):
        x.add_argument("--ip", help="this machine's private address (default: found automatically)")
        x.add_argument("--work-dir", default="/dev/shm/grue")

    sub.add_parser("install-gensort", help="download, verify and compile gensort 1.5")

    e = sub.add_parser("require-empty", help="fail if an S3 prefix holds anything")
    e.add_argument("uri")

    g = sub.add_parser("generate", help="make this machine's share of the input with gensort and upload it")
    g.add_argument("--dest", required=True, help="s3://bucket/prefix")
    g.add_argument("--files", type=int, required=True)
    g.add_argument("--index", type=int, required=True)
    g.add_argument("--nodes", type=int, required=True)
    g.add_argument("--records", type=int, default=20_000_000, help="per file (default %(default)s: 2 GB)")
    g.add_argument("--skew", action="store_true", help="gensort -s")
    g.add_argument("--scratch", default="/mnt/ssd/gruesort-gen")
    g.add_argument("--manifest", required=True, help="write this share's manifest rows here")

    v = sub.add_parser("validate", help="run valsort over this machine's share of the output")
    v.add_argument("--index", type=int, required=True)
    v.add_argument("--nodes", type=int, required=True)
    k = sub.add_parser("check", help="combine all summaries and compare with the input")
    k.add_argument("--manifest", required=True)
    for x in (v, k):
        x.add_argument("--output", required=True, help="s3://bucket/prefix/t0")
        x.add_argument("--reducers", type=int, required=True)
        x.add_argument("--summaries", default="/mnt/ssd/gruesort-val")
    for x, jobs in ((g, 8), (v, 16)):
        x.add_argument("--jobs", type=int, default=jobs)

    q = sub.add_parser("cost", help="price a run")
    q.add_argument("--wall", type=float, required=True, help="external seconds")
    q.add_argument("--map", type=float, required=True, help="map_s from the result line")
    q.add_argument("--manifest", help="take the number and size of the input files from here (default: 50,000 of 2 GB)")
    q.add_argument("--reducers", type=int, default=50_000)
    q.add_argument("--workers", type=int, default=40)

    a = p.parse_args()
    if a.cmd == "demo":
        from gruesort import demo
        demo.run(a.gb, a.record, a.skew, a.keep)
    elif a.cmd == "node":
        node(a)
    elif a.cmd == "sort":
        sort(a)
    elif a.cmd == "cost":
        sizes = [2_000_000_000] * 50_000
        if a.manifest:
            with open(a.manifest) as f:
                sizes = [int(row[4]) for row in csv.reader(f)]
            if len(set(sizes)) != 1:
                raise SystemExit("the price model needs input files of one size")
        for name, dollars in config.cost(a.wall, a.map, len(sizes), a.reducers, a.workers, file_bytes=sizes[0]).items():
            print(f"{name:<11} ${dollars:,.2f}")
    else:
        from gruesort import gensort
        if a.cmd == "install-gensort":
            gensort.install()
        elif a.cmd == "require-empty":
            gensort.require_empty(a.uri)
        elif a.cmd == "generate":
            rows = gensort.make_input(a.dest, a.files, a.index, a.nodes, a.records, a.skew, a.scratch, a.jobs)
            with open(a.manifest, "w", newline="") as f:
                csv.writer(f, lineterminator="\n").writerows(rows)
        elif a.cmd == "validate":
            print("summarized", gensort.validate_share(a.output, a.reducers, a.index, a.nodes, a.summaries, a.jobs), "objects")
        elif a.cmd == "check":
            print(gensort.check_run(a.output, a.reducers, a.manifest, a.summaries))


if __name__ == "__main__":
    main()
