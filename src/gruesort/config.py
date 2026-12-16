"""The settings of the CloudSort 2026 runs, which `sort.py` reads from the environment, and what a run costs."""

import glob
import math

RECORD = "100,0,10"  # record bytes, key offset, key bytes
MAP_MEM_MB = 8192
REDUCE_MEM_MB = 4608
OBJECT_STORE_MB = 6000
RESERVED_MB = 4096  # left to the OS; the node gets the rest of RAM for tasks
SAMPLE = 1000  # keys sampled per input file

# Both the nodes (whose workers inherit it) and the driver.
COMMON = {
    "GRUE_RECORD": RECORD,
    "GRUE_SPLIT": "1",
    "GRUE_MAX_PIECE_BYTES": "102200",
    "GRUE_FETCH_ROTATE": "1",
    "GRUE_S3_PART_MB": "100",
    "GRUE_UP_INFLIGHT": "4",
    "AWS_METADATA_SERVICE_NUM_ATTEMPTS": "5",
    "AWS_METADATA_SERVICE_TIMEOUT": "5",
}
NODE = {
    **COMMON,
    "GRUE_BULK_CONNS": "16",  # shuffle connections per pair of nodes
    "GRUE_FETCH_THREADS": "16",
    "GRUE_SPILL_NEW": "0",
    "GRUE_REDUCE_TRACE": "1",  # per-reducer timings in /tmp/grue_reduce_trace.jsonl
    "RUST_LOG": "error",
}
DRIVER = {
    **COMMON,
    "GRUE_MAP_FILES": "2",
    "GRUE_MAP_BALANCE": "1",
    "GRUE_MAP_CPUS": "1",
    "GRUE_MAP_MEM_MB": str(MAP_MEM_MB),
    "GRUE_RED_MEM_MB": str(REDUCE_MEM_MB),
}


def cost(wall_s: float, map_s: float, files: int, reducers: int, workers: int, *, file_bytes: int = 2_000_000_000,
         volume_gib: int = 120, part_mib: int = 100, sample: int = 1000) -> dict[str, float]:
    """Dollars by item at the list prices we used (us-east-1, December 2026), for the machines that reproduce/aws.sh
    rents. Compute, volumes, addresses and input storage are charged for the whole external time."""
    hours, gb = wall_s / 3600, files * file_bytes / 1e9
    gb_hour = 0.023 / 720  # S3 Standard, first tier, 30-day month
    part = (max(5 << 20, part_mib << 20) + 99) // 100 * 100
    items = {
        "compute": (workers * 1.164 + 0.35904) * hours,  # m8gb.4xlarge workers, one m8g.2xlarge for control
        "ebs": (workers * (24 * volume_gib + 20) + 40) * 0.08 / 720 * hours,  # gp3 at baseline speed
        "s3_storage": gb * gb_hour * hours + gb * gb_hour * (wall_s - map_s) / 3600 / 2,  # output grows during reduce
        "s3_put": reducers * (math.ceil(files * file_bytes / reducers / part) + 2) * 0.005 / 1000,
        "s3_get": files * (math.ceil(file_bytes / (part_mib << 20)) + 1) * 0.0004 / 1000
        + files * (math.ceil(sample / 500) + 1) * 0.0004 / 1000,  # map reads, then sampling
        "ipv4": (workers + 1) * 0.005 * hours,
    }
    items["total"] = sum(items.values())
    items["per_100TB"] = items["total"] * 1e5 / gb
    return items


def refuse_old_outputs() -> None:
    """Before each sort, the driver deletes output-* under its default local output folder on every node, even when the
    output goes elsewhere. That was harmless on our benchmark machines. Here, never start if it would delete anything."""
    from gruesort.sort import OUT

    found = glob.glob(f"{OUT}/**/output-*", recursive=True)
    if found:
        raise SystemExit(f"{OUT} holds {len(found)} output files that the sort would delete: move them first")
