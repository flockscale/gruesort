# gruesort

[![demo](https://github.com/flockscale/gruesort/actions/workflows/demo.yml/badge.svg)](https://github.com/flockscale/gruesort/actions/workflows/demo.yml)

The program we ran for CloudSort 2026. It sorts 100 TB from S3 to S3 on 40 AWS machines in 3,903 seconds for $75.31,
the median of three runs.

## Built on Grue → [github.com/flockscale/grue](https://github.com/flockscale/grue)

Grue is our distributed runtime for Python, implemented in Rust. It runs the sort's tasks across the machines and moves
the data between them.

## Try it on your machine

```bash
git clone https://github.com/flockscale/gruesort
cd gruesort
./demo.sh
```

This sorts 1 GB with the same program and kernel as the 100 TB runs, then checks the order, record count and checksum.
It ends with `DEMO OK`. You need Linux or macOS, Python 3.11 or later, a C++ compiler and about 4 GB free in `/tmp`.
No AWS account is needed, and everything is installed inside the `gruesort` folder.

```bash
./demo.sh --gb 5 --skew           # more data, with 90% of keys sharing their first half
./demo.sh --record 37,30,5        # 37-byte records with a 5-byte key at byte 30
```

## What grue does here

`pip install grue` installs everything a cluster needs: the Python library that `sort.py` is written with, and the
compiled programs that run the cluster.

- The **control plane** (`grue control`) decides where each task runs. A cluster has one.
- A **node** (`grue node`) runs on every worker machine. It starts the Python workers that run the tasks, keeps their
  results in memory and sends them to other nodes.

`sort.py` connects to a node with `grue.init(...)` and submits its sampling, map and reduce tasks. grue spreads them over
the cluster and moves the sorted slices from the maps to the reducers.

## How the cluster is set up

`./demo.sh` starts a control plane and two nodes on your machine. For the 100 TB runs,
[`cluster.sh`](reproduce/cluster.sh) does the same over SSH on 41 machines:

```bash
# 1. On every machine: install this repository, which brings grue with it
pip install <path or URL of this repository>

# 2. On the control machine: start the control plane
grue control --listen <control-ip>:7000

# 3. On each of the 40 workers: start a node, which joins the cluster through the control plane
grue node --node-id node-<k> --listen <worker-ip>:7001 --control-addr <control-ip>:7000 --cpus 16 ...

# 4. On the first worker: run sort.py, connected to the node there
gruesort sort --manifest manifest.csv --output s3://<bucket>/<run> --reducers 50000 --nodes 40
```

The script starts step 3 through `gruesort node`, which runs `grue node` with the memory, storage and environment
settings of our runs. When the sort ends, it stops every node and the control plane. `./cluster.sh run` does steps 2 to 4
and the stop, and all of that is inside the measured time.

[`reproduce/REPRODUCE.md`](reproduce/REPRODUCE.md) is the complete recipe, including renting the machines, making the input
with gensort, validating with valsort, and the cost.

## What we measured

40 m8gb.4xlarge workers and one m8g.2xlarge control machine on AWS, 13–14 December 2026. External time runs from just
before the control plane starts until every grue process has stopped.

| Run | Input | External time (s) | Cost per 100 TB |
|---|---|---:|---:|
| Run 1 | uniform | 3,791.966 | $73.37 |
| Run 2 | uniform | 3,921.631 | $75.70 |
| **Run 3 (median)** | uniform | **3,902.931** | **$75.31** |
| Mean of the three | uniform | 3,872.176 | $74.79 |
| Skewed | skewed (`gensort -s`) | 5,494.491 | $103.93 |

All four outputs passed valsort, with the same record count and checksum as their input. These are our own
measurements; the Sort Benchmark committee has not yet judged them.

## What is in here

**To understand the sort, read two files:** [`sort.py`](src/gruesort/sort.py), the program, and
[`kernel.hpp`](src/gsortlib/kernel.hpp), the C++ that sorts and merges. Everything else runs or tests them.

| Path | What it is |
|---|---|
| `src/gruesort/sort.py` | The sort, byte for byte as submitted. In order: `gsample_any` samples keys, `gmap_any` sorts and cuts, `gred_any` fetches, merges and uploads |
| `src/gsortlib/` | The C++ kernel and its Python binding |
| `src/gruesort/demo.py` | The one-machine demo |
| `src/gruesort/cli.py` | The `gruesort` command |
| `src/gruesort/config.py` | The exact settings of the runs, and the price model behind the table above |
| `src/gruesort/gensort.py` | Input generation and validation with the official gensort and valsort |
| `reproduce/` | Scripts and instructions for the cluster runs |
| `tests/` | One file each for the program, the kernel and the script that rents machines |

gruesort is open source under Apache-2.0. grue is installed as a binary package and is free to run; we plan to
open-source it too. gensort and valsort are Chris Nyberg's GPL programs: gruesort downloads and compiles them when a
cluster run needs them.
