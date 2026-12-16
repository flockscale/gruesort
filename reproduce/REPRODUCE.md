# Reproducing the 100 TB runs

Start with `./demo.sh` (see the README): it checks the same program on one machine, for free. This page is the
full-size recipe.

> **This costs real money.** The machines cost about $60 an hour from launch to termination, so also while they set up,
> generate input and validate. One timed uniform run is about $75 of that kind of cost. 100 TB in S3 costs about $3.20 an
> hour for the input, and the same again for each output you keep.

## What you need

- An AWS account, the `aws` CLI, and an S3 bucket in `us-east-1`.
- Quotas in `us-east-1` for at least 648 vCPUs of standard on-demand instances and 114 TiB of gp3 storage. The default for
  gp3 is 50 TiB, and the dry run does not check quotas.
- An EC2 key pair, a subnet, a security group and an instance profile, as described at the top of `aws.sh`. Put the private key at `reproduce/cluster/key`.
- This repository on your own machine (macOS or Linux), and a connection that stays up. The scripts drive the cluster over SSH.

**Keep the security group closed.** grue has no authentication: anyone who can reach a node's ports can run code on it.

## Steps

```bash
cd reproduce
mkdir -p cluster && cp <your private key> cluster/key
export KEY_NAME=... SUBNET=subnet-... SG=sg-... PROFILE=... BUCKET=...
export PACKAGE=https://github.com/flockscale/gruesort/archive/refs/tags/v0.1.0.tar.gz
export PIP_ARGS="--find-links https://github.com/flockscale/gruesort/releases/expanded_assets/v0.1.0"

DRY_RUN=1 ./aws.sh up                     # free: AWS checks the request and launches nothing
./aws.sh up                               # 40 workers and a control machine; charges start here
./cluster.sh install                      # gruesort, grue and gensort on every machine

./cluster.sh generate input-uniform       # 50,000 files of 2 GB from gensort
./cluster.sh generate input-skew --skew   # gensort -s

for r in d1 d2 d3; do ./cluster.sh run input-uniform $r; done     # three consecutive timed runs
./cluster.sh run input-skew dskew                                 # Daytona skew test: at most twice the uniform time
for r in d1 d2 d3 dskew; do ./cluster.sh validate $r; done

./aws.sh down
```

The scripts refuse an S3 prefix that already holds objects, and never delete anything from S3. When you are done, delete the inputs and outputs yourself, or they keep costing money.

## What to expect

- `generate` prints the checksum of the whole input. It must be `746a51007040ea07ed` for the uniform input and
  `746a50ec9293190d87` for the skewed one: gensort always makes the same records.
- `run` writes `runs/<name>/result.txt`: the external time, the sort's own result line and the cost at our list prices.
  `sort.log` and one `trace-*.jsonl` per worker have the details.
- `validate` prints `VALID` only if every output object was checked, order holds within and across all of them, and the
  record count, size and checksum equal the input's. The report includes the number of duplicate keys.

| | Uniform (mean of 3) | Skewed |
|---|---:|---:|
| External time | 3,872 s | 5,494 s |
| Cost per 100 TB | $74.79 | $103.93 |

## How this differs from our runs

- **The program and settings are the same:** `sort.py` and the kernel are unchanged, and `config.py` holds the values we used.
- **The grue binaries are built from the same source but are not the same files.** We compiled ours on the cluster; the
  package is cross-compiled for glibc 2.17. Ours also had an optional metrics endpoint switched on.
- **The clock is different.** We timed our runs from the machine that drove the cluster; `cluster.sh` reads the control
  machine's clock at the same two points.
- **These scripts are a cleaned-up version of ours.** We tested them end to end on a four-machine container cluster with
  600 MB of gensort data and a local S3 server. We have not repeated a 100 TB run with them, and `aws.sh` has only
  been checked with `DRY_RUN=1`.

## Trying the scripts on a small cluster

Any machines you can reach over SSH will do, as long as nobody else can reach their other ports: grue has no
authentication. Put them in `cluster/hosts`, one per line as `<private address> <SSH
address>`, with the control machine first. Then shrink the job:

```bash
export FILES=12 RECORDS=500000 NODE_ARGS="--cpus 4 --memory-mb 2048 --object-store-mb 200" \
       SORT_ARGS="--map-mem-mb 512 --reduce-mem-mb 512"
```

Each machine needs Ubuntu 24.04 with `build-essential zlib1g-dev python3-venv python3-dev`, and a writable `/mnt/ssd`
(or set `DISK`). `FILES` must be even, because each map reads two. The worker's S3 credentials come from the usual AWS places; add variables with
`REMOTE_ENV="NAME=value ..."`.
