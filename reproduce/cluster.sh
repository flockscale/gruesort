#!/usr/bin/env bash
# Run the CloudSort recipe on a cluster over SSH. Steps, in order (see REPRODUCE.md):
#   cluster.sh install                      gruesort, grue and gensort on every machine
#   cluster.sh generate INPUT [--skew]      make the input at s3://$BUCKET/INPUT, manifest in cluster/INPUT.csv
#   cluster.sh run INPUT RUN                one timed sort to s3://$BUCKET/RUN, results in runs/RUN/
#   cluster.sh validate RUN                 valsort every output object, compare with the input
#   cluster.sh stop                         stop grue everywhere
# cluster/hosts holds one machine per line, "<private address> <SSH address>": the control machine first, then the workers.
# This script never deletes anything from S3.
set -euo pipefail
cd "$(dirname "$0")"
: "${BUCKET:?set BUCKET to an S3 bucket the workers can read and write}"
FILES=${FILES:-50000} RECORDS=${RECORDS:-20000000} REDUCERS=${REDUCERS:-$FILES}     # 100 TB in, 50,000 partitions out
SSH_USER=${SSH_USER:-ubuntu} SSH_KEY=${SSH_KEY:-cluster/key} DISK=${DISK:-/mnt/ssd}
PACKAGE=${PACKAGE:-gruesort==0.1.0} PIP_ARGS=${PIP_ARGS:-}                          # e.g. --find-links for local wheels
NODE_ARGS=${NODE_ARGS:-} SORT_ARGS=${SORT_ARGS:-} JOBS=${JOBS:-}                    # overrides for small test clusters
RUN_LIMIT_S=${RUN_LIMIT_S:-14400}                                                 # give up on a sort after 4 hours
# These go into remote commands, some of them into rm -rf.
for v in "$BUCKET" "${2:-x}" "${3:-x}"; do
  [[ $v =~ ^(--skew|[A-Za-z0-9][A-Za-z0-9._-]*)$ ]] || { echo "use only letters, digits, '.', '_' and '-' in '$v'" >&2; exit 1; }
done
[[ $DISK =~ ^/[A-Za-z0-9/._-]+$ && $DISK != *..* ]] || { echo "DISK must be a plain absolute path" >&2; exit 1; }
REMOTE_ENV="AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION:-us-east-1} ${REMOTE_ENV:-}"
SSH=(ssh -n -i "$SSH_KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=cluster/known_hosts
     -o ConnectTimeout=10 -o ServerAliveInterval=20 -o ServerAliveCountMax=6)
G='~/gruesort-venv/bin/gruesort'

IPS=() ADDRS=()
while read -r ip addr _; do [ -n "${addr:-}" ] && IPS+=("$ip") && ADDRS+=("$addr"); done < cluster/hosts
[ ${#ADDRS[@]} -ge 3 ] || { echo "cluster/hosts needs a control machine and at least two workers" >&2; exit 1; }
CTL=${ADDRS[0]} CTL_IP=${IPS[0]} W=("${ADDRS[@]:1}") N=$((${#ADDRS[@]} - 1))
on() { local h=$1; shift; "${SSH[@]}" "$SSH_USER@$h" "$@"; }
# retry COMMAND...: for short, repeatable remote reads. Its output appears only once it succeeds.
retry() {
  local out i
  for i in 1 2 3 4 5 6 7 8 9 10; do out=$("$@") && { printf '%s\n' "$out"; return 0; }; sleep 5; done; return 1
}
die() { echo "FAILED: $*" >&2; exit 1; }
# each FUNCTION HOST...: call FUNCTION <index> <host> for all hosts at once; fail if any call fails.
each() {
  local f=$1 k=0 bad=0 p pids=(); shift
  for h in "$@"; do "$f" $k "$h" & pids+=($!); k=$((k + 1)); done
  for p in "${pids[@]}"; do wait "$p" || bad=$((bad + 1)); done
  [ $bad = 0 ] || { echo "$f failed on $bad of $k machines" >&2; return 1; }
}
# The benchmark clock is the control machine's uptime: this machine may sleep, and the two readings must share an origin.
clock() { retry on "$CTL" "cut -d' ' -f1 /proc/uptime"; }
warn_running() { echo "The machines may still be running and costing money. When you are done: ./aws.sh down" >&2; }
# Long remote steps survive a dropped connection. Each has a NAME, such as generate-input-uniform, and every attempt has its
# own log, exit code and manifest in ~/gruesort-jobs/NAME/. Starting a NAME again first stops its previous attempt and
# nothing else: the process must carry that attempt's ID in its environment, so a reused PID is never killed.
ATTEMPT=$(date +%s)-$$
ALIVE='alive() { [ -n "${1:-}" ] && tr "\0" "\n" < /proc/$1/environ 2>/dev/null | grep -qxF "GRUESORT_JOB=$2"; }'
start_detached() {  # HOST NAME COMMAND
  on "$1" "$ALIVE; d=~/gruesort-jobs/$2; mkdir -p \$d; [ ! -f \$d/current ] || read -r pid old < \$d/current
    if alive \"\$pid\" \"\$old\"; then kill -- -\$pid; for i in \$(seq 30); do alive \$pid \$old || break; sleep 1; done; alive \$pid \$old && exit 1; fi
    GRUESORT_JOB=$2/$ATTEMPT setsid nohup bash -c 'echo \$\$ $2/$ATTEMPT > ~/gruesort-jobs/$2/current
      $3; echo \$? > ~/gruesort-jobs/$2/$ATTEMPT.tmp; mv ~/gruesort-jobs/$2/$ATTEMPT.tmp ~/gruesort-jobs/$2/$ATTEMPT.rc' > \$d/$ATTEMPT.log 2>&1 < /dev/null &
    for i in \$(seq 100); do grep -qsF $2/$ATTEMPT \$d/current && exit 0; sleep 0.1; done; exit 1"
}
# HOST NAME SECONDS; prints nothing. Returns the command's exit code, 124 after SECONDS, or 125 if it died without one.
wait_detached() {
  local rc end=$((SECONDS + $3))
  while [ $SECONDS -lt $end ]; do
    rc=$(on "$1" "$ALIVE; d=~/gruesort-jobs/$2; read -r pid id < \$d/current; r=\$d/$ATTEMPT.rc
      if [ \"\$id\" = $2/$ATTEMPT ] && alive \$pid \$id; then cat \$r 2>/dev/null; else cat \$r 2>/dev/null || echo 125; fi; true" 2>/dev/null) &&
      [ -n "$rc" ] && return "$rc"
    sleep 1
  done
  return 124
}
job_file() { echo "~/gruesort-jobs/$1/$ATTEMPT.$2"; }  # NAME EXTENSION

install_one() {
  on "$2" "python3 -m venv ~/gruesort-venv && ~/gruesort-venv/bin/pip install -q $PIP_ARGS $PACKAGE && $G install-gensort" \
    > "cluster/install-$1.log" 2>&1 || { tail -3 "cluster/install-$1.log" >&2; return 1; }
}
generate_one() {
  local job=generate-$INPUT
  start_detached "$2" "$job" "$REMOTE_ENV $G generate --dest s3://$BUCKET/$INPUT --files $FILES --records $RECORDS --index $1 --nodes $N $SKEW \
    ${JOBS:+--jobs $JOBS} --scratch $DISK/gruesort-gen/$INPUT-$ATTEMPT --manifest $(job_file "$job" csv)" &&
  wait_detached "$2" "$job" 43200 || { on "$2" "tail -3 $(job_file "$job" log)" >&2; return 1; }
  retry on "$2" "cat $(job_file "$job" csv)" > "cluster/$INPUT.part$1"
}
# The bracketed patterns keep pkill from matching its own command line.
STOP='pkill -x "grue-control-os|grue-node-oss|grue-shim"; pkill -f "[g]rue[.]worker|[g]ruesort/sort[.]py"
  for i in $(seq 90); do pgrep -x "grue-control-os|grue-node-oss|grue-shim" >/dev/null || pgrep -f "[g]rue[.]worker" >/dev/null || exit 0; sleep 1; done; exit 1'
stop_one() { on "$2" "$STOP"; }
clean_one() { on "$2" "rm -rf /dev/shm/grue $DISK/grue-spill /tmp/grue_reduce_trace.jsonl"; }
node_one() {
  on "$2" "$REMOTE_ENV setsid nohup $G node --control $CTL_IP:7000 --index $(($1 + 1)) --ip ${IPS[$(($1 + 1))]} \
    --output s3://$BUCKET/$RUN --spill-dir $DISK/grue-spill $NODE_ARGS > ~/grue-node.log 2>&1 < /dev/null &
    for i in \$(seq 30); do [ -S /dev/shm/grue/node.sock ] && exit 0; sleep 0.5; done; tail -5 ~/grue-node.log >&2; exit 1"
}
validate_one() {
  local job=validate-$RUN dir=$DISK/gruesort-val/$RUN-$ATTEMPT
  start_detached "$2" "$job" "$REMOTE_ENV $G validate --output s3://$BUCKET/$RUN/t0 --reducers $REDUCERS --index $1 --nodes $N \
    ${JOBS:+--jobs $JOBS} --summaries $dir" &&
  wait_detached "$2" "$job" 43200 || { on "$2" "tail -3 $(job_file "$job" log)" >&2; return 1; }
  on "$2" "tar -C $dir -cf - . && rm -rf $dir" > "runs/$RUN/summaries-$1.tar"
}
trace_one() { on "$2" "cat /tmp/grue_reduce_trace.jsonl 2>/dev/null || true" > "runs/$RUN/trace-$1.jsonl"; }

# One step at a time: steps share the machines, and files on them.
mkdir cluster/lock 2>/dev/null || { echo "another step is running (if not, remove $PWD/cluster/lock)" >&2; exit 1; }
trap 'rmdir cluster/lock' EXIT

case "${1:-}" in
  install)
    each install_one "${ADDRS[@]}"; echo "installed on ${#ADDRS[@]} machines" ;;
  generate)
    INPUT=${2:?input prefix} SKEW=${3:-}; [ -z "$SKEW" ] || [ "$SKEW" = --skew ] || die "unknown option $SKEW"
    rm -f "cluster/$INPUT".part*
    on "${W[0]}" "$REMOTE_ENV $G require-empty s3://$BUCKET/$INPUT" || die "input not generated"
    each generate_one "${W[@]}"
    cat "cluster/$INPUT".part* | sort > "cluster/$INPUT.csv"; rm -f "cluster/$INPUT".part*
    [ "$(wc -l < "cluster/$INPUT.csv")" -eq "$FILES" ] || die "manifest has the wrong number of rows"
    python3 - "cluster/$INPUT.csv" <<'P'
import csv, sys
rows = list(csv.reader(open(sys.argv[1])))
print(f"{len(rows)} files, {sum(int(r[4]) for r in rows)} bytes, checksum {sum(int(r[5], 16) for r in rows):x}")
P
    ;;
  run)
    INPUT=${2:?input prefix} RUN=${3:?run name} D=runs/${3}
    [ -f "cluster/$INPUT.csv" ] || die "no manifest cluster/$INPUT.csv"
    mkdir -p runs && mkdir "$D" || die "$D exists: use a new run name"
    cp "cluster/$INPUT.csv" "$D/manifest.csv"
    on "${W[0]}" "$REMOTE_ENV $G require-empty s3://$BUCKET/$RUN" || die "use a new run name"
    each stop_one "${ADDRS[@]}"; each clean_one "${W[@]}"
    "${SSH[@]/#-n/-T}" "$SSH_USER@${W[0]}" 'cat > ~/manifest.csv' < "$D/manifest.csv"

    t0=$(clock)  # the benchmark clock: from before the control plane starts until everything has exited
    on "$CTL" "setsid nohup ~/gruesort-venv/bin/python -m grue.cli control --listen $CTL_IP:7000 > ~/grue-control.log 2>&1 < /dev/null &
      for i in \$(seq 30); do ss -ltn | grep -q :7000 && exit 0; sleep 0.2; done; exit 1" || die "control plane did not start"
    each node_one "${W[@]}" || die "nodes did not start"
    start_detached "${W[0]}" "sort-$RUN" "$REMOTE_ENV timeout $RUN_LIMIT_S $G sort --manifest ~/manifest.csv --output s3://$BUCKET/$RUN --reducers $REDUCERS \
      --nodes $N --ip ${IPS[1]} $SORT_ARGS"
    rc=0; wait_detached "${W[0]}" "sort-$RUN" $((RUN_LIMIT_S + 600)) || rc=$?
    each stop_one "${ADDRS[@]}" || { warn_running; die "grue did not stop"; }
    t1=$(clock) || { warn_running; die "the sort ended with $rc, but the control machine's clock could not be read"; }

    on "${W[0]}" "cat $(job_file "sort-$RUN" log)" > "$D/sort.log"; each trace_one "${W[@]}"
    [ "$rc" = 0 ] || { tail -20 "$D/sort.log" >&2; warn_running; die "the sort exited with $rc (124: it ran out of time, 125: it was killed)"; }
    wall=$(python3 -c "print(f'{$t1 - $t0:.3f}')")
    read -r map sort_s < <(grep '^{' "$D/sort.log" | python3 -c 'import json,sys; r = json.loads(sys.stdin.read()); print(r["map_s"], r["s"])')
    python3 -c "import sys; sys.exit(not $wall > $sort_s)" || die "external time $wall s is shorter than the sort's own $sort_s s"
    { echo "external_s $wall"; grep '^{' "$D/sort.log"
      on "${W[0]}" "$G cost --wall $wall --map $map --manifest ~/manifest.csv --reducers $REDUCERS --workers $N"; } | tee "$D/result.txt" ;;
  validate)
    RUN=${2:?run name} D=runs/${2}; [ -f "$D/result.txt" ] || die "no finished run in $D"
    each validate_one "${W[@]}"
    rm -rf "$D/summaries"; mkdir "$D/summaries"
    for k in $(seq 0 $((N - 1))); do tar -C "$D/summaries" -xf "$D/summaries-$k.tar"; done
    tar -C "$D" -cf - summaries manifest.csv | "${SSH[@]/#-n/-T}" "$SSH_USER@${W[0]}" \
      "d=\$(mktemp -d) && tar -C \$d -xf - && $REMOTE_ENV $G check --output s3://$BUCKET/$RUN/t0 --reducers $REDUCERS \
       --manifest \$d/manifest.csv --summaries \$d/summaries && rm -r \$d" | tee "$D/valid.txt"
    rm -rf "$D/summaries" ;;
  stop)
    each stop_one "${ADDRS[@]}"; echo stopped ;;
  *) sed -n '2,10p' "$0"; exit 2 ;;
esac
