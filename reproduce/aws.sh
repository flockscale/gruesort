#!/usr/bin/env bash
# Rent or return the machines of the 2026 runs: 40 x m8gb.4xlarge workers and one m8g.2xlarge for control.
#   aws.sh up      COSTS ABOUT $60 AN HOUR from launch. Writes cluster/hosts. DRY_RUN=1 only checks permissions and parameters.
#   aws.sh down    terminate them (their volumes go with them; S3 is not touched)
# Needs the aws CLI and, in the environment:
#   KEY_NAME   an EC2 key pair; put its private key at cluster/key (mode 600)
#   SUBNET     a subnet with public addresses, in a zone that has m8gb.4xlarge
#   SG         a security group that allows SSH from you and all traffic between its members, nothing else. grue has no
#              authentication: anyone who can reach its ports can run code on these machines
#   PROFILE    an instance profile that can read and write the bucket
set -Eeuo pipefail
cd "$(dirname "$0")"; mkdir -p cluster
export AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION:-us-east-1} AWS_PAGER=""
TAG=${TAG:-gruesort} WORKERS=${WORKERS:-40} VOLUMES=24 HOURS=${HOURS:-12}
# cluster/instances holds one launch ID, written before anything is launched. Every machine carries it as a tag from birth,
# so `down` finds them all even if a launch call failed halfway or this script died.
STATE=cluster/instances
machines() {
  aws ec2 describe-instances --filters "Name=tag:gruesort-launch,Values=$1" \
    "Name=instance-state-name,Values=pending,running,stopping,stopped" --query 'Reservations[].Instances[].InstanceId' --output text
}
# Terminate everything with our launch ID. AWS can take a moment to list new machines, so only believe three empty
# answers in a row. The launch ID is kept unless that succeeds.
down() {
  local id ids empty=0 total=0
  id=$(cat "$STATE" 2>/dev/null) && [ -n "$id" ] || { echo "no launch recorded in $PWD/$STATE" >&2; return 1; }
  while [ $empty -lt 3 ]; do
    ids=$(machines "$id") && { [ -z "$ids" ] || {
      aws ec2 terminate-instances --instance-ids $ids --query 'TerminatingInstances[].CurrentState.Name' --output text >/dev/null &&
      aws ec2 wait instance-terminated --instance-ids $ids; }; } ||
      { echo "COULD NOT CONFIRM TERMINATION. Machines tagged gruesort-launch=$id may still cost money: run ./aws.sh down again" >&2; return 1; }
    if [ -z "$ids" ]; then empty=$((empty + 1)); [ $empty = 3 ] || sleep "${POLL_S:-5}"
    else empty=0 total=$((total + $(echo $ids | wc -w))); fi
  done
  mv "$STATE" "$STATE.terminated-$id" && echo "terminated $total machines; none are left with launch ID $id"
}
# user_data VOLUMES: RAID 0 over the data volumes, mounted at /mnt/ssd, and 40 GiB of /dev/shm for the object store. Any
# failure leaves /var/tmp/failed instead of /var/tmp/ready. The machine terminates itself after HOURS.
user_data() {
  cat <<U
#!/bin/bash
shutdown -h +$((HOURS * 60))
set -euo pipefail
trap 'touch /var/tmp/failed' ERR
export DEBIAN_FRONTEND=noninteractive
apt-get -o DPkg::Lock::Timeout=300 update -qq
apt-get -o DPkg::Lock::Timeout=300 install -y -qq mdadm build-essential zlib1g-dev python3-venv python3-dev
if [ $1 -gt 0 ]; then
  root=\$(lsblk -no PKNAME \$(findmnt -no SOURCE /))
  disks=\$(lsblk -dno NAME,MODEL | awk -v r="\$root" '/Elastic Block Store/ && \$1 != r {print "/dev/" \$1}')
  [ \$(echo \$disks | wc -w) = $1 ]
  mdadm --create /dev/md0 --run --level=0 --chunk=256 --raid-devices=$1 \$disks
  mkfs.ext4 -q -F -m 0 -T largefile4 -E lazy_itable_init=0,nodiscard /dev/md0
  mkdir -p /mnt/ssd; mount -o noatime /dev/md0 /mnt/ssd; mountpoint -q /mnt/ssd
  chmod 1777 /mnt/ssd
  mount -o remount,size=40G /dev/shm
fi
touch /var/tmp/ready
U
}
case "${1:-}" in
up)
  : "${KEY_NAME:?}" "${SUBNET:?}" "${SG:?}" "${PROFILE:?}"
  [ -n "${DRY_RUN:-}" ] || { [ -f cluster/key ] && chmod 600 cluster/key && ssh-keygen -y -P '' -f cluster/key >/dev/null; } ||
    { echo "put the private key of $KEY_NAME, without a passphrase, at $PWD/cluster/key" >&2; exit 1; }
  AMI=$(aws ssm get-parameter --name /aws/service/canonical/ubuntu/server/24.04/stable/current/arm64/hvm/ebs-gp3/ami-id --query Parameter.Value --output text)
  user_data $VOLUMES > cluster/user-data-worker.sh; user_data 0 > cluster/user-data-control.sh
  volume() { echo "{\"DeviceName\":\"$1\",\"Ebs\":{\"VolumeSize\":$2,\"VolumeType\":\"gp3\",\"DeleteOnTermination\":true}}"; }
  data=$(for x in b c d e f g h i j k l m n o p q r s t u v w x y; do printf ,; volume /dev/xvd$x 120; done)
  launch() {  # ROLE TYPE COUNT VOLUMES
    aws ec2 run-instances ${DRY_RUN:+--dry-run} --image-id "$AMI" --instance-type "$2" --count "$3" --block-device-mappings "$4" \
      --key-name "$KEY_NAME" --subnet-id "$SUBNET" --security-group-ids "$SG" --associate-public-ip-address \
      --iam-instance-profile "Name=$PROFILE" --instance-initiated-shutdown-behavior terminate \
      --user-data "file://cluster/user-data-$1.sh" \
      ${LAUNCH:+--client-token "$LAUNCH-$1"} \
      --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$TAG-$1},{Key=gruesort-launch,Value=${LAUNCH:-dry-run}}]" --query 'Instances[].InstanceId' --output text
  }
  workers() { launch worker m8gb.4xlarge "$WORKERS" "[$(volume /dev/sda1 20)$data]"; }
  control() { launch control m8g.2xlarge 1 "[$(volume /dev/sda1 40)]"; }
  if [ -n "${DRY_RUN:-}" ]; then
    for role in workers control; do
      out=$($role 2>&1) || true
      [[ $out == *DryRunOperation* ]] || { echo "$role: $out" >&2; exit 1; }
    done
    echo "AWS accepts both requests. It does not check quotas in a dry run."; exit
  fi
  LAUNCH=$(python3 -c 'import uuid; print(uuid.uuid4())')
  # Reserve the state file and record the ID in one step. noclobber lets only one of two concurrent calls through.
  (set -o noclobber; echo "$LAUNCH" > "$STATE") 2>/dev/null && [ "$(cat "$STATE")" = "$LAUNCH" ] ||
    { echo "cannot reserve $PWD/$STATE: another launch is recorded there (run ./aws.sh down first) or it is not writable" >&2; exit 1; }
  ids=$(workers) && ctl=$(control) || { echo "a launch call failed: terminating anything it started" >&2; down; exit 1; }
  trap 'echo "SETUP FAILED. The machines are still running at about \$60 an hour: run ./aws.sh down" >&2' ERR
  aws ec2 wait instance-running --instance-ids $ctl $ids
  addresses() { aws ec2 describe-instances --instance-ids "$@" --query 'Reservations[].Instances[].[PrivateIpAddress,PublicIpAddress]' --output text; }
  { addresses $ctl; addresses $ids | sort; } > cluster/hosts
  rm -f cluster/known_hosts; end=$((SECONDS + 900))
  while read -r _ addr; do
    until state=$(ssh -n -i cluster/key -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=cluster/known_hosts \
      -o ConnectTimeout=10 "ubuntu@$addr" 'ls /var/tmp/ready /var/tmp/failed 2>/dev/null; true' 2>cluster/ssh-error) && [ -n "$state" ]; do
      [ $SECONDS -lt $end ] || { echo "$addr not ready after 15 minutes: $(tail -1 cluster/ssh-error)" >&2; false; }
      sleep 5
    done
    [[ $state != *failed* ]] || { echo "setup failed on $addr: see /var/log/cloud-init-output.log there" >&2; false; }
  done < cluster/hosts
  echo "ready: $(wc -l < cluster/hosts) machines. They cost money until you run aws.sh down (automatic after $HOURS h)." ;;
down) down ;;
*) sed -n '2,11p' "$0"; exit 2 ;;
esac
