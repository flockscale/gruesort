"""reproduce/aws.sh against a fake AWS: whatever fails, no machine may be left running without a record of it."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

AWS = '''#!%s
import json, os, sys, time
d, a = os.environ["FAKE"], sys.argv[1:]
arg = lambda k: a[a.index(k) + 1]
def load(): return [json.load(open(f"{d}/{f}")) | {"id": f} for f in sorted(os.listdir(d)) if f.startswith("i-")]
def lag(n):  # AWS lists new machines late
    with open(f"{d}/describes", "a") as f: f.write("x")
    return os.path.getsize(f"{d}/describes") <= n
if a[0] == "ssm": print("ami-1")
elif a[1] == "run-instances":
    role = "worker" if "m8gb.4xlarge" in a else "control"
    fail = os.environ.get("FAIL", "")
    if fail == role + "-refused": sys.exit("InsufficientInstanceCapacity")
    tag = arg("--tag-specifications").split("gruesort-launch,Value=")[1].split("}")[0]
    assert arg("--client-token") == f"{tag}-{role}"
    time.sleep(0.2)
    ids = [f"i-{tag[:8]}-{role}-{k}" for k in range(int(arg("--count")))]
    for i in ids: json.dump({"tag": tag, "state": "running"}, open(f"{d}/{i}", "w"))
    if fail == role + "-dropped": sys.exit("Connection reset")  # launched, but the caller never learns
    print(*ids, sep="\\t")
elif a[1] == "describe-instances" and "--filters" in a:
    if os.environ.get("FAIL") == "describe": sys.exit("ExpiredToken")
    tag = a[a.index("--filters") + 1].split("Values=")[1]
    if not lag(int(os.environ.get("LAG", 0))): print(*[m["id"] for m in load() if m["tag"] == tag and m["state"] == "running"], sep="\\t")
elif a[1] == "describe-instances":
    for i in a[a.index("--instance-ids") + 1:a.index("--query")]: print("10.0.0.1", "host-" + i, sep="\\t")
elif a[1] == "terminate-instances":
    for i in a[a.index("--instance-ids") + 1:a.index("--query")]:
        m = json.load(open(f"{d}/{i}")); m["state"] = "terminated"; json.dump(m, open(f"{d}/{i}", "w"))
'''


@pytest.fixture
def rig(tmp_path):
    shutil.copy(Path(__file__).parents[1] / "reproduce/aws.sh", tmp_path)
    for d in ("bin", "fake", "cluster"):
        (tmp_path / d).mkdir()
    for name, text in (("aws", AWS % sys.executable), ("ssh", "#!/bin/sh\necho /var/tmp/ready\n")):
        (tmp_path / "bin" / name).write_text(text)
        (tmp_path / "bin" / name).chmod(0o755)
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", tmp_path / "cluster/key"], check=True)
    env = {**os.environ, "PATH": f"{tmp_path}/bin:{os.environ['PATH']}", "FAKE": str(tmp_path / "fake"), "KEY_NAME": "k",
           "SUBNET": "s", "SG": "g", "PROFILE": "p", "POLL_S": "0", "WORKERS": "3"}

    def start(step, **extra):
        return subprocess.Popen(["bash", tmp_path / "aws.sh", step], env={**env, **extra}, text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)

    def running():
        return [f.name for f in (tmp_path / "fake").glob("i-*") if json.loads(f.read_text())["state"] == "running"]

    return tmp_path, start, running


def finish(p):
    out = p.communicate(timeout=60)[0]
    return p.returncode, out


def test_up_and_down(rig):
    root, start, running = rig
    assert finish(start("up"))[0] == 0 and len(running()) == 4
    assert len((root / "cluster/hosts").read_text().split("\n")) == 5
    assert finish(start("up"))[0] == 1 and len(running()) == 4  # refuses, and leaves the first launch alone
    assert finish(start("down", LAG="2"))[0] == 0 and not running()
    assert not (root / "cluster/instances").exists()


@pytest.mark.parametrize("fail", ["worker-refused", "control-refused", "worker-dropped", "control-dropped"])
def test_failed_launch_leaves_nothing_running(rig, fail):
    root, start, running = rig
    code, out = finish(start("up", FAIL=fail, LAG="2"))
    assert code == 1 and not running(), out
    assert not (root / "cluster/instances").exists()


def test_unconfirmed_termination_keeps_the_record(rig):
    root, start, running = rig
    finish(start("up"))
    code, out = finish(start("down", FAIL="describe"))
    assert code == 1 and "may still cost money" in out and (root / "cluster/instances").exists()
    assert finish(start("down"))[0] == 0 and not running()


def test_unwritable_record_launches_nothing(rig):
    root, start, running = rig
    (root / "cluster").chmod(0o555)
    try:
        assert finish(start("up"))[0] == 1
    finally:
        (root / "cluster").chmod(0o755)
    assert not list((root / "fake").glob("i-*"))


def test_concurrent_launches(rig):
    root, start, running = rig
    for _ in range(5):
        results = [finish(p) for p in [start("up", FAIL=f) for f in ("", "worker-refused", "")]]
        assert sum(code == 0 for code, _ in results) <= 1
        if (root / "cluster/instances").exists():
            assert len(running()) == 4
            assert finish(start("down"))[0] == 0
        assert not running()
