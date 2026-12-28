#!/bin/sh
# Read-only. Compare installed package files in both running containers to Git.
# Run from an office-asr checkout with access to the Docker engine.
set -eu
[ "$#" = 3 ] || {
    echo "usage: $0 BASELINE|candidate-commit server-container capture-container" >&2
    exit 2
}
cd "$(dirname "$0")/.."
python3 - "$@" <<'PY'
import hashlib
import json
import subprocess
import sys


def run(*args):
    return subprocess.check_output(args).decode().strip()


def source(ref):
    rev = run("git", "rev-parse", "--verify", "--end-of-options", ref + "^{commit}")
    files = run("git", "ls-tree", "--name-only", rev, "office_asr/").splitlines()
    expected = {}
    for path in files:
        if path.endswith(".py"):
            contents = subprocess.check_output(["git", "show", rev + ":" + path])
            expected[path.split("/")[-1]] = hashlib.sha256(contents).hexdigest()
    if not expected:
        raise SystemExit("no Python sources in reference")
    return rev, expected


probe = """
import hashlib, importlib.util, json, pathlib
path = pathlib.Path(importlib.util.find_spec("office_asr").origin).parent
print(json.dumps({p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in path.glob("*.py")}))
"""
target, server, capture = sys.argv[1:]
baseline = target == "BASELINE"
refs = ("49d63ce", "8028a58") if baseline else (target, target)
images = set()
mounts = set()
uids = set()
for role, container, ref in zip(("server", "capture"), (server, capture), refs):
    rev, expected = source(ref)
    def inspect(template):
        return run("docker", "inspect", "--type", "container", "--format", template, container)
    image = inspect("{{.Image}}")
    images.add(image)
    shared = []
    for dest in ("/data", "/cache"):
        mount = inspect('{{range .Mounts}}{{if eq .Destination "' + dest + '"}}{{.Source}}{{end}}{{end}}')
        if not mount:
            raise SystemExit(role + " missing " + dest)
        shared.append(mount)
    mounts.add(tuple(shared))
    observed = json.loads(run("docker", "exec", container, "python", "-B", "-c", probe))
    if observed != expected:
        raise SystemExit(role + " package differs from " + rev)
    if not baseline:
        uid = run("docker", "exec", container, "python", "-B", "-c", "import os; print(os.geteuid())")
        if not uid.isdecimal():
            raise SystemExit(role + " runtime UID unavailable")
        uids.add(uid)
        if inspect('{{index .Config.Labels "org.opencontainers.image.revision"}}') != rev:
            raise SystemExit(role + " missing or incorrect revision label")
        if inspect("{{.HostConfig.NetworkMode}}") == "host" or json.loads(
            inspect("{{json .HostConfig.PortBindings}}")
        ):
            raise SystemExit(role + " must not use host networking or publish ports")
    print(role, rev, image)
if len(mounts) != 1 or (not baseline and len(images) != 1):
    raise SystemExit("check shared volume and image identity")
if not baseline and len(uids) != 1:
    raise SystemExit("feedback is mode 0600 and requires the same numeric UID")
PY
