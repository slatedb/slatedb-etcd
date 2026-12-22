#!/usr/bin/env python3
"""Run the Kubernetes conformance tests on a two-node k3s cluster that stores in slatedb-etcd.

`up` starts the cluster, `run` runs the tests, and `down` removes the cluster and its data.
`run` has two parts. The specs without `[Serial]` run in `--procs` Ginkgo processes, and then
the `[Serial]` specs run one at a time. It compares both parts with a dry run of the full
`[Conformance]` set, and it fails if a spec is missing, runs twice, or does not pass.
It needs Docker, and kubectl and Sonobuoy in PATH.
"""

import argparse
import collections
import json
import os
import pathlib
import subprocess
import sys
import tarfile
import time
import xml.etree.ElementTree as ET

ROOT = pathlib.Path(__file__).resolve().parent.parent
CONFORMANCE = r"\[Conformance\]"
SERIAL = r"\[Serial\]"
# Ginkgo matches the focus against the full spec name, and either label can come first.
SERIAL_CONFORMANCE = rf"{SERIAL}.*{CONFORMANCE}|{CONFORMANCE}.*{SERIAL}"


def compose(args, *command, **options):
    return subprocess.run(
        ["docker", "compose", "-p", args.project, "-f", "compose.yaml",
         "-f", "deploy/k3s-two-node.yaml", "--profile", "kubernetes", *command],
        cwd=ROOT, check=True, env={**os.environ, "K3S_API_PORT": str(args.port)}, **options,
    )


def kubectl(args, *command):
    return subprocess.run(
        ["kubectl", "--kubeconfig", str(args.output / "kubeconfig"), *command],
        check=True, capture_output=True, text=True,
    ).stdout


def up(args):
    compose(args, "up", "-d", "--no-build")
    deadline = time.monotonic() + 300
    while True:
        try:
            config = compose(args, "exec", "-T", "k3s", "cat", "/etc/rancher/k3s/k3s.yaml",
                             capture_output=True, text=True).stdout
            kubeconfig = args.output / "kubeconfig"
            kubeconfig.touch(mode=0o600)
            kubeconfig.write_text(config.replace(":6443", f":{args.port}"))
            nodes = json.loads(kubectl(args, "get", "nodes", "-o", "json"))["items"]
            ready = [node["metadata"]["name"] for node in nodes
                     if not node["spec"].get("taints") and not node["spec"].get("unschedulable")
                     and any(c["type"] == "Ready" and c["status"] == "True"
                             for c in node["status"]["conditions"])]
            if len(ready) == 2:
                break
        except subprocess.CalledProcessError:
            pass
        if time.monotonic() > deadline:
            sys.exit("two Ready nodes without taints did not appear in 300 s")
        time.sleep(3)
    for name in ("coredns", "local-path-provisioner", "metrics-server"):
        kubectl(args, "-n", "kube-system", "rollout", "status", f"deployment/{name}",
                "--timeout=180s")
    print(kubectl(args, "get", "nodes", "-o", "wide"))


def sonobuoy(args, name, focus, skip, procs=1, dry_run=False):
    """Run one Sonobuoy pass and return {spec: [(status, seconds)]} and the wall time."""
    base = ["sonobuoy", "--kubeconfig", str(args.output / "kubeconfig")]
    command = [*base, "run", "--plugin=e2e", "--wait",
               f"--e2e-focus={focus}", f"--e2e-skip={skip}"]
    if procs > 1:
        command.append(f"--plugin-env=e2e.E2E_EXTRA_GINKGO_ARGS=--procs={procs}")
    if dry_run:
        command.append("--plugin-env=e2e.E2E_DRYRUN=true")
    target = args.output / name
    target.mkdir()
    start = time.monotonic()
    with (target / "sonobuoy.log").open("w") as log:
        subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT)
    seconds = time.monotonic() - start
    subprocess.run([*base, "retrieve", str(target), "--filename=sonobuoy.tar.gz"], check=True)
    with tarfile.open(target / "sonobuoy.tar.gz") as archive:
        for wanted in ("junit_01.xml", "e2e.log"):
            member = archive.extractfile(f"plugins/e2e/results/global/{wanted}")
            (target / wanted).write_bytes(member.read())
    subprocess.run([*base, "delete", "--wait"], check=True, stdout=subprocess.DEVNULL)
    specs = collections.defaultdict(list)
    for case in ET.parse(target / "junit_01.xml").iter("testcase"):
        # The report also has setup nodes, such as [SynchronizedBeforeSuite].
        if case.get("status") != "skipped" and case.get("name").startswith("[It] "):
            specs[case.get("name")[5:]].append((case.get("status"), float(case.get("time"))))
    return specs, seconds


def run(args):
    if args.focus:
        specs, seconds = sonobuoy(args, "focus", args.focus, "")
        for name, results in sorted(specs.items()):
            print(results, name)
        print(f"{len(specs)} specs in {seconds:.0f} s")
        return bool(specs) and all(r[0] == "passed" for rs in specs.values() for r in rs)

    expected, _ = sonobuoy(args, "list", CONFORMANCE, "", dry_run=True)
    parts = {
        "parallel": sonobuoy(args, "parallel", CONFORMANCE, SERIAL, procs=args.procs),
        "serial": sonobuoy(args, "serial", SERIAL_CONFORMANCE, ""),
    }
    ran = collections.defaultdict(list)
    for specs, _ in parts.values():
        for name, results in specs.items():
            ran[name] += results
    summary = {
        "procs": args.procs,
        "expected": len(expected),
        "ran": len(ran),
        "missing": sorted(expected.keys() - ran.keys()),
        "unexpected": sorted(ran.keys() - expected.keys()),
        "repeated": sorted(name for name, results in ran.items() if len(results) > 1),
        "not_passed": {name: results for name, results in sorted(ran.items())
                       if any(status != "passed" for status, _ in results)},
        "parts": {name: {
            "seconds": round(seconds),
            "status": collections.Counter(r[0] for rs in specs.values() for r in rs),
        } for name, (specs, seconds) in parts.items()},
        "slowest": sorted(((seconds, name) for name, results in ran.items()
                           for _, seconds in results), reverse=True)[:20],
    }
    text = json.dumps(summary, indent=2)
    (args.output / "summary.json").write_text(text + "\n")
    print(text)
    return bool(expected) and not any(
        summary[key] for key in ("missing", "unexpected", "repeated", "not_passed"))


def down(args):
    compose(args, "down", "-v")


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("up", "run", "down"))
    parser.add_argument("--output", type=pathlib.Path, required=True,
                        help="directory for the kubeconfig and the results")
    parser.add_argument("--procs", type=int, default=12,
                        help="Ginkgo processes for the specs without [Serial]")
    parser.add_argument("--focus", help="run only the specs that match, one at a time")
    parser.add_argument("--project", default="k3s-two-node", help="Compose project name")
    parser.add_argument("--port", type=int, default=16443,
                        help="host port of the API server")
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    result = {"up": up, "run": run, "down": down}[args.command](args)
    return 1 if result is False else 0


if __name__ == "__main__":
    sys.exit(main())
