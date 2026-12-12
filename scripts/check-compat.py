#!/usr/bin/env python3
"""Run the official etcd client tests and record their results."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

from reporting import write_report
from rustfs_fixture import shared_store


def package_tests(directory, tags=""):
    """Return the test names of each package in `directory` that builds with `tags`."""
    command = ["go", "test", "-mod=readonly", "-list", "."]
    if tags:
        command += ["-tags", tags]
    output = subprocess.check_output(command + ["./..."], cwd=directory, text=True)
    packages, names = {}, set()
    for line in output.splitlines():
        if re.fullmatch(r"(?:Test|Fuzz|Benchmark|Example)\w*", line):
            names.add(line)
        elif line.startswith(("ok ", "? ")):
            packages[line.split()[1]] = names
            names = set()
    return packages


def untagged_skip(directory, tags):
    """Return a -skip expression for the tests that also build without `tags`.

    `go test -skip` matches names in every package. A name that builds without tags in one
    package and only with tags in another would skip the tagged test too, so it is an error.
    """
    untagged, tagged = package_tests(directory), package_tests(directory, tags)
    names = set().union(*untagged.values())
    if not names:
        raise SystemExit(f"No untagged tests found in {directory}")
    collisions = sorted(f"{package}.{name}" for package, tests in tagged.items()
                        for name in tests & names - untagged.get(package, set()))
    if collisions:
        raise SystemExit("A tagged test shares its name with an untagged test of another "
                         "package, so --tagged-only would skip it: " + ", ".join(collisions))
    return "^(" + "|".join(sorted(names)) + ")$"


def main():
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=root / "target/release/slatedb-etcd")
    parser.add_argument("--output", type=Path, default=root / "results/etcd-compatibility.json")
    parser.add_argument("--tags", default="", help="Go build tags, such as upstream or robustness")
    parser.add_argument("--run", default="", help="Go test name expression")
    parser.add_argument("--tagged-only", action="store_true",
                        help="Skip the tests that also build without --tags; a run without tags "
                             "covers them")
    parser.add_argument("--all-capabilities", action="store_true")
    parser.add_argument("--suite", choices=["compat", "downstream"], default="compat")
    parser.add_argument("--deployment", default="three local service processes; one embedded reference etcd")
    args = parser.parse_args()
    if args.tagged_only and not args.tags:
        parser.error("--tagged-only requires --tags")
    binary = args.binary.resolve()
    command = ["go", "test", "-mod=readonly", "-json", "-count=1", "-timeout=30m"]
    if args.tags:
        command += ["-tags", args.tags]
    if args.run:
        command += ["-run", args.run]
    if args.tagged_only:
        command += ["-skip", untagged_skip(root / "tests" / args.suite, args.tags)]
    command += ["./..."]
    log = root / "tmp/test-results" / (args.output.stem + ".jsonl")
    log.parent.mkdir(parents=True, exist_ok=True)
    report = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "reference_etcd": "3.6.5",
        "client": "go.etcd.io/etcd/client/v3 v3.6.5",
        "go": subprocess.check_output(["go", "version"], text=True).strip(),
        "deployment": args.deployment,
        "suite": args.suite,
        "command": command,
        "profile": "all-capabilities" if args.all_capabilities else "supported-capabilities",
        "log": str(log),
        "tests": [],
    }
    # Clusters run in shared state mode on one RustFS server. A failed start must not leave an
    # earlier passed report.
    with shared_store(args.output, report) as store:
        report["object_store"] = store
        process = subprocess.Popen(
            command, cwd=root / "tests" / args.suite,
            env=dict(os.environ, SLATEDB_ETCD_BINARY=str(binary)),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        output = []
        messages = {}
        results, empty_packages = [], set()
        for line in process.stdout:
            output.append(line)
            try:
                event = json.loads(line)
            except ValueError:
                print(line, end="")
                continue
            name = event.get("Test")
            # Go can pass the parents of a missing subtest. It then warns for that package.
            package = event.get("Package")
            if not name and event.get("Output", "").strip() == "testing: warning: no tests to run":
                empty_packages.add(package)
            if name and event.get("Output"):
                messages.setdefault(name, []).append(event["Output"].strip())
            if event.get("Action") in ("pass", "fail", "skip") and event.get("Test"):
                result = {"name": name, "result": event["Action"], "seconds": event.get("Elapsed")}
                if event["Action"] != "pass":
                    result["details"] = messages.get(name, [])
                results.append((package, result))
                if event["Action"] != "pass" or (not args.run and "/" not in name):
                    print(event["Action"], name, flush=True)
        process.stdout.close()
        code = process.wait()
    report["tests"] = [
        result for package, result in results
        if package not in empty_packages or result["result"] != "pass"
    ]
    # For a focused run, show a parent pass only after checking the package warning.
    if args.run:
        for test in report["tests"]:
            if test["result"] == "pass" and "/" not in test["name"]:
                print("pass", test["name"])
    log.write_text("".join(output))
    counts = Counter(test["result"] for test in report["tests"])
    report["counts"] = dict(counts)
    names = {test["name"] for test in report["tests"]}
    report["leaf_counts"] = dict(Counter(
        test["result"] for test in report["tests"]
        if not any(name.startswith(test["name"] + "/") for name in names)
    ))
    report["passed"] = code == 0 and counts["pass"] > 0
    if code == 0 and not report["passed"]:
        report["error"] = "No matching test passed. Check --run and --tags."
        print(report["error"])
        print("Go log:", log)
    report["complete"] = report["passed"] and counts["skip"] == 0
    args.output.parent.mkdir(parents=True, exist_ok=True)
    write_report(args.output, report)
    if code != 0:
        print("".join(output))
    print("Report:", args.output)
    raise SystemExit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
