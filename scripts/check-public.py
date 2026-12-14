#!/usr/bin/env python3
"""Check publication files, document links, and report privacy."""

from collections import Counter
from pathlib import Path
import re
import subprocess
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]


def anchors(path):
    result, seen = set(), Counter()
    for line in path.read_text().splitlines():
        if not re.match(r"^#{1,6} ", line):
            continue
        value = re.sub(r"[^\w\- ]", "", line.lstrip("# ").lower()).replace(" ", "-")
        result.add(value if seen[value] == 0 else f"{value}-{seen[value]}")
        seen[value] += 1
    return result


def reference_targets(text):
    """Yield source lines and destinations for reference definitions outside code blocks."""
    definition = re.compile(r"^ {0,3}\[(?!\^)(?:\\.|[^\[\]\\])+\]:[ \t]*(.*)$")
    destination = re.compile(r'''(?:<([^<>]+)>|([^\s<>]+))(?=[ \t]*(?:$|[ \t]["'(]))''')
    fence_marker = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
    lines = text.splitlines()
    fence = ""
    list_indent = 0
    for index, line in enumerate(lines):
        if fence and list_indent and line.strip() and not line.startswith(" " * list_indent):
            fence = ""
        if fence:
            marker = fence_marker.match(line[list_indent:])
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                fence = ""
            continue
        item = re.match(r"^ {0,3}(?:[-*+]|\d{1,9}[.)]) {1,4}", line)
        list_indent = item.end() if item else 0
        marker = fence_marker.match(line[list_indent:])
        if marker and (marker[1][0] == "~" or "`" not in marker[2]):
            fence = marker[1]
            continue
        match = definition.match(line)
        if match:
            value = match[1]
            number = index + 1
            if not value and number < len(lines):
                value = lines[number].lstrip(" \t")
                number += 1
            target = destination.match(value)
            if target:
                yield number, target[1] or target[2]


def check_local_links(path, text, root):
    """Return publication errors and the number of local Markdown links in one document."""
    root = root.resolve()
    path = path.resolve()
    name = path.relative_to(root).as_posix()
    errors = []
    links = 0

    def check(target_text, line_number):
        nonlocal links
        link = urlsplit(target_text)
        if link.scheme or link.netloc:
            return
        target = ((path.parent / unquote(link.path)).resolve()
                  if link.path else path.resolve())
        links += 1
        if not target.is_relative_to(root) or not target.is_file():
            errors.append(f"{name}:{line_number}: missing local link target {target_text}")
        elif link.fragment and target.suffix == ".md" and \
                unquote(link.fragment) not in anchors(target):
            errors.append(f"{name}:{line_number}: missing section {target_text}")

    for match in re.finditer(r"\[[^\]]*\]\(([^)\s]+)\)", text):
        line_number = text.count("\n", 0, match.start()) + 1
        check(match[1], line_number)

    for line_number, target in reference_targets(text):
        check(target, line_number)

    return errors, links


def main():
    names = set(subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT).decode().split("\0")) - {""}
    errors, links, documents = [], 0, 0
    for name in sorted(names):
        path = ROOT / name
        if path.is_symlink():
            errors.append(f"{name}: review the symlink before publication")
            continue
        if not path.is_file():
            continue
        if path.suffix in {".pem", ".key", ".p12", ".pfx", ".snapshot"} or \
                (path.name.startswith(".env") and path.name != ".env.example"):
            errors.append(f"{name}: credential or data file is not a publication input")
        if path.suffix != ".md" and not (name.startswith("results/") and path.suffix == ".json"):
            continue
        text = path.read_text()
        for number, line in enumerate(text.splitlines(), 1):
            if re.search(r"/(?:Users|home)/[^/\s\"'<>]+", line):
                errors.append(f"{name}:{number}: contains a workstation home path")
            if re.search(r"(?:codex|plugin|skill)://", line):
                errors.append(f"{name}:{number}: contains a private application link")
            if path.suffix == ".md" and name != "AGENTS.md" and len(line) > 100:
                errors.append(f"{name}:{number}: exceeds 100 columns")
        if path.suffix != ".md":
            continue
        documents += 1
        document_errors, document_links = check_local_links(path, text, ROOT)
        errors.extend(document_errors)
        links += document_links
    for error in errors:
        print(error)
    print(f"Checked {documents} documents and {links} local links; {len(errors)} errors.")
    raise SystemExit(bool(errors))


if __name__ == "__main__":
    main()
