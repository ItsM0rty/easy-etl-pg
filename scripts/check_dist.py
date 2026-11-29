#!/usr/bin/env python3
"""Fail if built distributions contain files that must never ship.

Usage: python scripts/check_dist.py [DIST_DIR]   (default: dist)

Checks BOTH the wheel (*.whl) and the sdist (*.tar.gz). Exits 1 if either is
missing or if any archive member has a forbidden path component (private, env,
logs, config), is named data.csv, or ends in .log. Note that a directory such
as src/easy_etl_pg/state is legitimate and is not flagged.
"""

from __future__ import annotations

import sys
import tarfile
import zipfile
from pathlib import Path

FORBIDDEN_DIRS = {"private", "env", "logs", "config"}
FORBIDDEN_NAMES = {"data.csv"}
FORBIDDEN_SUFFIXES = (".log",)


def is_offender(member: str) -> bool:
    parts = [p for p in member.replace("\\", "/").split("/") if p]
    if not parts:
        return False
    *dirs, name = parts
    if member.endswith("/"):
        dirs, name = parts, ""
    if any(d.lower() in FORBIDDEN_DIRS for d in dirs):
        return True
    low = name.lower()
    return low in FORBIDDEN_NAMES or low.endswith(FORBIDDEN_SUFFIXES)


def members(path: Path) -> list[str]:
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as zf:
            return zf.namelist()
    with tarfile.open(path, "r:gz") as tf:
        return tf.getnames()


def main(argv: list[str]) -> int:
    dist = Path(argv[1] if len(argv) > 1 else "dist")
    wheels = sorted(dist.glob("*.whl"))
    sdists = sorted(dist.glob("*.tar.gz"))
    problems: list[str] = []
    if not wheels:
        problems.append(f"no wheel (*.whl) found in {dist}")
    if not sdists:
        problems.append(f"no sdist (*.tar.gz) found in {dist}")
    for archive in wheels + sdists:
        names = members(archive)
        for n in names:
            if is_offender(n):
                problems.append(f"{archive.name}: {n}")
        print(f"checked {archive.name}: {len(names)} entries")
    if problems:
        print("FAILED:", file=sys.stderr)
        for p in problems:
            print(f"  {p}", file=sys.stderr)
        return 1
    print("OK: no forbidden files in distributions")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
