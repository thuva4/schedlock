"""Fail on new RustSec findings or a change to either reviewed dependency path."""
import json
import subprocess
import sys

def consumers(package):
    output = subprocess.check_output([
        "cargo", "tree", "--workspace", "--all-features", "--locked", "--target", "all",
        "--prefix", "none", "--depth", "1", "--invert", package,
    ], text=True)
    return set(output.splitlines())

report = json.load(sys.stdin)
failed = False
for finding in report["vulnerabilities"]["list"]:
    advisory = finding["advisory"]["id"]
    name = finding["package"]["name"]
    version = finding["package"]["version"]
    reviewed = False
    if (advisory, name, version) == ("RUSTSEC-2026-0459", "libsqlite3-sys", "0.30.1"):
        reviewed = not consumers(name)
    if (advisory, name, version) == ("RUSTSEC-2023-0071", "rsa", "0.9.10"):
        reviewed = consumers(name) == {"rsa v0.9.10", "sqlx-mysql v0.8.6"}
    print("Reviewed in SECURITY.md" if reviewed else "Requires review", advisory, name, version)
    failed |= not reviewed
for category, warnings in report["warnings"].items():
    for warning in warnings:
        print(category, warning["advisory"]["id"], warning["package"]["name"])
sys.exit(int(failed))
