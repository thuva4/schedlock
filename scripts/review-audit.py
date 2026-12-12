"""Report RustSec warnings and fail on any vulnerability."""
import json
import sys

report = json.load(sys.stdin)
findings = report["vulnerabilities"]["list"]
for finding in findings:
    package = finding["package"]
    print("Requires review", finding["advisory"]["id"], package["name"], package["version"])
for category, warnings in report["warnings"].items():
    for warning in warnings:
        print(category, warning["advisory"]["id"], warning["package"]["name"])
sys.exit(1 if findings else 0)
