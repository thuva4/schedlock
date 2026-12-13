"""Compile the README as a consumer, without the workspace's dev-dependencies."""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import shutil
import subprocess

root = Path(__file__).resolve().parents[1]
section = (root / "README.md").read_text(encoding="utf-8").split("## Quickstart\n", 1)[1]
dependencies = section.split("```toml\n", 1)[1].split("```", 1)[0]
example = section.split("```rust\n", 1)[1].split("```", 1)[0]

with TemporaryDirectory() as tmp:
    app = Path(tmp)
    (app / "src").mkdir()
    (app / "src/main.rs").write_text(example, encoding="utf-8")
    (app / "Cargo.toml").write_text(
        '[package]\nname = "quickstart"\nversion = "0.1.0"\nedition = "2024"\n'
        + dependencies
        + '\n[workspace]\n[patch.crates-io]\nschedlock = { path = '
        + json.dumps((root / "crates/schedlock").as_posix(), ensure_ascii=False)
        + ' }\n',
        encoding="utf-8",
    )
    shutil.copyfile(root / "Cargo.lock", app / "Cargo.lock")
    # The workspace build populates the dependency cache before this check.
    target = Path(os.environ.get("CARGO_TARGET_DIR", root / "target")).resolve()
    subprocess.run(
        ["cargo", "run", "--offline", "--target-dir", target],
        cwd=app, check=True, timeout=180,
    )
