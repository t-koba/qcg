#!/usr/bin/env python3
"""Exercise the POSIX ZIP fallback with and without archived execute bits."""

import os
import shutil
import stat
import subprocess
import tempfile
import zipfile
from pathlib import Path

if os.name != "posix":
    print("POSIX ZIP fallback permission test skipped")
    raise SystemExit(0)

repo_root = Path(__file__).resolve().parent.parent
with tempfile.TemporaryDirectory(prefix="qcg-zip-fallback-") as tmp:
    root = Path(tmp)
    minimal_path = root / "path"
    minimal_path.mkdir()
    for tool in ("python3", "mktemp", "rm", "find", "head"):
        target = shutil.which(tool)
        if target is None:
            raise SystemExit(f"required test tool not found: {tool}")
        (minimal_path / tool).symlink_to(target)

    def run_case(permission: int, executable: bool) -> None:
        archive_path = root / f"bundle-{permission:o}.zip"
        marker = root / f"ran-{permission:o}"
        with zipfile.ZipFile(archive_path, "w") as archive:
            for name in (
                "bundle/bin/",
                "bundle/share/",
                "bundle/share/qcg/",
                "bundle/share/qcg/generators/",
                "bundle/share/qcg/generators/generator/",
            ):
                archive.writestr(name, "")
            binary = zipfile.ZipInfo("bundle/bin/qcg")
            binary.create_system = 3
            binary.external_attr = (stat.S_IFREG | permission) << 16
            archive.writestr(
                binary,
                '#!/bin/sh\n: > "$ZIP_MODE_MARKER"\nexit 42\n',
            )

        env = dict(os.environ, PATH=str(minimal_path), TMPDIR=tmp, ZIP_MODE_MARKER=str(marker))
        result = subprocess.run(
            ["/bin/bash", str(repo_root / "scripts/check-dist-bundle.sh"), "--archive", str(archive_path)],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        if executable:
            valid = result.returncode == 42 and marker.is_file() and "permission denied" not in result.stderr.lower()
        else:
            valid = result.returncode == 126 and not marker.exists() and "permission denied" in result.stderr.lower()
        if not valid:
            raise SystemExit(
                f"ZIP mode {permission:o} was not preserved as expected "
                f"(status {result.returncode}):\n{result.stderr}"
            )

    # The fake binary's status 42 proves that the smoke invoked it after extraction.
    run_case(0o755, executable=True)
    run_case(0o644, executable=False)

print("POSIX ZIP fallback permission checks passed")
