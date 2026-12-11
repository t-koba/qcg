#!/usr/bin/env python3
"""Exercise the POSIX ZIP fallback with explicit, missing, and unusable modes."""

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
real_python = shutil.which("python3")
if real_python is None:
    raise SystemExit("required test tool not found: python3")

with tempfile.TemporaryDirectory(prefix="qcg-zip-fallback-") as tmp:
    root = Path(tmp)
    minimal_path = root / "path"
    minimal_path.mkdir()
    for tool in ("mktemp", "rm", "find", "head"):
        target = shutil.which(tool)
        if target is None:
            raise SystemExit(f"required test tool not found: {tool}")
        (minimal_path / tool).symlink_to(target)

    # Observe the extracted file before the smoke script removes its temp tree.
    (minimal_path / "python3").write_text(
        """#!/bin/bash
"$ZIP_MODE_REAL_PYTHON" "$@"
status=$?
if [ "$status" -eq 0 ] && [ "${1-}" = "-" ] && [ "${2-}" = "$ZIP_MODE_ARCHIVE" ]; then
  "$ZIP_MODE_REAL_PYTHON" - "$3" "$ZIP_MODE_RECORD" <<'PYRECORD'
import stat
import sys
from pathlib import Path

binary = Path(sys.argv[1]) / "bundle/bin/qcg"
Path(sys.argv[2]).write_text(f"{stat.S_IMODE(binary.stat().st_mode):04o}\\n")
PYRECORD
fi
exit "$status"
""",
        encoding="utf-8",
    )
    (minimal_path / "python3").chmod(0o755)

    def run_case(unix_mode: int, expected_mode: int, executable: bool) -> None:
        archive_path = root / f"bundle-{unix_mode:o}.zip"
        marker = root / f"ran-{unix_mode:o}"
        mode_record = root / f"mode-{unix_mode:o}"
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
            binary.external_attr = unix_mode << 16
            archive.writestr(
                binary,
                '#!/bin/sh\n: > "$ZIP_MODE_MARKER"\nexit 42\n',
            )
            # ZipFile.writestr fills zero external attributes with 0600; reset
            # after writing to represent an archive with genuinely absent mode.
            if unix_mode == 0:
                binary.external_attr = 0

        env = dict(
            os.environ,
            PATH=str(minimal_path),
            TMPDIR=tmp,
            ZIP_MODE_ARCHIVE=str(archive_path),
            ZIP_MODE_MARKER=str(marker),
            ZIP_MODE_REAL_PYTHON=real_python,
            ZIP_MODE_RECORD=str(mode_record),
        )
        result = subprocess.run(
            ["/bin/bash", str(repo_root / "scripts/check-dist-bundle.sh"), "--archive", str(archive_path)],
            env=env,
            preexec_fn=lambda: os.umask(0o022),
            capture_output=True,
            text=True,
            check=False,
        )
        actual_mode = int(mode_record.read_text(encoding="ascii").strip(), 8) if mode_record.exists() else None
        if executable:
            smoke_ok = result.returncode == 42 and marker.is_file()
        else:
            smoke_ok = (
                result.returncode != 0
                and not marker.exists()
                and "permission denied" in result.stderr.lower()
            )
        if not smoke_ok or actual_mode != expected_mode:
            raise SystemExit(
                f"ZIP mode {unix_mode:o} produced mode {actual_mode!r}, expected {expected_mode:04o} "
                f"(status {result.returncode}):\n{result.stderr}"
            )

    # Mode 755 invokes the fake binary; the other cases must retain their
    # non-executable mode. Missing/unusable metadata keeps umask-022 fallback.
    run_case(stat.S_IFREG | 0o755, 0o755, executable=True)
    run_case(stat.S_IFREG | 0o644, 0o644, executable=False)
    run_case(stat.S_IFREG, 0o000, executable=False)
    run_case(0, 0o644, executable=False)
    run_case(stat.S_IFIFO, 0o644, executable=False)

print("POSIX ZIP fallback permission checks passed")
