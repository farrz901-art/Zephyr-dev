from __future__ import annotations

import os
import shutil
import stat
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TARGETS = (".pytest_tmp_artifacts", ".pytest_cache")


def _handle_remove_error(
    function: object,
    path: str,
    excinfo: BaseException | tuple[type[BaseException], BaseException, object],
) -> None:
    del function
    exc = excinfo[1] if isinstance(excinfo, tuple) else excinfo
    if not isinstance(exc, PermissionError):
        raise exc
    target = Path(path)
    os.chmod(target, stat.S_IWRITE | stat.S_IREAD | stat.S_IEXEC)
    if target.is_dir():
        shutil.rmtree(target)
    else:
        target.unlink()


def clean_pytest_temp_artifacts() -> tuple[list[str], list[str]]:
    removed: list[str] = []
    skipped: list[str] = []
    for relative_name in TARGETS:
        target = ROOT / relative_name
        if not target.exists():
            continue
        try:
            if target.is_dir():
                shutil.rmtree(target, onexc=_handle_remove_error)
            else:
                target.unlink()
            removed.append(relative_name)
        except PermissionError:
            skipped.append(relative_name)
    return removed, skipped


def main() -> int:
    removed, skipped = clean_pytest_temp_artifacts()
    for relative_name in removed:
        print(relative_name)
    for relative_name in skipped:
        print(f"skipped:{relative_name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
