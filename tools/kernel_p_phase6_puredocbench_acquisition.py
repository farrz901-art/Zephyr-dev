from __future__ import annotations

import json

from zephyr_ingest.testing.kernel_p_phase6_puredocbench_acquisition import (
    acquire_puredocbench_v1,
)


def main() -> None:
    result = acquire_puredocbench_v1()
    print(
        json.dumps(
            {
                "archive_sha256": result.archive_sha256,
                "deleted_archive_bytes": result.deleted_archive_bytes,
                "page_count": result.page_count,
                "source_file_count": result.source_file_count,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
