from uns_stream.ingest_adapter import (
    accepted_partition_profiles_for_ingest,
    build_http_uns_api_backend_for_ingest,
    default_local_file_partition_config_for_ingest,
    normalize_uns_input_identity_sha_for_ingest,
    process_uns_file_for_ingest,
    run_safe_local_file_partition_for_ingest,
)


def hello() -> str:
    return "Hello from uns-stream!"


__all__ = [
    "accepted_partition_profiles_for_ingest",
    "build_http_uns_api_backend_for_ingest",
    "default_local_file_partition_config_for_ingest",
    "hello",
    "normalize_uns_input_identity_sha_for_ingest",
    "process_uns_file_for_ingest",
    "run_safe_local_file_partition_for_ingest",
]
