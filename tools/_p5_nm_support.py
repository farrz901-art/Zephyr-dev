from __future__ import annotations

import importlib
import json
import socket
import subprocess
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol, cast
from urllib.parse import parse_qsl, quote, urlsplit, urlunsplit

import httpx

from zephyr_ingest.testing.p45 import LoadedP45Env


def current_timestamp_utc() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def reserve_unused_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def write_http_json_source_spec(
    path: Path,
    *,
    stream: str,
    url: str,
    cursor_param: str = "cursor",
    query: dict[str, str] | None = None,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "http_json_cursor_v1",
            "stream": stream,
            "url": url,
            "cursor_param": cursor_param,
            "query": {} if query is None else query,
        }
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_postgresql_source_spec(
    path: Path,
    *,
    stream: str,
    connection_name: str,
    dsn: str,
    schema: str,
    table: str,
    columns: Sequence[str],
    cursor_column: str,
    cursor_start: str,
    batch_size: int = 2,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "postgresql_incremental_v1",
            "stream": stream,
            "connection_name": connection_name,
            "dsn": dsn,
            "schema": schema,
            "table": table,
            "columns": list(columns),
            "cursor_column": cursor_column,
            "cursor_start": cursor_start,
            "batch_size": batch_size,
        }
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_clickhouse_source_spec(
    path: Path,
    *,
    stream: str,
    connection_name: str,
    url: str,
    database: str,
    table: str,
    columns: Sequence[str],
    cursor_column: str,
    cursor_start: str,
    username: str,
    password: str,
    batch_size: int = 2,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "clickhouse_incremental_v1",
            "stream": stream,
            "connection_name": connection_name,
            "url": url,
            "database": database,
            "table": table,
            "columns": list(columns),
            "cursor_column": cursor_column,
            "cursor_start": cursor_start,
            "batch_size": batch_size,
            "username": username,
            "password": password,
        }
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_kafka_source_spec(
    path: Path,
    *,
    stream: str,
    connection_name: str,
    brokers: Sequence[str],
    topic: str,
    partition: int,
    offset_start: int | None,
    batch_size: int,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "kafka_partition_offset_v1",
            "stream": stream,
            "connection_name": connection_name,
            "brokers": list(brokers),
            "topic": topic,
            "partition": partition,
            "offset_start": offset_start,
            "batch_size": batch_size,
        }
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_mongodb_source_spec(
    path: Path,
    *,
    stream: str,
    connection_name: str,
    uri: str,
    database: str,
    collection: str,
    fields: Sequence[str],
    cursor_field: str,
    cursor_start: str | None,
    batch_size: int,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "mongodb_incremental_v1",
            "stream": stream,
            "connection_name": connection_name,
            "uri": uri,
            "database": database,
            "collection": collection,
            "fields": list(fields),
            "cursor_field": cursor_field,
            "cursor_start": cursor_start,
            "batch_size": batch_size,
        }
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_http_document_source_spec(
    path: Path,
    *,
    url: str,
    accept: str | None = None,
    timeout_s: float = 10.0,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "http_document_v1",
            "url": url,
            "timeout_s": timeout_s,
        }
    }
    if accept is not None:
        source = cast(dict[str, object], payload["source"])
        source["accept"] = accept
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_s3_source_spec(
    path: Path,
    *,
    bucket: str,
    key: str,
    region: str,
    access_key: str,
    secret_key: str,
    endpoint_url: str | None,
    session_token: str | None = None,
    version_id: str | None = None,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "s3_document_v1",
            "bucket": bucket,
            "key": key,
            "region": region,
            "access_key": access_key,
            "secret_key": secret_key,
            "endpoint_url": endpoint_url,
            "session_token": session_token,
            "version_id": version_id,
        }
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_git_source_spec(
    path: Path,
    *,
    repo_root: str,
    commit: str,
    relative_path: str,
) -> None:
    payload: dict[str, object] = {
        "source": {
            "kind": "git_document_v1",
            "repo_root": repo_root,
            "commit": commit,
            "relative_path": relative_path,
        }
    }
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def write_google_drive_source_spec(
    path: Path,
    *,
    file_id: str,
    access_token: str,
    acquisition_mode: str = "download",
    export_mime_type: str | None = None,
    drive_id: str | None = None,
    timeout_s: float = 10.0,
) -> None:
    source: dict[str, object] = {
        "kind": "google_drive_document_v1",
        "file_id": file_id,
        "access_token": access_token,
        "acquisition_mode": acquisition_mode,
        "timeout_s": timeout_s,
    }
    if export_mime_type is not None:
        source["export_mime_type"] = export_mime_type
    if drive_id is not None:
        source["drive_id"] = drive_id
    path.write_text(json.dumps({"source": source}, ensure_ascii=False, indent=2), encoding="utf-8")


def write_confluence_source_spec(
    path: Path,
    *,
    site_url: str,
    page_id: str,
    access_token: str,
    email: str | None = None,
    space_key: str | None = None,
    page_version: int | None = None,
    timeout_s: float = 10.0,
) -> None:
    source: dict[str, object] = {
        "kind": "confluence_document_v1",
        "site_url": site_url,
        "page_id": page_id,
        "access_token": access_token,
        "timeout_s": timeout_s,
    }
    if email is not None:
        source["email"] = email
    if space_key is not None:
        source["space_key"] = space_key
    if page_version is not None:
        source["page_version"] = page_version
    path.write_text(json.dumps({"source": source}, ensure_ascii=False, indent=2), encoding="utf-8")


def http_fixture_base(env: LoadedP45Env) -> str:
    return env.require("ZEPHYR_P45_HTTP_FIXTURE_BASE").rstrip("/")


def postgresql_dsn(
    env: LoadedP45Env,
    *,
    password: str | None = None,
    port: int | None = None,
    database: str | None = None,
) -> str:
    user = env.require("ZEPHYR_P45_POSTGRES_USER")
    host = env.require("ZEPHYR_P45_POSTGRES_HOST")
    resolved_port = port or int(env.require("ZEPHYR_P45_POSTGRES_PORT"))
    resolved_database = database or env.require("ZEPHYR_P45_POSTGRES_DB")
    resolved_password = password or env.require("ZEPHYR_P45_POSTGRES_PASSWORD")
    return (
        f"postgresql://{quote(user, safe='')}:{quote(resolved_password, safe='')}"
        f"@{host}:{resolved_port}/{quote(resolved_database, safe='')}"
    )


def clickhouse_url(env: LoadedP45Env, *, port: int | None = None) -> str:
    raw_url = env.require("ZEPHYR_P45_CLICKHOUSE_URL")
    split = urlsplit(raw_url)
    resolved_port = split.port if port is None else port
    netloc = split.hostname if resolved_port is None else f"{split.hostname}:{resolved_port}"
    assert netloc is not None
    return urlunsplit((split.scheme, netloc, split.path, split.query, split.fragment))


def kafka_bootstrap_servers(env: LoadedP45Env) -> tuple[str, ...]:
    raw = env.require("ZEPHYR_P45_KAFKA_BROKERS")
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def make_kafka_topic_name(*, prefix: str, suffix: str) -> str:
    normalized_suffix = "".join(
        character if character.isalnum() else "-" for character in suffix.lower()
    ).strip("-")
    return f"{prefix}-{normalized_suffix}"


def mongodb_uri(
    env: LoadedP45Env,
    *,
    password: str | None = None,
    port: int | None = None,
) -> str:
    raw_uri = env.require("ZEPHYR_P45_MONGODB_URI")
    split = urlsplit(raw_uri)
    assert split.hostname is not None
    username = split.username or env.require("ZEPHYR_P45_MONGODB_USERNAME")
    resolved_password = password or (split.password or env.require("ZEPHYR_P45_MONGODB_PASSWORD"))
    host = split.hostname
    resolved_port = split.port if port is None else port
    netloc = (
        f"{quote(username, safe='')}:{quote(resolved_password, safe='')}@{host}:{resolved_port}"
    )
    query_items = dict(parse_qsl(split.query, keep_blank_values=True))
    query_items["serverSelectionTimeoutMS"] = "1500"
    query_items["connectTimeoutMS"] = "1500"
    query_items["socketTimeoutMS"] = "1500"
    query = "&".join(f"{quote(name)}={quote(value)}" for name, value in sorted(query_items.items()))
    return urlunsplit((split.scheme, netloc, split.path, query, split.fragment))


def s3_endpoint(env: LoadedP45Env, *, port: int | None = None) -> str:
    raw = env.require("ZEPHYR_P45_S3_ENDPOINT").rstrip("/")
    if port is None:
        return raw
    prefix, rest = raw.split("://", 1)
    host = rest.split("/", 1)[0].split(":", 1)[0]
    return f"{prefix}://{host}:{port}"


def s3_bucket(env: LoadedP45Env) -> str:
    return env.require("ZEPHYR_P45_S3_BUCKET")


def s3_region(env: LoadedP45Env) -> str:
    return env.require("ZEPHYR_P45_S3_REGION")


def s3_access_key(env: LoadedP45Env) -> str:
    return env.require("ZEPHYR_P45_S3_ACCESS_KEY")


def s3_secret_key(env: LoadedP45Env) -> str:
    return env.require("ZEPHYR_P45_S3_SECRET_KEY")


class _PsycopgCursorProtocol(Protocol):
    def execute(self, query: str, params: Sequence[object] | None = None) -> object: ...

    def close(self) -> object: ...


class _PsycopgConnectionProtocol(Protocol):
    def cursor(self) -> _PsycopgCursorProtocol: ...

    def commit(self) -> object: ...

    def close(self) -> object: ...


class _MongoCollectionProtocol(Protocol):
    def drop(self) -> object: ...

    def insert_many(self, documents: Sequence[dict[str, object]]) -> object: ...


class _MongoDatabaseProtocol(Protocol):
    def __getitem__(self, name: str) -> _MongoCollectionProtocol: ...


class _MongoClientProtocol(Protocol):
    def __getitem__(self, name: str) -> _MongoDatabaseProtocol: ...

    def close(self) -> object: ...


class _Boto3S3ClientProtocol(Protocol):
    def list_buckets(self) -> dict[str, object]: ...

    def create_bucket(self, *, Bucket: str) -> object: ...

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
    ) -> dict[str, object]: ...


class _KafkaDeliveryReportProtocol(Protocol):
    def offset(self) -> int: ...


def _connect_psycopg(dsn: str) -> _PsycopgConnectionProtocol:
    psycopg_module = importlib.import_module("psycopg")
    connect = getattr(psycopg_module, "connect", None)
    assert callable(connect)
    connection = connect(dsn)
    return cast(_PsycopgConnectionProtocol, connection)


def _connect_pymongo(uri: str) -> _MongoClientProtocol:
    pymongo_module = importlib.import_module("pymongo")
    mongo_client_cls = getattr(pymongo_module, "MongoClient")
    client = mongo_client_cls(uri)
    return cast(_MongoClientProtocol, client)


def _load_confluent_kafka_module() -> object:
    return importlib.import_module("confluent_kafka")


def _build_boto3_s3_client(
    env: LoadedP45Env,
    *,
    endpoint_url: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
    session_token: str | None = None,
) -> _Boto3S3ClientProtocol:
    boto3 = importlib.import_module("boto3")
    session_module = getattr(boto3, "session")
    session_cls = getattr(session_module, "Session")
    botocore_config_module = importlib.import_module("botocore.config")
    config_cls = getattr(botocore_config_module, "Config")
    session = session_cls(
        aws_access_key_id=s3_access_key(env) if access_key is None else access_key,
        aws_secret_access_key=s3_secret_key(env) if secret_key is None else secret_key,
        aws_session_token=session_token,
        region_name=s3_region(env),
    )
    client = session.client(
        "s3",
        endpoint_url=s3_endpoint(env) if endpoint_url is None else endpoint_url,
        region_name=s3_region(env),
        config=config_cls(connect_timeout=5, read_timeout=5, proxies={}),
    )
    return cast(_Boto3S3ClientProtocol, client)


def clickhouse_http_command(
    env: LoadedP45Env,
    *,
    query: str,
    url: str | None = None,
) -> httpx.Response:
    return httpx.post(
        (clickhouse_url(env) if url is None else url).rstrip("/") + "/",
        params={
            "database": env.require("ZEPHYR_P45_CLICKHOUSE_DATABASE"),
            "query": query,
        },
        auth=(
            env.require("ZEPHYR_P45_CLICKHOUSE_USERNAME"),
            env.require("ZEPHYR_P45_CLICKHOUSE_PASSWORD"),
        ),
        timeout=10.0,
        trust_env=False,
    )


def reset_postgresql_cursor_table(
    env: LoadedP45Env,
    *,
    table: str,
    rows: Sequence[tuple[str, str, str]],
) -> None:
    assert table.isidentifier()
    connection = _connect_psycopg(postgresql_dsn(env))
    cursor = connection.cursor()
    try:
        cursor.execute(f'DROP TABLE IF EXISTS public."{table}"')
        cursor.execute(
            f'CREATE TABLE public."{table}" ('
            "customer_id TEXT NOT NULL, "
            "doc_cursor TEXT PRIMARY KEY, "
            "name TEXT NOT NULL)"
        )
        for customer_id, doc_cursor, name in rows:
            cursor.execute(
                f'INSERT INTO public."{table}" (customer_id, doc_cursor, name) VALUES (%s, %s, %s)',
                (customer_id, doc_cursor, name),
            )
        connection.commit()
    finally:
        cursor.close()
        connection.close()


def reset_clickhouse_cursor_table(
    env: LoadedP45Env,
    *,
    table: str,
    rows: Sequence[tuple[str, str, str]],
) -> None:
    assert table.isidentifier()
    clickhouse_http_command(env, query=f"DROP TABLE IF EXISTS `{table}`").raise_for_status()
    clickhouse_http_command(
        env,
        query=(
            f"CREATE TABLE `{table}` ("
            "customer_id String, "
            "doc_cursor String, "
            "segment String"
            ") ENGINE = MergeTree "
            "ORDER BY doc_cursor"
        ),
    ).raise_for_status()
    values = ", ".join(
        f"('{customer_id}','{doc_cursor}','{segment}')" for customer_id, doc_cursor, segment in rows
    )
    clickhouse_http_command(
        env,
        query=f"INSERT INTO `{table}` (customer_id, doc_cursor, segment) VALUES {values}",
    ).raise_for_status()


def create_kafka_topic(
    *,
    env: LoadedP45Env,
    topic: str,
    partitions: int = 1,
) -> None:
    admin_module = importlib.import_module("confluent_kafka.admin")
    admin_client_cls = getattr(admin_module, "AdminClient")
    new_topic_cls = getattr(admin_module, "NewTopic")
    admin_client = admin_client_cls({"bootstrap.servers": ",".join(kafka_bootstrap_servers(env))})
    futures = admin_client.create_topics(
        [new_topic_cls(topic=topic, num_partitions=partitions, replication_factor=1)]
    )
    future = futures[topic]
    try:
        future.result(10.0)
    except Exception as err:
        message = str(err)
        if (
            "TopicExists" not in message
            and "already exists" not in message
            and "already been created" not in message
        ):
            raise


def produce_kafka_messages(
    *,
    env: LoadedP45Env,
    topic: str,
    partition: int,
    values: Sequence[bytes | str | dict[str, object]],
) -> list[int]:
    kafka_module = _load_confluent_kafka_module()
    producer_cls = getattr(kafka_module, "Producer")
    producer = producer_cls({"bootstrap.servers": ",".join(kafka_bootstrap_servers(env))})
    offsets: list[int] = []
    errors: list[BaseException] = []

    def _on_delivery(err: object, message: object) -> None:
        if err is not None:
            if isinstance(err, BaseException):
                errors.append(err)
            else:
                errors.append(RuntimeError(str(err)))
            return
        typed_message = cast(_KafkaDeliveryReportProtocol, message)
        offsets.append(typed_message.offset())

    for value in values:
        if isinstance(value, dict):
            payload = json.dumps(value, ensure_ascii=False).encode("utf-8")
        elif isinstance(value, str):
            payload = value.encode("utf-8")
        else:
            payload = value
        producer.produce(
            topic,
            value=payload,
            partition=partition,
            on_delivery=_on_delivery,
        )
        producer.poll(0.0)
    producer.flush(10.0)
    if errors:
        raise errors[0]
    return sorted(offsets)


def reset_mongodb_collection(
    env: LoadedP45Env,
    *,
    database: str,
    collection: str,
    documents: Sequence[dict[str, object]],
) -> None:
    client = _connect_pymongo(mongodb_uri(env))
    try:
        collection_handle = client[database][collection]
        collection_handle.drop()
        if documents:
            collection_handle.insert_many(list(documents))
    finally:
        client.close()


def seed_minio_text_object(
    env: LoadedP45Env,
    *,
    bucket: str,
    key: str,
    body: str,
    content_type: str = "text/plain",
) -> str | None:
    client = _build_boto3_s3_client(env)
    listed = client.list_buckets()
    bucket_items = cast(list[object], listed.get("Buckets", []))
    bucket_names = {
        cast(dict[str, object], item).get("Name") for item in bucket_items if isinstance(item, dict)
    }
    if bucket not in bucket_names:
        client.create_bucket(Bucket=bucket)
    response = client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType=content_type,
    )
    etag = response.get("ETag")
    return etag if isinstance(etag, str) else None


def init_git_text_repo(
    repo_root: Path,
    *,
    relative_path: str,
    content: str,
) -> str:
    file_path = repo_root / Path(relative_path)
    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_text(content, encoding="utf-8")
    _run_git(repo_root=repo_root, args=["init"])
    _run_git(repo_root=repo_root, args=["config", "user.email", "codex@example.test"])
    _run_git(repo_root=repo_root, args=["config", "user.name", "Codex"])
    _run_git(repo_root=repo_root, args=["add", relative_path.replace("\\", "/")])
    _run_git(repo_root=repo_root, args=["commit", "-m", "add report"])
    return _run_git(repo_root=repo_root, args=["rev-parse", "HEAD"]).strip()


def _run_git(*, repo_root: Path, args: list[str]) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo_root), *args],
        capture_output=True,
        check=False,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "git command failed")
    return result.stdout.strip()
