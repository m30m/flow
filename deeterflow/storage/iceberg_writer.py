import asyncio

import boto3
import pyarrow as pa
import structlog
from botocore.exceptions import ClientError
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table

log = structlog.get_logger(__name__)


def build_catalog(
    catalog_uri: str,
    bucket: str,
    s3_endpoint: str,
    s3_access_key: str,
    s3_secret_key: str,
) -> SqlCatalog:
    return SqlCatalog(
        "deeterflow",
        **{
            "uri": catalog_uri,
            "warehouse": f"s3://{bucket}/warehouse",
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": s3_access_key,
            "s3.secret-access-key": s3_secret_key,
            "s3.path-style-access": "true",
        },
    )


class IcebergWriter:
    """Manages an Iceberg table for a single stream.

    Appending data and advancing the cursor (last_stream_offset in
    table properties) happen inside a single Iceberg transaction —
    either both commit or neither does. Exactly-once semantics: a crash
    after writing data files but before the snapshot commit leaves
    orphaned files; the table is unchanged and the batcher re-processes
    the same batch safely.
    """

    def __init__(
        self,
        catalog: SqlCatalog,
        namespace: str,
        table_name: str,
        iceberg_schema: Schema,
        partition_spec: PartitionSpec,
        bucket: str,
        s3_endpoint: str,
        s3_access_key: str,
        s3_secret_key: str,
    ) -> None:
        self._catalog = catalog
        self._namespace = namespace
        self._table_name = table_name
        self._iceberg_schema = iceberg_schema
        self._partition_spec = partition_spec
        self._bucket = bucket
        self._s3_endpoint = s3_endpoint
        self._s3_access_key = s3_access_key
        self._s3_secret_key = s3_secret_key
        self._table: Table | None = None

    async def setup(self) -> None:
        await asyncio.to_thread(self._setup_sync)

    def cursor(self) -> str:
        assert self._table is not None, "call setup() first"
        return self._table.properties.get("last_stream_offset", "0-0")

    async def append(self, pa_table: pa.Table, last_offset: str) -> None:
        await asyncio.to_thread(self._append_sync, pa_table, last_offset)

    def _setup_sync(self) -> None:
        self._ensure_bucket()

        try:
            self._catalog.create_namespace(self._namespace)
        except NamespaceAlreadyExistsError:
            pass

        identifier = (self._namespace, self._table_name)
        try:
            self._table = self._catalog.create_table(
                identifier,
                schema=self._iceberg_schema,
                partition_spec=self._partition_spec,
            )
            log.info("iceberg_table_created", table=f"{self._namespace}.{self._table_name}")
        except TableAlreadyExistsError:
            self._table = self._catalog.load_table(identifier)
            log.info("iceberg_table_loaded", table=f"{self._namespace}.{self._table_name}")

    def _append_sync(self, pa_table: pa.Table, last_offset: str) -> None:
        assert self._table is not None
        with self._table.transaction() as tx:
            tx.append(pa_table)
            tx.set_properties(last_stream_offset=last_offset)

    def _ensure_bucket(self) -> None:
        client = boto3.client(
            "s3",
            endpoint_url=self._s3_endpoint,
            aws_access_key_id=self._s3_access_key,
            aws_secret_access_key=self._s3_secret_key,
            region_name="us-east-1",
        )
        try:
            client.create_bucket(Bucket=self._bucket)
            log.info("s3_bucket_created", bucket=self._bucket)
        except ClientError as e:
            if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise
