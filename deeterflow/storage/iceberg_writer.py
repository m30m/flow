import boto3  # type: ignore[import-untyped]
import pyarrow as pa
import structlog
from botocore.exceptions import ClientError  # type: ignore[import-untyped]
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, TableAlreadyExistsError
from pyiceberg.table import Table

from deeterflow.schemas.base import BaseRecord

log = structlog.get_logger(__name__)


def build_s3_catalog(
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


def ensure_s3_bucket(
    bucket: str, s3_endpoint: str, s3_access_key: str, s3_secret_key: str
) -> None:
    client = boto3.client(
        "s3",
        endpoint_url=s3_endpoint,
        aws_access_key_id=s3_access_key,
        aws_secret_access_key=s3_secret_key,
        region_name="us-east-1",
    )
    try:
        client.create_bucket(Bucket=bucket)
        log.info("s3_bucket_created", bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            raise


class IcebergWriter:
    """Manages an Iceberg table for a single stream.

    Appending data and advancing the cursor (last_stream_offset in
    table properties) happen inside a single Iceberg transaction —
    either both commit or neither does. Exactly-once semantics: a crash
    after writing data files but before the snapshot commit leaves
    orphaned files; the table is unchanged and the batcher re-processes
    the same batch safely.

    The writer is storage-agnostic: it talks only to the catalog. The
    caller is responsible for ensuring the underlying warehouse (S3
    bucket, local directory, …) exists before setup() is called.
    """

    def __init__(
        self,
        catalog: SqlCatalog,
        namespace: str,
        table_name: str,
        record_class: type[BaseRecord],
    ) -> None:
        self._catalog = catalog
        self._namespace = namespace
        self._table_name = table_name
        self._iceberg_schema = record_class.iceberg_schema
        self._partition_spec = record_class.iceberg_partition_spec
        self._table: Table | None = None

    def setup(self) -> None:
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

    def cursor(self) -> str:
        assert self._table is not None, "call setup() first"
        return self._table.properties.get("last_stream_offset", "0-0")

    def append(self, pa_table: pa.Table, last_offset: str) -> None:
        assert self._table is not None
        with self._table.transaction() as tx:
            tx.append(pa_table)
            tx.set_properties(last_stream_offset=last_offset)
