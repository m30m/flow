import contextlib

import pyarrow as pa
import structlog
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


class IcebergWriter:
    """Manages an Iceberg table for a single stream.

    Appending data and advancing the cursor (last_stream_offset in
    table properties) happen inside a single Iceberg transaction —
    either both commit or neither does. At-least-once semantics: a crash
    after writing data files but before the snapshot commit leaves
    orphaned files; the table is unchanged and the batcher re-processes
    the same batch on restart. Training queries must deduplicate on
    record_id.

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
        with contextlib.suppress(NamespaceAlreadyExistsError):
            self._catalog.create_namespace(self._namespace)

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

    def advance_cursor(self, last_offset: str) -> None:
        """Commit last_stream_offset without writing any data files.

        Called when an entire batch consists of invalid records: no Parquet
        file is written but we still need to advance the cursor so that a
        restart does not re-read the same malformed messages forever.
        """
        assert self._table is not None
        with self._table.transaction() as tx:
            tx.set_properties(last_stream_offset=last_offset)
