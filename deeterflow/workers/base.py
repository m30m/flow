from typing import ClassVar, Protocol, runtime_checkable

from deeterflow.schemas.base import BaseRecord


@runtime_checkable
class Worker(Protocol):
    """Contract every derived-signal worker implements.

    A Worker reads records from one Redis stream, transforms them, and
    writes output records to another Redis stream. It is architecturally
    identical to a Source from the pipeline's perspective: same Redis
    stream in, same Redis stream out, same batcher flushes it to Iceberg.

    The runner handles cursor tracking and Redis I/O; the worker only
    owns the transformation logic in process().
    """

    name: ClassVar[str]
    input_stream: ClassVar[str]
    output_stream: ClassVar[str]
    input_schema: ClassVar[type[BaseRecord]]
    output_schema: ClassVar[type[BaseRecord]]

    def process(self, record: BaseRecord) -> list[BaseRecord]: ...
