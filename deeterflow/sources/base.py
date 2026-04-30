from collections.abc import AsyncIterator
from typing import ClassVar, Protocol, runtime_checkable

from deeterflow.schemas.base import BaseRecord


@runtime_checkable
class Source(Protocol):
    """Contract every ingestion source implements.

    A Source produces records of a single typed schema and writes them
    to a single named Redis stream. Sources are stateless from the
    pipeline's perspective; durability lives in Redis + S3.
    """

    name: ClassVar[str]
    output_stream: ClassVar[str]
    schema: ClassVar[type[BaseRecord]]

    def stream(self) -> AsyncIterator[BaseRecord]: ...
