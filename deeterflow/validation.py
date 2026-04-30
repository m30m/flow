from collections.abc import Iterator

import orjson
import structlog
from prometheus_client import CollectorRegistry, Counter

from deeterflow.schemas.base import BaseRecord

log = structlog.get_logger(__name__)


def build_invalid_records_counter(
    registry: CollectorRegistry,
) -> Counter:
    """Create a counter for invalid records -- call once at component init."""
    return Counter(
        "deeterflow_invalid_records_total",
        "Records that failed Pydantic validation and were skipped",
        ["component", "stream"],
        registry=registry,
    )


def validate_stream_entries(
    entries: list[tuple[str, dict[str, str]]],
    record_class: type[BaseRecord],
    invalid_counter: Counter | None = None,
    component: str = "unknown",
    stream: str = "",
) -> Iterator[tuple[str, dict[str, str], dict[str, object]]]:
    """Validate Redis stream entries against a Pydantic record class.

    Yields ``(entry_id, fields, raw_dict)`` for each valid entry.
    Invalid entries are logged at warning level (the raw JSON is kept
    short to avoid flooding logs) and skipped.

    If ``invalid_counter`` is provided it is incremented for each invalid
    record.
    """
    for entry_id, fields in entries:
        try:
            raw = orjson.loads(fields["data"])
            record_class.model_validate(raw)
            yield entry_id, fields, raw
        except Exception:
            data = fields.get("data", "")
            raw_str = data if isinstance(data, str) else str(data)
            preview = raw_str[:200] + ("\u2026" if len(raw_str) > 200 else "")
            log.warning(
                "skipping_invalid_record",
                component=component,
                stream=stream,
                entry_id=entry_id,
                data_preview=preview,
            )
            if invalid_counter is not None:
                invalid_counter.labels(component, stream).inc()
