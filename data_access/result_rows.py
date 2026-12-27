"""Check each final Flink result before it is stored."""

from datetime import datetime, timedelta
from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator


def utc_milliseconds(value) -> str:
    """Flink SQL writes '2026-01-15 10:00:00'; ShopIL stores '2026-01-15T10:00:00.000Z'."""
    if not isinstance(value, str):
        raise ValueError("timestamp must be text")
    moment = datetime.fromisoformat(value)
    if moment.utcoffset():
        raise ValueError("timestamp must be UTC")
    if moment.microsecond % 1000:
        raise ValueError("timestamp must have millisecond precision")
    return moment.replace(tzinfo=None).isoformat(timespec="milliseconds") + "Z"


Timestamp = Annotated[str, BeforeValidator(utc_milliseconds)]
Count = Annotated[int, Field(ge=0)]


class Metrics(BaseModel):
    # A missing, extra or wrongly typed field is a defect in our own SQL, so it is never repaired.
    model_config = ConfigDict(strict=True, extra="forbid", allow_inf_nan=False)

    window_start: Timestamp
    window_end: Timestamp
    window_size_seconds: Literal[60]
    product_id: Annotated[int, Field(ge=1)]
    order_count: Count
    order_amount_cents: Count
    review_count: Count
    negative_review_count: Count
    avg_rating: Annotated[float, Field(ge=1, le=5)] | None
    negative_review_pct: Annotated[float, Field(ge=0, le=100)] | None

    @model_validator(mode="after")
    def consistent(self):
        start, end = (datetime.fromisoformat(t) for t in (self.window_start, self.window_end))
        if end - start != timedelta(seconds=self.window_size_seconds):
            raise ValueError("window bounds do not match window_size_seconds")
        # No reviews means no rating. Zero would claim a very bad one.
        no_reviews = self.review_count == 0
        if (self.avg_rating is None) != no_reviews or (self.negative_review_pct is None) != no_reviews:
            raise ValueError("review measures must be null exactly when there are no reviews")
        return self


class FiveMinuteMetrics(Metrics):
    window_size_seconds: Literal[300]


class TopSeller(Metrics):
    rank: Literal[1, 2]


class Alert(Metrics):
    alert_type: Literal["negative_reviews"]
    negative_review_threshold: Literal[3]


RESULT_TYPES = {"metrics_1m": Metrics, "metrics_5m": FiveMinuteMetrics,
                "top2_1m": TopSeller, "alerts_1m": Alert}


def parse_result(topics: dict[str, str], topic: str, value: bytes) -> tuple[str, dict]:
    """Return the result type and checked row; topics maps each result type to its topic."""
    for result_type, name in topics.items():
        if name == topic:
            return result_type, RESULT_TYPES[result_type].model_validate_json(value).model_dump()
    raise ValueError(f"Unknown result topic: {topic}")
