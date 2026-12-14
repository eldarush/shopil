"""Strict task contracts. A null observation is different from zero."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Hebrew = Annotated[Text, Field(pattern="[א-ת]")]
IdList = Annotated[list[Text], Field(min_length=1)]
Product = Annotated[int, Field(gt=0)]


class Record(BaseModel):
    model_config = ConfigDict(
        strict=True, extra="forbid", frozen=True, allow_inf_nan=False
    )


class Finding(Record):
    product_id: Product | None
    source: Text
    window: Text
    metric: Text
    value: int | float | str | None
    unit: Text
    evidence_ids: IdList


class AnalystReport(Record):
    snapshot_id: Text
    findings: list[Finding] = Field(min_length=1)
    limitations: list[Text] = Field(min_length=1)


class Recommendation(Record):
    product_id: Product
    priority: Literal["high", "monitor"]
    action: Hebrew
    rationale: Hebrew
    evidence_ids: IdList
    missing_information: Hebrew


class DecisionPlan(Record):
    snapshot_id: Text
    summary: Hebrew
    recommendations: list[Recommendation] = Field(max_length=3)


class Evaluation(Record):
    feedback: Text
    is_acceptable: bool
