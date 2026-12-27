"""When may the gap report be published? Hand-written phase files and results, no Kafka."""

from copy import deepcopy

import pytest

from data_access.availability import (
    build_closing_receipt, build_late_record, report_sources, result_id)

RANGE = {"start": "2026-01-15T10:00:00Z", "end": "2026-01-15T10:05:00Z"}
MINUTE = ("2026-01-15T10:00:00.000Z", "2026-01-15T10:01:00.000Z")
FIVE = ("2026-01-15T10:00:00.000Z", "2026-01-15T10:05:00.000Z")
B_KEYS = [["metrics_1m", *MINUTE, 5], ["metrics_1m", *MINUTE, 7], ["alerts_1m", *MINUTE, 5]]
C_KEYS = [*B_KEYS, ["metrics_5m", *FIVE, 5], ["metrics_5m", *FIVE, 7]]


def phase(name, second, source_next_offset, keys):
    return {"run_id": "run-1", "phase": name, "observed_at": f"2026-12-27T09:00:{second:02}Z",
            "source_next_offset": source_next_offset, "observed_keys": keys}


def results(keys):
    return [{"run_id": "run-1", "result_type": result_type,
             "evidence_id": result_id("run-1", result_type, start, product_id)}
            for result_type, start, _, product_id in keys]


def late(offset, event_id, kind, product_id, amount_cents, rating):
    return build_late_record("run-1", topic="run-1-source", partition=0, offset=offset,
                             observed_at="2026-12-27T09:00:20Z", event={
        "event_id": event_id, "kind": kind, "event_time": "2026-01-15 10:00:25.000",
        "product_id": product_id, "amount_cents": amount_cents, "rating": rating, "text": None})


@pytest.fixture
def complete():
    phases = {"A": phase("A", 0, 15, []), "B": phase("B", 10, 16, B_KEYS),
              "LATE": phase("LATE", 30, 18, B_KEYS), "C": phase("C", 40, 25, C_KEYS)}
    return {"rows": results(C_KEYS), "run_id": "run-1", **RANGE, "phases": phases,
            "source_evidence": [build_closing_receipt("run-1", phases["B"]),
                                late(16, "s016", "review", 5, None, 1),
                                late(17, "s017", "order", 7, 1000, None)]}


def test_complete_run_cites_totals_receipt_and_both_late_events(complete):
    sources = report_sources(**complete)
    metrics = [r["evidence_id"] for r in complete["rows"] if r["result_type"] != "alerts_1m"]
    assert sorted(sources[:4]) == sorted(metrics)
    assert sources[4:] == ["observation/run-1/B", "source/run-1-source/0/16", "source/run-1-source/0/17"]


@pytest.mark.parametrize("last", ["A", "B", "LATE"])
def test_no_report_before_phase_c(complete, last):
    names = list(complete["phases"])
    complete["phases"] = {n: complete["phases"][n] for n in names[:names.index(last) + 1]}
    assert report_sources(**complete) is None


@pytest.mark.parametrize("missing", range(len(C_KEYS)))
def test_no_report_while_one_result_is_missing(complete, missing):
    del complete["rows"][missing]
    assert report_sources(**complete) is None


@pytest.mark.parametrize("missing", range(3))
def test_no_report_without_the_receipt_or_a_late_event(complete, missing):
    restored = deepcopy(complete)
    del complete["source_evidence"][missing]
    assert report_sources(**complete) is None
    assert report_sources(**restored) is not None


def test_one_minute_question_has_nothing_to_compare(complete):
    complete["end"] = "2026-01-15T10:01:00Z"
    assert report_sources(**complete) is None


@pytest.mark.parametrize("part", ["rows", "source_evidence"])
def test_evidence_from_another_run_is_rejected(complete, part):
    complete[part][0]["run_id"] = "run-2"
    with pytest.raises(ValueError, match="run-2"):
        report_sources(**complete)


def test_receipt_must_come_before_the_late_events(complete):
    complete["source_evidence"][0]["observed_at"] = "2026-12-27T09:00:25Z"
    with pytest.raises(ValueError, match="before the late"):
        report_sources(**complete)


def test_receipt_lists_what_phase_b_saw_and_accepts_only_phase_b(complete):
    receipt = complete["source_evidence"][0]
    assert receipt["ids"] == [r["evidence_id"] for r in results(B_KEYS)]
    assert (receipt["window_start"], receipt["window_end"]) == MINUTE
    with pytest.raises(ValueError, match="phase B"):
        build_closing_receipt("run-1", complete["phases"]["LATE"])


def test_late_event_keeps_its_fields_and_position(complete):
    order = complete["source_evidence"][2]
    assert (order["event_id"], order["amount_cents"], order["rating"], order["offset"]) == ("s017", 1000, None, 17)
    assert order["event_time"] == "2026-01-15T10:00:25.000Z"
