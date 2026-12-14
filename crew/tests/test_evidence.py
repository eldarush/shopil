import json
from pathlib import Path

import pytest

from shopil_crew.evidence import Snapshot, bind


def test_bound_tools(tmp_path, snap):
    latest = tmp_path / "latest"
    latest.write_bytes(snap.raw)
    log = []
    evidence, history = bind(Snapshot(latest.read_bytes()), "Analyst", 1, log)
    other = Snapshot(
        (Path(__file__).parent / "fixtures" / "synthetic-2.json").read_bytes()
    )
    latest.write_bytes(other.raw)
    sid = snap.data["snapshot_id"]
    assert evidence.run(snapshot_id=sid, result_type="reconciliation")["records"] == []
    assert (
        bind(other, "Critic", 1, [])[0].run(
            snapshot_id="synthetic-2", result_type="reconciliation"
        )["records"][0]["delta_cents"]
        == 125
    )
    assert (
        evidence.run(snapshot_id=sid, product_id=6, result_type="metrics_1m")[
            "records"
        ][0]["order_amount_cents"]
        == 725
    )
    assert (
        history.run(snapshot_id=sid, product_ids=[6])["records"][0]["revenue"] == "9.90"
    )
    assert (
        history.run(snapshot_id=sid, product_ids=[99])["state"] == "no_matching_record"
    )
    assert [r["returned_ids"] for r in log] == [[], ["metrics_1m-6"], ["h6"], []]
    assert all(r["digest"] == snap.digest for r in log)
    print(json.dumps(log))


@pytest.mark.parametrize(
    "params",
    [
        {"snapshot_id": "synthetic-2"},
        {"product_id": "1 OR 1"},
        {"result_type": "SELECT *"},
        {"sql": "select"},
        {"evidence_ids": ["metrics_1m-5", "bad"]},
    ],
)
def test_invalid(snap, params):
    with pytest.raises(ValueError):
        bind(snap, "Critic", 2, [])[0].run(**{"snapshot_id": "synthetic-1", **params})


def test_unique(data):
    data["rows"].append(data["rows"][0])
    with pytest.raises(ValueError, match="duplicate"):
        Snapshot(json.dumps(data).encode())


def test_nested_results_cannot_mutate_later_reads(snap):
    evidence, history = bind(snap, "Analyst", 1, [])
    params = {"snapshot_id": "synthetic-1", "evidence_ids": ["metrics_1m-5"]}
    evidence.run(**params)["records"][0]["units"]["order_amount_cents"] = "ILS"
    assert (
        evidence.run(**params)["records"][0]["units"]["order_amount_cents"] == "agorot"
    )
    history.run(snapshot_id="synthetic-1", product_ids=[5])["records"][0][
        "units"
    ].clear()
    assert (
        history.run(snapshot_id="synthetic-1", product_ids=[5])["records"][0]["units"][
            "revenue"
        ]
        == "ILS"
    )
