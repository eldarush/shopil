import json
from pathlib import Path

from shopil_crew.app import build, render
from shopil_crew.evidence import Snapshot, facts
from shopil_crew.policy import plan_for
from shopil_crew.ui_adapter import View


def preview(number, status="approved"):
    snap = Snapshot(
        (Path(__file__).parent / "fixtures" / f"synthetic-{number}.json").read_bytes()
    )
    rows = [{"family": f, **r} for f, r in facts(snap.data)]
    plan = plan_for(snap.data, rows, [(5, "high", "review")])
    return View(
        status, snap, plan if status == "approved" else None, "private diagnostics"
    )


def test_screen():
    first = render(preview(1))
    second = render(preview(2))
    assert first.count("<figure>") == 1 and second.count("<figure>") == 2
    assert "10:00–10:05" in second and "10:00–10:01" in second
    assert "725" in first and "850" in second and "9.90" in second
    assert "no_final_result" in first and "לא זמין" in first and "metrics_1m-6" in first
    assert "private diagnostics" not in second and 'dir="rtl"' in second
    for status in ("error", "rejected"):
        page = render(preview(1, status))
        assert "אין המלצה מאושרת" in page and "בדקו את הביקורות" not in page
    assert build(None, None)


def test_escape(data):
    data["question"] = "<script>bad()</script>"
    page = render(View("error", Snapshot(json.dumps(data).encode())))
    assert "<script>" not in page


if __name__ == "__main__":
    # Test-only browser rehearsal with the same page. No switch in the release CLI.
    import shopil_crew.app as ui

    def example(session, manifest, warehouse, q, a, b):
        return preview(
            1 if q == "1" else 2, q if q in ("rejected", "error") else "approved"
        )

    ui.ask = example
    ui.build(None, None).launch(
        server_name="127.0.0.1", server_port=58744, inbrowser=False, share=False
    )


def test_rejected_drafts_are_review_only(tmp_path):
    from shopil_crew.app import review_details

    view = preview(1, "rejected")
    snap = view.snapshot
    sid = snap.data["snapshot_id"]
    folder = tmp_path / "agents" / sid
    folder.mkdir(parents=True)
    trace = {
        "digest": snap.digest,
        "snapshot_id": sid,
        "terminal": {"status": "rejected", "plan": None},
        "attempts": [{"draft": "private draft", "feedback": "revise"}],
    }
    (folder / "review.json").write_text(json.dumps(trace))
    (folder / "unrelated.json").write_text(
        json.dumps({**trace, "digest": "other", "attempts": [{"draft": "foreign"}]})
    )
    details = review_details(tmp_path / "manifest.json", view)
    assert "private draft" in details and "foreign" not in details
    assert "private draft" not in render(view)
