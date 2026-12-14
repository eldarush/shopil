"""Hebrew Gradio page. HTML is generated exclusively from escaped text."""

import json
import re
from html import escape

import gradio as gr

from shopil_crew.ui_adapter import Session, ask

from .checks import scoped


def rtl_text(text):
    return re.sub(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|\+00:00)|\d\d:\d\d–\d\d:\d\d",
        r'<bdi dir="ltr" style="white-space:nowrap">\g<0></bdi>',
        safe(text),
    )


def safe(x):
    return escape(str(x)) if x is not None else "לא זמין"


def table(rows, fields):
    if not rows:
        return "<p>אין תוצאה סופית · no_final_result</p>"
    header = "".join(f"<th>{label}</th>" for label in fields.values())
    body = "".join(
        "<tr>" + "".join(f"<td>{safe(r.get(k))}</td>" for k in fields) + "</tr>"
        for r in rows
    )
    return f'<div style="overflow-x:auto;max-width:100%" tabindex="0"><table style="width:max-content;min-width:100%;table-layout:auto;white-space:nowrap;overflow-wrap:normal;word-break:normal"><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table></div>'


def chart(rows):
    if not rows:
        return ""
    maximum = max(1, max(r["order_amount_cents"] for r in rows))
    bars = []
    for r in rows:
        cents = r["order_amount_cents"]
        label = (
            f"{r['window_start'][11:16]}–{r['window_end'][11:16]} · #{r['product_id']}"
        )
        bars.append(
            f'<div dir="ltr" style="display:grid;grid-template-columns:9em 1fr 5em;align-items:center;gap:.4em;margin:6px 0"><span>{safe(label)}</span><div style="background:#b1bfc633"><div style="background:#087b74;height:12px;width:{100 * cents / maximum:.4f}%"></div></div><b>{cents}</b></div>'
        )
    return (
        "<figure><figcaption>סכומי הזמנות באגורות לפי מוצר וחלון</figcaption>"
        + "".join(bars)
        + "</figure>"
    )


def render(view):
    pieces = [
        '<section dir="rtl" style="overflow-wrap:anywhere;line-height:1.65;text-align:right">'
    ]
    if view.snapshot:
        d = view.snapshot.data
        pieces.extend(
            [
                f"<h2>{safe(d['question'])}</h2>",
                f"<p>טווח UTC · <bdi dir='ltr'><span style='white-space:nowrap'>{safe(d['start'])}</span> ≤ t &lt; <span style='white-space:nowrap'>{safe(d['end'])}</span></bdi></p>",
                f"<p>צילום {safe(d['snapshot_id'])} · <bdi>{safe(d['captured_at'])}</bdi></p>",
            ]
        )
    if view.status == "approved" and view.plan:
        pieces.append(f"<h2>המלצה מאושרת</h2><p>{safe(view.plan.summary)}</p>")
        for rec in view.plan.recommendations:
            level = "עדיפות גבוהה" if rec.priority == "high" else "מעקב"
            pieces.append(
                f'<article style="border-right:4px solid #087b74;padding:0 1em"><h3>מוצר {rec.product_id} · {level}</h3><strong>{safe(rec.action)}</strong><p>{rtl_text(rec.rationale)}</p><p>מגבלות · {safe(rec.missing_information)}</p><small>ראיות · <bdi>{safe(", ".join(rec.evidence_ids))}</bdi></small></article>'
            )
    else:
        pieces.append(
            "<h2>"
            + ("שגיאה · " if view.status == "error" else "")
            + "אין המלצה מאושרת</h2>"
        )
    if view.snapshot:
        rows = [r for r in d["rows"] if scoped(r, d)]
        pieces.append(
            "<p>הסכומים בזרם באגורות ללא מצב תשלום. אין לחבר דקה לחמש דקות. היעדר תוצאה אינו אפס. ההמלצות לבדיקת המנהל בלבד.</p>"
        )
        common = {
            "product_id": "מוצר",
            "window_start": "תחילת חלון UTC",
            "window_end": "סיום",
        }
        for name, title, columns in (
            ("metrics_1m", "דקה", {}),
            ("metrics_5m", "חמש דקות", {}),
            ("top2_1m", "דירוג Top-2", {"rank": "מיקום"}),
            (
                "alerts_1m",
                "התראות",
                {"alert_type": "סוג", "negative_review_threshold": "סף"},
            ),
        ):
            selected = sorted(
                [r for r in rows if r["result_type"] == name],
                key=lambda r: (r["window_start"], r.get("rank", r["product_id"])),
            )
            pieces.append(f"<h3>{title}</h3>")
            if name.startswith("metrics"):
                pieces.append(chart(selected))
            pieces.append(
                table(
                    selected,
                    {
                        **common,
                        **columns,
                        "order_amount_cents": "אגורות",
                        "order_count": "הזמנות",
                        "review_count": "ביקורות",
                        "negative_review_count": "שליליות",
                        "avg_rating": "דירוג ממוצע",
                        "negative_review_pct": "אחוז שליליות",
                        "evidence_id": "ראיה",
                        "source": "מקור",
                    },
                )
            )
        missing = [
            r
            for r in d["availability"]
            if r.get("status") == "no_final_result" and scoped(r, d)
        ]
        if missing:
            pieces.extend(
                [
                    "<h3>ממתינים לתוצאה</h3>",
                    table(
                        missing,
                        {
                            **common,
                            "result_type": "מדד",
                            "status": "מצב",
                            "evidence_id": "ראיה",
                        },
                    ),
                ]
            )
        pieces.extend(
            [
                "<h3>עבר · הזמנות ששולמו בשקלים</h3>",
                table(
                    d["products"],
                    {
                        "product_id": "מוצר",
                        "product_name": "שם",
                        "revenue": "הכנסה בש״ח",
                        "avg_rating": "דירוג היסטורי",
                        "evidence_id": "ראיה",
                        "source": "מקור",
                    },
                ),
            ]
        )
    return "".join(pieces) + "</section>"


def review_details(manifest, view):
    """For the local review accordion only. Never embed drafts in the manager view."""
    snap = view.snapshot
    if not manifest or not snap or view.status == "error":
        return view.diagnostics
    sid = snap.data["snapshot_id"]
    folder = manifest.resolve().parent / "agents" / sid
    if folder.parent != manifest.resolve().parent / "agents":
        return view.diagnostics
    details = [view.diagnostics]
    for path in folder.glob("*.json"):
        try:
            entry = json.loads(path.read_bytes())
        except (OSError, ValueError):
            continue
        if (
            not isinstance(entry, dict)
            or entry.get("digest") != snap.digest
            or entry.get("snapshot_id") != sid
        ):
            continue
        result = entry.get("terminal")
        if (
            not isinstance(result, dict)
            or result.get("status") != view.status
            or result.get("plan") != (view.plan.model_dump() if view.plan else None)
        ):
            continue
        steps = entry.get("attempts", [])
        if not isinstance(steps, list):
            continue
        rejected = steps[:-1] if view.plan else steps
        details.extend(
            {"draft": s.get("draft"), "feedback": s.get("feedback")}
            for s in rejected
            if isinstance(s, dict)
        )
    return json.dumps(details, ensure_ascii=False, indent=2)


def build(manifest, warehouse):
    with gr.Blocks(title="ShopIL", analytics_enabled=False) as app:
        gr.Markdown("# ShopIL · בקרת החנות")
        session = gr.State(Session())
        question = gr.Textbox(
            label="שאלה למנהל",
            rtl=True,
            value="אילו מוצרים דורשים בדיקה בדקה הראשונה ולמה?",
        )
        with gr.Row():
            start = gr.Textbox(label="התחלה כולל · UTC", value="2026-01-15T10:00:00Z")
            end = gr.Textbox(label="סיום ללא · UTC", value="2026-01-15T10:01:00Z")
        send = gr.Button("בדיקה והמלצה", variant="primary")
        page = gr.HTML()
        with gr.Accordion("מקורות וראיות", open=False):
            sources = gr.JSON(label="צילום נתונים")
        with gr.Accordion("בדיקה בלבד · טיוטות ומשוב", open=False):
            debug = gr.Textbox(label="יומן", interactive=False)

        def submit(state, q, a, b):
            yield "<p dir='rtl'>הבדיקה מתבצעת…</p>", None, ""
            view = ask(state, manifest, warehouse, q, a, b)
            if view:
                yield (
                    render(view),
                    view.snapshot.data if view.snapshot else None,
                    review_details(manifest, view),
                )

        send.click(
            submit,
            [session, question, start, end],
            [page, sources, debug],
            concurrency_limit=2,
            trigger_mode="multiple",
        )
    return app.queue()
