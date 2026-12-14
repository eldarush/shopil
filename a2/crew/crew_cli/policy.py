"""Business choices are made by agents. All numbers are rendered from cited SQL values."""

import re
from decimal import Decimal

from .checks import scoped
from .evidence import utc
from .models import DecisionPlan, Recommendation

ACTIONS = {
    "review": "בדקו את הביקורות השליליות ופנו לצוות השירות לבירור.",
    "service": "השוו את פניות השירות לביקורות לפני קבלת החלטה.",
    "watch": "עקבו אחר הביקורות בחלון הסגור הבא.",
    "wait": "בדקו שוב לאחר קליטת התוצאות הסופיות.",
}
MISSING = "אין נתונים על מלאי, עלויות או סיבת תלונה. מצב התשלום בזרם אינו ידוע."


def ils(cents):
    return f"{Decimal(cents) / 100:.2f}"


def scope(data, records):
    return [r for r in records if r["family"] == "products" or scoped(r, data)]


def choices(data, records):
    rows = scope(data, records)
    alerts = {
        r["product_id"]
        for r in rows
        if r["family"] == "alerts_1m" and r["negative_review_count"] >= 3
    }
    products = {
        r["product_id"]
        for r in rows
        if r["family"] in ("metrics_1m", "metrics_5m", "availability")
        and r.get("product_id")
    }
    asked = {
        int(p)
        for p in re.findall(
            r"(?:מוצר|product)\s*#?\s*(\d+)", data["question"], re.IGNORECASE
        )
    }
    targets = asked if asked else (alerts or products)
    return {
        p: ("high" if p in alerts else "monitor")
        for p in sorted(products & targets, key=lambda p: (p not in alerts, p))[:3]
    }


def bounds(row):
    start = utc(row["window_start"]).isoformat().replace("+00:00", "Z")
    end = utc(row["window_end"]).isoformat().replace("+00:00", "Z")
    return f"מ־{start} (כולל) עד {end} (לא כולל)"


def explain_gap(rows, refs):
    report = next((r for r in rows if r["family"] == "reconciliation"), None)
    if not report:
        return ""
    late = [
        r
        for r in rows
        if r["family"] == "source_evidence"
        and r.get("event_id")
        and r["evidence_id"] in report["source_ids"]
    ]
    if report["delta_cents"] == 0:
        if report["minute_cents"] != report["five_minute_cents"]:
            raise ValueError("inconsistent zero delta")
        refs.append(report["evidence_id"])
        return f" בכלל החנות {bounds(report)} דוח SQL מראה סכומים זהים של {report['minute_cents']} אגורות בכל קנה מידה. אין לחבר ביניהם."
    if not any(r["kind"] == "order" for r in late) or not any(
        r["family"] == "source_evidence"
        and not r.get("event_id")
        and r["evidence_id"] in report["source_ids"]
        for r in rows
    ):
        raise ValueError("missing source or B proof")
    refs.extend(
        [
            report["evidence_id"],
            *[
                r["evidence_id"]
                for r in rows
                if r["family"] == "source_evidence"
                and r["evidence_id"] in report["source_ids"]
            ],
        ]
    )
    details = " וגם ".join(
        f"{r['event_id']} ("
        + (
            f"הזמנה של {r['amount_cents']} אגורות"
            if r["kind"] == "order"
            else "ביקורת ללא סכום"
        )
        + ")"
        for r in late
    )
    return (
        f" בכלל החנות {bounds(report)}, בדקות הסגורות {report['minute_cents']} אגורות, בחמש דקות {report['five_minute_cents']} אגורות. "
        f"לפי דוח SQL ההפרש הוא {report['delta_cents']} אגורות. אחרי סגירת הדקה בשלב B ולפני סגירת חמש הדקות התקבלו {details}. "
        "רק הזמנה תורמת להפרש הכספי. אין לחבר חלונות חופפים."
    )


def render(data, records, product, priority, action):
    rows = scope(data, records)
    if choices(data, records).get(product) != priority:
        raise ValueError(
            "check product and priority against the in-range closed minute alert"
        )
    high = priority == "high"
    if action not in (("review", "service") if high else ("watch", "wait")):
        raise ValueError("action does not match priority")
    own = [r for r in rows if r.get("product_id") == product]
    minutes = sorted(
        (r for r in own if r["family"] == "metrics_1m"),
        key=lambda r: utc(r["window_start"]),
    )
    alerts = [
        r for r in own if r["family"] == "alerts_1m" and r["negative_review_count"] >= 3
    ]
    refs = []
    parts = []
    if alerts:
        alert = min(alerts, key=lambda r: utc(r["window_start"]))
        minutes = [
            r for r in minutes if utc(r["window_start"]) == utc(alert["window_start"])
        ]
        if not minutes or any(
            alert[k] != minutes[0][k]
            for k in ("review_count", "negative_review_count", "order_amount_cents")
        ):
            raise ValueError("missing or inconsistent minute behind alert")
        refs.append(alert["evidence_id"])
        parts.append("עדיפות גבוהה בגלל התראה בדקה סגורה בטווח השאלה.")
    else:
        parts.append("לא נצפתה התראה מזכה בטווח. מומלץ מעקב כדי לזהות שינוי.")
    review_question = (
        bool(re.search("ביקור|דירוג ביקורות|reviews?", data["question"], re.IGNORECASE))
        and not high
    )
    if minutes:
        m = minutes[0]
        refs.append(m["evidence_id"])
        if review_question:
            parts.append(f"ביקורות בדקה {bounds(m)}.")
        else:
            parts.append(
                f"בדקה {bounds(m)} נרשמו {m['order_amount_cents']} אגורות (₪{ils(m['order_amount_cents'])})."
            )
        if m["review_count"]:
            parts.append(
                f"{m['negative_review_count']} ביקורות שליליות מתוך {m['review_count']}."
            )
        elif all(r["review_count"] == 0 for r in minutes):
            refs.extend(r["evidence_id"] for r in minutes)
            parts.append(
                "אין ביקורות בזרם בדקות שנצפו. אין דירוג זמין ואין להסיק שביעות רצון."
            )
        ranks = [
            r
            for r in rows
            if r["family"] == "top2_1m"
            and utc(r["window_start"]) == utc(m["window_start"])
        ]
        rank = next((r for r in ranks if r["product_id"] == product), None)
        if rank and not review_question:
            refs.append(rank["evidence_id"])
            parts.append(f"מקום {rank['rank']} בדירוג ההזמנות.")
            for peer in ranks:
                if (
                    peer["product_id"] != product
                    and peer["order_amount_cents"] == rank["order_amount_cents"]
                ):
                    refs.append(peer["evidence_id"])
                    parts.append(
                        f"שוויון בסכום עם מוצר {peer['product_id']}. מזהה מוצר נמוך קודם."
                    )
    else:
        missing = [
            r
            for r in own
            if r["family"] == "availability" and r["status"] == "no_final_result"
        ]
        refs.extend(r["evidence_id"] for r in missing)
        parts.append(
            "אין תוצאה סופית לדקה. סכום ההזמנות ומספרן עדיין אינם ידועים. אין להסיק מה היקף הפעילות עד לסגירה."
        )
    for r in own:
        if r["family"] == "metrics_5m":
            refs.append(r["evidence_id"])
            amount = "" if review_question else f"{r['order_amount_cents']} אגורות, "
            parts.append(
                f"בחמש דקות {bounds(r)} בנפרד נצפו {amount}{r['negative_review_count']} ביקורות שליליות מתוך {r['review_count']}."
            )
        if r["family"] == "products" and minutes and not review_question:
            refs.append(r["evidence_id"])
            paid = r.get("revenue", r.get("paid_revenue"))
            if paid is not None:
                parts.append(f"בנפרד, הכנסה היסטורית ששולמה {paid} ש״ח.")
    if minutes and not any(r["family"] == "metrics_5m" for r in own):
        parts.append("אין תוצאת חמש דקות סופית בטווח.")
    gap = explain_gap(rows, refs) if not review_question else ""
    return Recommendation(
        product_id=product,
        priority=priority,
        action=ACTIONS[action],
        rationale=" ".join(parts) + gap,
        evidence_ids=list(dict.fromkeys(refs)),
        missing_information=MISSING,
    )


def plan_for(data, records, decisions):
    recs = [render(data, records, *decision) for decision in decisions]
    if [r.product_id for r in recs] != list(choices(data, records)):
        raise ValueError("missing or duplicate target")
    summary = (
        "נדרשת בדיקה בעדיפות גבוהה."
        if any(r.priority == "high" for r in recs)
        else "מומלץ להמשיך במעקב."
    )
    if not recs:
        summary = "אין ראיות מספיקות בטווח המבוקש. אין להסיק אפס מכירות או דירוג."
    return DecisionPlan(
        snapshot_id=data["snapshot_id"], summary=summary, recommendations=recs
    )


def verify_plan(data, records, plan):
    reverse = {v: k for k, v in ACTIONS.items()}
    expected = plan_for(
        data,
        records,
        [
            (r.product_id, r.priority, reverse.get(r.action))
            for r in plan.recommendations
        ],
    )
    if plan != expected:
        raise ValueError(
            "verify citations, units and scope against source: "
            + expected.model_dump_json()
        )
