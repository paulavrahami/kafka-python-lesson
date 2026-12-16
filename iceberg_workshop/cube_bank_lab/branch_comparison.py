"""Operator-only balance comparison through two separately authorized MCP reads.

This is a notebook display helper, not a new MCP tool or a global bank role.
Importing it performs no I/O. Offline previews are always labelled synthetic;
a failed live request never falls back to fixture data or zero balances.
"""
from __future__ import annotations

import html
import re
from decimal import Decimal, InvalidOperation, ROUND_CEILING, localcontext

from .data import CURRENCY, SNAPSHOT_DATE, expected_metrics

MANAGER_BRANCHES = (("manager_101", "101"), ("manager_202", "202"))
LIVE_STATUS = "LIVE_MCP_BRANCH_COMPARISON"
OFFLINE_STATUS = "OFFLINE_SYNTHETIC_PREVIEW"
PRODUCT = "Customer360"
MEASURES = ("Customer360.total_deposits", "Customer360.total_loans")
DIMENSIONS = ("Customer360.branch_id", "Customer360.snapshot_date", "Customer360.currency")


def branch_balance_query():
    """One financial snapshot/currency; branch scope comes only from the JWT."""
    return {
        "measures": list(MEASURES),
        "dimensions": list(DIMENSIONS),
        "filters": [
            {"member": "Customer360.snapshot_date", "operator": "equals", "values": [SNAPSHOT_DATE]},
            {"member": "Customer360.currency", "operator": "equals", "values": [CURRENCY]},
        ],
        # A valid branch returns one group. At limit=1 that would be marked
        # potentially truncated by query_metrics; limit=2 lets us reject it.
        "limit": 2,
    }


def _balance(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError("A chart balance must be a decimal number, not null or a boolean.")
    text = str(value)
    if len(text) > 128:
        raise ValueError("A chart balance exceeded the bounded demo representation.")
    try:
        amount = Decimal(text)
    except InvalidOperation:
        raise ValueError("A chart balance is not a valid decimal number.") from None
    if not amount.is_finite() or amount < 0:
        raise ValueError("A chart balance must be finite and nonnegative.")
    # Source balances are DECIMAL(18, 2). Keep cents exactly, and bound the
    # display representation instead of accepting an unrenderable exponent.
    if len(amount.as_tuple().digits) > 32 or (amount and abs(amount.adjusted()) > 24):
        raise ValueError("A chart balance exceeded the bounded demo numeric range.")
    with localcontext() as context:
        context.prec = 40
        cents = amount.quantize(Decimal("0.01"))
    if cents != amount:
        raise ValueError("Financial balances must be exact to cents; no rounding is performed.")
    return cents


def _same_snapshot(value):
    # Cube may serialize a DATE dimension as midnight without a timezone.
    return isinstance(value, str) and re.fullmatch(
        re.escape(SNAPSHOT_DATE) + r"(?:T00:00:00(?:\.0{1,6})?(?:Z|\+00:00)?)?", value
    ) is not None


def validate_branch_result(result, *, branch_id, principal):
    """Accept exactly one complete, authorized financial group; otherwise stop."""
    if (principal, branch_id) not in MANAGER_BRANCHES:
        raise ValueError("The chart requires the two declared branch-manager sessions.")
    if (not isinstance(result, dict) or result.get("status") != "LIVE_CUBE_QUERY"
            or result.get("product") != PRODUCT or result.get("query") != branch_balance_query()):
        raise ValueError("The chart requires a successful response to its exact semantic query.")
    rows = result.get("data")
    if (type(result.get("returned_rows")) is not int or result["returned_rows"] != 1
            or result.get("limit_reached") is not False
            or not isinstance(rows, list) or len(rows) != 1):
        raise ValueError("The branch comparison requires one complete row per manager; empty or truncated results are rejected.")
    row = rows[0]
    if not isinstance(row, dict) or set(row) != set(MEASURES + DIMENSIONS):
        raise ValueError("The branch comparison returned unexpected or missing columns.")
    if row["Customer360.branch_id"] != branch_id:
        raise ValueError("The returned branch does not match the authenticated manager; no comparison was produced.")
    if not _same_snapshot(row["Customer360.snapshot_date"]) or row["Customer360.currency"] != CURRENCY:
        raise ValueError("The branch comparison returned a different snapshot date or currency.")
    return {
        "branch_id": branch_id,
        "snapshot_date": SNAPSHOT_DATE,
        "currency": CURRENCY,
        "total_deposits": str(_balance(row[MEASURES[0]])),
        "total_loans": str(_balance(row[MEASURES[1]])),
        "source_identity": principal,
    }


def collect_branch_comparison(mcp_call):
    """Use the notebook's mcp_call, which issues lab.client_for(username) each time.

    The notebook operator has both demo sessions. Each individual request still
    returns only its manager's branch. This does not change Gradio permissions.
    """
    rows = []
    for principal, branch_id in MANAGER_BRANCHES:
        result = mcp_call("query_metrics", {"product": PRODUCT, "query": branch_balance_query()}, principal)
        rows.append(validate_branch_result(result, branch_id=branch_id, principal=principal))
    return {"status": LIVE_STATUS, "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY, "rows": rows}


def offline_branch_comparison():
    """Explicit fixture preview; never called as a recovery path for live errors."""
    rows = []
    for _, branch_id in MANAGER_BRANCHES:
        metrics = expected_metrics(branch_id)[PRODUCT]
        rows.append({
            "branch_id": branch_id, "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY,
            "total_deposits": str(_balance(metrics["total_deposits"])),
            "total_loans": str(_balance(metrics["total_loans"])),
            "source_identity": "synthetic_fixture",
        })
    return {"status": OFFLINE_STATUS, "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY, "rows": rows}


def comparison_table_rows(comparison):
    """Readable notebook evidence table; source and identity remain explicit."""
    rows = _validated_comparison(comparison)
    return [{"סניף": row["branch_id"], "פיקדונות — ILS": row["total_deposits"],
             "הלוואות — ILS": row["total_loans"], "תאריך חתך": SNAPSHOT_DATE,
             "מקור": comparison["status"], "זהות המקור": row["source_identity"]}
            for row in rows]


def _validated_comparison(comparison):
    if (not isinstance(comparison, dict) or comparison.get("status") not in {LIVE_STATUS, OFFLINE_STATUS}
            or comparison.get("snapshot_date") != SNAPSHOT_DATE or comparison.get("currency") != CURRENCY):
        raise ValueError("The chart needs an explicitly labelled, consistent comparison report.")
    rows = comparison.get("rows")
    if not isinstance(rows, list) or len(rows) != 2:
        raise ValueError("The chart requires both branches; partial comparisons are not displayed.")
    fields = {"branch_id", "snapshot_date", "currency", "total_deposits", "total_loans", "source_identity"}
    for row, (principal, branch_id) in zip(rows, MANAGER_BRANCHES):
        expected_identity = principal if comparison["status"] == LIVE_STATUS else "synthetic_fixture"
        if (not isinstance(row, dict) or set(row) != fields or row["branch_id"] != branch_id
                or row["snapshot_date"] != SNAPSHOT_DATE or row["currency"] != CURRENCY
                or row["source_identity"] != expected_identity):
            raise ValueError("The chart rows do not match their declared branch, snapshot, currency and source.")
        _balance(row["total_deposits"])
        _balance(row["total_loans"])
    return rows


def branch_comparison_svg(comparison):
    """Self-contained grouped bars with a zero baseline; no plotting dependency."""
    rows = _validated_comparison(comparison)
    amounts = [[_balance(row[key]) for key in ("total_deposits", "total_loans")] for row in rows]
    peak = max(value for pair in amounts for value in pair)
    if peak == 0:
        step = Decimal("1")
    else:
        raw_step = peak / 4
        magnitude = Decimal(10) ** raw_step.adjusted()
        scaled = raw_step / magnitude
        step = next(Decimal(v) for v in ("1", "2", "2.5", "5", "10") if scaled <= Decimal(v)) * magnitude
    ticks = max(1, int((peak / step).to_integral_value(rounding=ROUND_CEILING)))
    top = step * ticks
    width, height, left, right, plot_top, bottom = 960, 630, 112, 912, 185, 505
    plot_height = bottom - plot_top
    source = ("הרצה חיה דרך שתי זהויות מנהל מאומתות" if comparison["status"] == LIVE_STATUS
              else "תצוגה סינתטית בלבד — ללא קריאת שירותים או בדיקת הרשאות")
    badge = "LIVE · MCP" if comparison["status"] == LIVE_STATUS else "OFFLINE · SYNTHETIC PREVIEW"
    source_color = "#126355" if comparison["status"] == LIVE_STATUS else "#875000"
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
             f'viewBox="0 0 {width} {height}" role="img" aria-labelledby="chart-title chart-desc">',
             '<title id="chart-title">יתרות פיקדונות והלוואות לפי סניף</title>',
             '<desc id="chart-desc">' + html.escape(source + ". " + "; ".join(
                 f'סניף {row["branch_id"]}: פיקדונות {row["total_deposits"]}, הלוואות {row["total_loans"]} שקלים'
                 for row in rows)) + '</desc>',
             '<rect width="960" height="630" rx="16" fill="#f6f8fc"/>',
             '<style>text{font-family:Arial,"DejaVu Sans",sans-serif;fill:#15263d}</style>']

    def text(x, y, value, size=18, *, rtl=False, anchor="middle", fill=None, weight=None):
        attrs = (f' x="{x}" y="{y}" font-size="{size}" text-anchor="{anchor}"'
                 + (' direction="rtl" unicode-bidi="embed"' if rtl else ' direction="ltr"')
                 + (f' style="fill:{fill}"' if fill else '')
                 + (f' font-weight="{weight}"' if weight else ''))
        parts.append('<text' + attrs + '>' + html.escape(str(value)) + '</text>')

    text(480, 40, "יתרות פיקדונות והלוואות לפי סניף", 29, rtl=True, weight="700")
    text(480, 72, "תאריך חתך: 15.12.2026  |  יחידה: שקלים", 19, rtl=True)
    text(480, 101, badge, 17, fill=source_color, weight="700")
    text(480, 128, source, 17, rtl=True, fill=source_color)
    text(62, 169, "ILS", 17, weight="700")
    colors = ("#167d9a", "#7452ac")
    for x, label, color in ((460, "פיקדונות", colors[0]), (620, "הלוואות", colors[1])):
        parts.append(f'<rect x="{x - 71}" y="148" width="18" height="18" rx="3" fill="{color}"/>')
        text(x, 163, label, 18, rtl=True)
    for tick in range(ticks + 1):
        value = step * tick
        y = bottom - float(value / top) * plot_height
        parts.append(f'<line x1="{left}" y1="{y:.2f}" x2="{right}" y2="{y:.2f}" '
                     f'stroke="{"#7a8797" if tick == 0 else "#dbe2eb"}" stroke-width="{2 if tick == 0 else 1}"/>')
        label = f"{value:,.0f}" if value == value.to_integral_value() else f"{value:,.2f}"
        text(left - 14, y + 6, label, 16, anchor="end")
    for center, row, pair in zip((325, 705), rows, amounts):
        for x, value, color in zip((center - 107, center + 17), pair, colors):
            bar_height = float(value / top) * plot_height
            y = bottom - bar_height
            parts.append(f'<rect x="{x}" y="{y:.2f}" width="90" height="{bar_height:.2f}" fill="{color}"/>')
            label = f"{value:,.0f}" if value == value.to_integral_value() else f"{value:,.2f}"
            text(x + 45, y - 12, label, 21, weight="700")
        text(center, 543, "סניף " + row["branch_id"], 23, rtl=True, weight="700")
    text(480, 584, "השוואת הוראה במחברת: כל קריאה רואה רק את הסניף של הזהות שלה.", 17, rtl=True)
    text(480, 611, "בממשק הצ׳אט מנהל הסניף ממשיך לראות רק את הסניף שלו.", 17, rtl=True)
    parts.append('</svg>')
    return "\n".join(parts)
