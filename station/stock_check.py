"""Stock check: does the database still match ManaPool's quantities?

ManaPool takes a copy off the listing when it sells, and the station deducts it when the
order's pick sheet is built, so the two differ only by orders waiting for a pick sheet (sold,
not yet deducted). Any other difference is drift: an order shipped without its sheet being
built, a cancelled order whose copy went back on sale, or a quantity changed on one side only.

Reads only: nothing is written to the database or ManaPool. The latest result is saved to
exports/stock_check.json (dev mode: dev/exports), which the TUI header reads. Run it nightly
from cron, after the price snapshot (README, Automation):

    python -m station.stock_check            # check now, print the result, save it
"""

import argparse
import datetime
import json
import os
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from station import audit
from station import manapool_client
from station import mode
from station import pull_list_optimizer

REPORT_PATH = os.path.join(mode.EXPORTS_DIR, "stock_check.json")
STALE_AFTER = datetime.timedelta(hours=36)  # The nightly run missed at least one night


def check() -> Dict[str, Any]:
    """Compares every product's database total with its live ManaPool quantity.

    Returns:
        Dict[str, Any]: 'checked_at', 'products' (compared), 'orders_waiting' and 'cards_waiting'
            (sold, sheet not built yet), 'orders_deducted' (sheet built, not shipped), 'drift'
            (product_id, name, set_code, number, foil, locations, database, manapool, waiting,
            difference = database - manapool - waiting), 'drift_cards', and 'errors' (any error
            means the result is not verified).
    """
    checked_at = datetime.datetime.now()  # station's local clock, like the order ledger
    local: Dict[str, Dict[str, Any]] = {}
    for r in audit.load_rows():
        p = local.setdefault(r["product_id"], {
            "name": r["name"], "set_code": r["set_code"].upper(), "number": r["collector_number"],
            "foil": r["is_foil"], "quantity": 0, "locations": [],
        })
        p["quantity"] += r["quantity"]
        if r["quantity"] > 0:
            p["locations"].append(f"{r['box_label']} {r['section_label']} #{r['index_num']:03d}")
    # The database holds singles only; sealed listings are not compared.
    live = {i["product_id"]: i.get("quantity") or 0
            for i in manapool_client.fetch_seller_inventory() if i.get("product_type", "mtg_single") == "mtg_single"}

    items, errors = manapool_client.fetch_unfulfilled_orders()
    deducted = pull_list_optimizer.picked_orders(it["order_id"] for it in items)
    waiting: Dict[str, int] = defaultdict(int)
    for it in items:
        if it.get("manapool_product_id") and it["order_id"] not in deducted:
            waiting[str(it["manapool_product_id"])] += int(it.get("Qty", 1))

    drift: List[Dict[str, Any]] = []
    for pid in sorted(set(local) | {p for p, q in live.items() if q}):
        p = local.get(pid) or {"name": "(not in the database)", "set_code": "", "number": "", "foil": None,
                               "quantity": 0, "locations": []}
        diff = p["quantity"] - live.get(pid, 0) - waiting.get(pid, 0)
        if diff:
            drift.append({"product_id": pid, "name": p["name"], "set_code": p["set_code"], "number": p["number"],
                          "foil": p["foil"], "locations": p["locations"], "database": p["quantity"],
                          "manapool": live.get(pid, 0), "waiting": waiting.get(pid, 0), "difference": diff})
    drift.sort(key=lambda d: (d["set_code"], d["name"]))
    return {
        "checked_at": checked_at.isoformat(timespec="seconds"),
        "products": len(local),
        "orders_waiting": len({it["order_id"] for it in items if it["order_id"] not in deducted}),
        "cards_waiting": sum(waiting.values()),
        "orders_deducted": len(deducted),
        "drift": drift,
        "drift_cards": sum(abs(d["difference"]) for d in drift),
        "errors": errors,
    }


def save(report: Dict[str, Any], path: str = REPORT_PATH) -> str:
    """Writes the report as the latest stock check; returns its path."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=1)
    return path


def load_latest(path: str = REPORT_PATH) -> Optional[Dict[str, Any]]:
    """The last saved report, or None if there is none (or it cannot be read)."""
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def header_line(report: Optional[Dict[str, Any]], now: Optional[datetime.datetime] = None) -> Tuple[str, str]:
    """One-line status for the TUI header: (text, level), level 'ok', 'warn' or 'alert'."""
    if report is None:
        return "Stock check: never run (python -m station.stock_check; nightly from cron)", "warn"
    at = datetime.datetime.fromisoformat(report["checked_at"])
    when = f"{at:%m-%d %H:%M}"
    if report["errors"]:
        return f"Stock check {when} incomplete: {report['errors'][0]}", "alert"
    if report["drift"]:
        return (f"Stock check {when}: {len(report['drift'])} products ({report['drift_cards']} cards) differ from "
                f"ManaPool; see [7] Diagnostics", "alert")
    if (now or datetime.datetime.now()) - at > STALE_AFTER:
        return f"Stock check last ran {when}: is the nightly cron running?", "warn"
    waiting = f"; {report['orders_waiting']} orders waiting for a pick sheet" if report["orders_waiting"] else ""
    return f"Stock check {when}: database matches ManaPool{waiting}", "ok"


def summary_lines(report: Dict[str, Any], limit: int = 30) -> List[str]:
    """Readable result: totals, then the drifted products (database higher = a sale not deducted)."""
    lines = [f"Stock check {report['checked_at']}: {report['products']:,} products compared with ManaPool."]
    lines += [f"[!] Not verified: {e}" for e in report["errors"]]
    lines.append(f"Orders waiting for a pick sheet: {report['orders_waiting']} ({report['cards_waiting']} cards); "
                 f"deducted, not shipped yet: {report['orders_deducted']}.")
    if not report["drift"]:
        lines.append("Database matches ManaPool.")
        return lines
    lines.append(f"{len(report['drift'])} products ({report['drift_cards']} cards) differ. Database higher: a sale "
                 "not deducted (shipped without building its sheet?). ManaPool higher: a cancelled order or a "
                 "listing changed on ManaPool.")
    for d in report["drift"][:limit]:
        finish = "FOIL" if d["foil"] else "NF"
        where = ", ".join(d["locations"][:2]) or "-"
        lines.append(f"  {d['set_code']:<5} {d['name'][:26]:<26} #{d['number']:<5} {finish:<4} db {d['database']:>3}  "
                     f"MP {d['manapool']:>3}  waiting {d['waiting']:>2}  {d['difference']:+d}  {where}")
    if len(report["drift"]) > limit:
        lines.append(f"  ... {len(report['drift']) - limit} more in {REPORT_PATH}")
    return lines


def run() -> Dict[str, Any]:
    """Checks now and saves the result as the latest report."""
    report = check()
    save(report)
    return report


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Compare database quantities with ManaPool (reads only)")
    parser.add_argument("--limit", type=int, default=50, help="Drifted products to print (default 50)")
    args = parser.parse_args()
    if not manapool_client.is_configured():
        print("ManaPool API is not configured: nothing to compare.")
        return
    for line in summary_lines(run(), limit=args.limit):
        print(line)


if __name__ == "__main__":
    main()
