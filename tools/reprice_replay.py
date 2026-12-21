"""Replays the nightly repricer over the recorded price history, to choose its limits (reads only).

Starts with every card at the formula's price on the first night, then runs the real planning
and review code (station/nightly_reprice.py) on each later night's snapshot. It assumes every
review is accepted, and ignores the whole-run stop, so each night's figures can be compared
with the limits in config/repricer.toml.

Snapshots hold one row per card, today's stock is used for quantities, and our own listing
may be the lowest one, so this shows typical nights rather than exact past prices.

Usage:
    python -m tools.reprice_replay [--since 2026-10-30] [--show 15]
"""

import argparse
import datetime
from typing import Any, Dict, List

from tabulate import tabulate

from station import db
from station import nightly_reprice
from station import repricer


def load_nights(since: datetime.date) -> Dict[datetime.date, Dict[str, Dict[str, Any]]]:
    """recorded_date -> scryfall_id -> price_history row, oldest night first."""
    nights: Dict[datetime.date, Dict[str, Dict[str, Any]]] = {}
    with db.get_db_cursor(commit=False) as cur:
        cur.execute("SELECT * FROM price_history WHERE recorded_date >= %s ORDER BY recorded_date;", (since,))
        for r in cur.fetchall():
            nights.setdefault(r["recorded_date"], {})[r["scryfall_id"]] = dict(r)
    return nights


def as_feed(rows: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """A night's snapshot in the shape of ManaPool's price feed (cents)."""
    c = repricer._cents
    return {sid: {"price_cents_nm": c(r["low_price_normal"]), "price_cents_nm_foil": c(r["low_price_foil"]),
                  "price_market": c(r["market_price_normal"]), "price_market_foil": c(r["market_price_foil"]),
                  "available_quantity": r["available_quantity"]} for sid, r in rows.items()}


def replay(since: datetime.date, config: Dict[str, Any]) -> List[Dict[str, Any]]:
    """One result per night after the first: 'date', 'changes', 'figures', 'stopped' and 'reviews'."""
    nights = load_nights(since)
    products = [p for p in repricer.load_products() if p["quantity"] > 0 and not p["is_combo"]]
    window = datetime.timedelta(days=config["risers"]["window_days"])
    prices: Dict[str, int] = {}
    approved: Dict[str, Any] = {}
    results = []
    for night, rows in nights.items():
        feed = as_feed(rows)
        # Cards added to stock later have no snapshot yet: leave them out until they do.
        stock = [{**p, "listed_cents": prices.get(p["product_id"])} for p in products if p["scryfall_id"] in rows]
        starts: Dict[str, Dict[str, Any]] = {}
        for d in (d for d in nights if night - window <= d < night):
            for sid, r in nights[d].items():
                starts.setdefault(sid, r)
        refs = repricer.load_references(stock, starts, config)
        refs.update({pid: c for pid, (d, c) in approved.items() if night - d <= window})
        plan = repricer.plan_reprice(stock, feed, {}, starts, config)
        nightly_reprice.apply_review_rules(plan, refs, config)
        if prices:
            known = [i for i in plan if i["listed_cents"] is not None]
            figures = nightly_reprice.measure(known)
            results.append({"date": night, "changes": sum(1 for i in known if i["status"] == "auto"), "figures": figures,
                            "stopped": nightly_reprice.stop_reasons(figures, config),
                            "reviews": [i for i in known if i["status"] == "review"]})
        for i in plan:
            if i["target_cents"] is not None:
                prices[i["product_id"]] = i["target_cents"]
                if i["status"] == "review":
                    approved[i["product_id"]] = (night, i["target_cents"])
    return results


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Replay the nightly repricer over recorded price history (reads only)")
    parser.add_argument("--since", type=datetime.date.fromisoformat, default=datetime.date(2026, 10, 30),
                        help="First night (default 2026-10-30, the start of nightly snapshots)")
    parser.add_argument("--show", type=int, default=15, help="Largest reviews to list (default 15)")
    args = parser.parse_args()
    results = replay(args.since, repricer.load_config())
    print(tabulate([[r["date"], r["changes"], len(r["reviews"]), f"{r['figures']['priced_pct']:.1f}",
                     f"{r['figures']['moved_pct']:.2f}", f"{r['figures']['value_change_pct']:+.2f}",
                     "; ".join(r["stopped"])] for r in results],
                   headers=["Night", "Automatic", "Reviews", "Priced %", "Moved %", "Value %", "Stopped"], tablefmt="simple"))
    reviews = [(r["date"], i) for r in results for i in r["reviews"]]
    counts: Dict[str, int] = {}
    for _, i in reviews:
        counts[i["review_reason"]] = counts.get(i["review_reason"], 0) + 1
    print(f"\n{len(results)} nights, {len(reviews)} reviews: "
          + (", ".join(f"{n} {k}" for k, n in sorted(counts.items(), key=lambda x: -x[1])) or "none"))
    reviews.sort(key=lambda x: -abs(x[1]["target_cents"] - x[1]["listed_cents"]))
    print(tabulate([[d, i["name"][:32], i["set_code"], repricer._fmt(i["listed_cents"]), repricer._fmt(i["target_cents"]),
                     i["review_reason"]] for d, i in reviews[:args.show]],
                   headers=["Night", "Card", "Set", "From", "To", "Why"], tablefmt="simple"))


if __name__ == "__main__":
    main()
