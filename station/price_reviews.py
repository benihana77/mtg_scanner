"""Saved price reviews: the queue behind the repricer's over-limit changes, and the rules that fill it.

A change that needs a decision is saved in `price_reviews` instead of vanishing with the run.
One pending row per product: later runs refresh it, and it is superseded once the change no
longer needs a decision. Decisions are kept, so a rejected change is not asked again until the
market moves on, and an approved price is the new starting point for the weekly limit.

This module only stores reviews. `repricer.decide_reviews` rechecks and pushes approved prices.
"""

import datetime
from typing import Any, Dict, Iterable, List, Optional

from psycopg2 import extras

from station import db

NOT_READY = "The review queue table does not exist yet: run 'python -m station.db' once to create it."


# --------------------------------------------------------------------------- rules


def _limit(cents: int, dollars: float) -> bool:
    return cents > round(dollars * 100)


def change_reason(current: Optional[int], target: int, reference: Optional[int],
                  config: Dict[str, Any]) -> Optional[str]:
    """Why an unattended price change needs a decision, or None if it is routine.

    Args:
        current: Listed price in cents (None or 0: nothing to compare, routine).
        target: Proposed price in cents.
        reference: Price about a week ago, or the last approved one, in cents (None: unknown).
        config: Repricer settings ([review] and [nightly]).

    Returns:
        Optional[str]: Short reason for the first limit that is exceeded.
    """
    if not current or target == current:
        return None
    review, nightly = config["review"], config["nightly"]
    delta = abs(target - current)
    pct = delta / current * 100
    if _limit(delta, nightly["max_change_dollars"]):
        return f"moves over ${nightly['max_change_dollars']:.2f}"
    if pct > review["max_auto_change_pct"] and _limit(delta, review["max_auto_change_dollars"]):
        return f"over {review['max_auto_change_pct']:g}%"
    if target < current and pct > nightly["max_drop_pct"] and _limit(delta, nightly["max_drop_dollars"]):
        return f"drops over {nightly['max_drop_pct']:g}%"
    if reference:
        week = abs(target - reference)
        # Only when tonight's change goes further the same way: a recovery is not a slide.
        same_way = (target > reference) == (target > current)
        if same_way and week / reference * 100 > nightly["max_week_pct"] and _limit(week, nightly["max_week_dollars"]):
            return f"over {nightly['max_week_pct']:g}% in a week"
    return None


def moved(old: int, new: int, pct: float) -> bool:
    """True if `new` is more than `pct` percent away from `old`."""
    return abs(new - old) / old * 100 > pct if old else new != old


# --------------------------------------------------------------------------- storage


def is_ready() -> bool:
    """True if the price_reviews table exists (created by `python -m station.db`)."""
    with db.get_db_cursor(commit=False) as cur:
        cur.execute("SELECT to_regclass('price_reviews') IS NOT NULL AS ready;")
        return cur.fetchone()["ready"]


def _upsert(cur, items: List[Dict[str, Any]], now: datetime.datetime) -> None:
    """Adds or refreshes the pending row of each item (cents in, dollars stored)."""
    extras.execute_batch(cur, """
        INSERT INTO price_reviews (manapool_product_id, status, listed_price, target_price, low_price,
                                   market_price, reason, signals, first_seen, last_seen)
        VALUES (%s, 'pending', %s::numeric / 100, %s::numeric / 100, %s::numeric / 100, %s::numeric / 100,
                %s, %s, %s, %s)
        ON CONFLICT (manapool_product_id) WHERE status = 'pending' DO UPDATE SET
            listed_price = EXCLUDED.listed_price, target_price = EXCLUDED.target_price,
            low_price = EXCLUDED.low_price, market_price = EXCLUDED.market_price,
            reason = EXCLUDED.reason, signals = EXCLUDED.signals, last_seen = EXCLUDED.last_seen;
    """, [(i["product_id"], i["listed_cents"], i["target_cents"], i["low"], i["market"],
           i.get("review_reason") or "", " ".join(i["signals"]), now, now) for i in items])


def save_pending(items: List[Dict[str, Any]], repeat_pct: float) -> Dict[str, int]:
    """Saves changes that need a decision.

    A change already rejected is left out while our listed price is unchanged and the proposed
    price is still within `repeat_pct` percent of the one rejected.

    Args:
        items: Plan items; 'listed_cents' must be the price really listed.
        repeat_pct: Percent the proposal must move before a rejected change is asked again.

    Returns:
        Dict[str, int]: 'saved' and 'already_rejected'.
    """
    with db.get_db_cursor() as cur:
        cur.execute("""
            SELECT DISTINCT ON (manapool_product_id) manapool_product_id, status,
                   ROUND(listed_price * 100)::int AS listed, ROUND(target_price * 100)::int AS target
            FROM price_reviews
            WHERE manapool_product_id = ANY(%s) AND status IN ('approved', 'rejected')
            ORDER BY manapool_product_id, decided_at DESC;
        """, ([i["product_id"] for i in items],))
        last = {r["manapool_product_id"]: r for r in cur.fetchall()}

        def rejected(i: Dict[str, Any]) -> bool:
            r = last.get(i["product_id"])
            return bool(r and r["status"] == "rejected" and r["listed"] == i["listed_cents"]
                        and not moved(r["target"], i["target_cents"], repeat_pct))

        fresh = [i for i in items if not rejected(i)]
        _upsert(cur, fresh, datetime.datetime.now())
        # An open row whose proposal is back at the rejected price is already answered.
        cur.execute("UPDATE price_reviews SET status = 'superseded', decided_at = %s "
                    "WHERE status = 'pending' AND manapool_product_id = ANY(%s);",
                    (datetime.datetime.now(), [i["product_id"] for i in items if rejected(i)]))
    return {"saved": len(fresh), "already_rejected": len(items) - len(fresh)}


def record_decisions(items: List[Dict[str, Any]], prices: Dict[str, Optional[int]]) -> None:
    """Records decisions made during a run: product_id -> approved cents, or None (rejected)."""
    now = datetime.datetime.now()
    decided = [i for i in items if i["product_id"] in prices]
    with db.get_db_cursor() as cur:
        _upsert(cur, decided, now)
        for i in decided:
            _close(cur, i["product_id"], prices[i["product_id"]], now)


def _close(cur, product_id: str, cents: Optional[int], now: datetime.datetime) -> None:
    cur.execute("""
        UPDATE price_reviews SET status = %s, decided_price = %s::numeric / 100, decided_at = %s
        WHERE manapool_product_id = %s AND status = 'pending';
    """, ("rejected" if cents is None else "approved", cents, now, product_id))


def close(prices: Dict[str, Optional[int]]) -> None:
    """Closes pending rows: product_id -> approved cents, or None (rejected)."""
    now = datetime.datetime.now()
    with db.get_db_cursor() as cur:
        for pid, cents in prices.items():
            _close(cur, pid, cents, now)


def supersede(product_ids: Iterable[str]) -> int:
    """Closes pending rows that no longer need a decision; returns how many."""
    with db.get_db_cursor() as cur:
        cur.execute("""
            UPDATE price_reviews SET status = 'superseded', decided_at = %s
            WHERE status = 'pending' AND manapool_product_id = ANY(%s);
        """, (datetime.datetime.now(), list(product_ids)))
        return cur.rowcount


def supersede_settled(plan: List[Dict[str, Any]], references: Dict[str, int], config: Dict[str, Any]) -> int:
    """Closes pending rows a full plan shows as settled: sold out, pinned, or back within limits.

    Products the plan had to skip (e.g. no market data tonight) stay pending.
    """
    by_id = {i["product_id"]: i for i in plan}
    settled = []
    for r in list_pending():
        pid = r["product_id"]
        i = by_id.get(pid)
        if i is None or i["status"] == "pinned":
            settled.append(pid)
        # The plan's own listed price: in shadow mode that is the shadow price, which the run
        # builds on, so a review the shadow has since taken automatically is closed too.
        elif i["target_cents"] is not None and i["status"] != "review" and change_reason(
                i["listed_cents"], i["target_cents"], references.get(pid), config) is None:
            settled.append(pid)
    return supersede(settled)


def approved_since(days: int) -> Dict[str, int]:
    """product_id -> cents of the latest price approved within the last `days` days."""
    with db.get_db_cursor(commit=False) as cur:
        cur.execute("""
            SELECT DISTINCT ON (manapool_product_id) manapool_product_id AS pid,
                   ROUND(decided_price * 100)::int AS cents
            FROM price_reviews
            WHERE status = 'approved' AND decided_at >= %s
            ORDER BY manapool_product_id, decided_at DESC;
        """, (datetime.datetime.now() - datetime.timedelta(days=days),))
        return {r["pid"]: r["cents"] for r in cur.fetchall()}


def list_pending() -> List[Dict[str, Any]]:
    """Pending reviews with their card, largest dollar change first (prices in cents)."""
    with db.get_db_cursor(commit=False) as cur:
        cur.execute("""
            SELECT r.review_id, r.manapool_product_id AS product_id, r.reason, r.signals, r.first_seen, r.last_seen,
                   ROUND(r.listed_price * 100)::int AS listed_cents, ROUND(r.target_price * 100)::int AS target_cents,
                   ROUND(r.low_price * 100)::int AS low, ROUND(r.market_price * 100)::int AS market,
                   c.name, c.set_code, c.collector_number, c.is_foil, COALESCE(c.quantity, 0) AS quantity
            FROM price_reviews r
            LEFT JOIN (
                SELECT i.manapool_product_id, MIN(sc.name) AS name, MIN(sc.set_code) AS set_code,
                       MIN(sc.collector_number) AS collector_number, BOOL_OR(i.is_foil) AS is_foil,
                       SUM(i.quantity)::int AS quantity
                FROM inventory i JOIN scryfall_cards sc ON i.scryfall_id = sc.scryfall_id
                WHERE i.manapool_product_id IN (SELECT manapool_product_id FROM price_reviews WHERE status = 'pending')
                GROUP BY i.manapool_product_id
            ) c ON c.manapool_product_id = r.manapool_product_id
            WHERE r.status = 'pending'
            ORDER BY ABS(r.target_price - r.listed_price) DESC, r.review_id;
        """)
        rows = [dict(r) for r in cur.fetchall()]
    for r in rows:
        r["signals"] = [r["signals"]] if r["signals"] else []
        r["name"], r["set_code"] = r["name"] or "?", r["set_code"] or ""
        r["collector_number"] = r["collector_number"] or ""
    return rows


def count_pending() -> int:
    """Number of reviews waiting for a decision (0 if the table does not exist yet)."""
    if not is_ready():
        return 0
    with db.get_db_cursor(commit=False) as cur:
        cur.execute("SELECT COUNT(*) AS n FROM price_reviews WHERE status = 'pending';")
        return cur.fetchone()["n"]
