"""Nightly repricer in shadow mode: works out a full unattended run, but never pushes a price.

Each run plans prices with the repricer's own formula, holds unusual changes for review
(price_reviews.change_reason), and stops completely if the run as a whole looks wrong
(`stop_reasons`, limits in [nightly.stop] of config/repricer.toml). It then writes a report,
saves the reviews to the queue, records the result for the TUI's main menu, and sends a phone
summary if Pushover is set up (station/notify.py).

Shadow prices: nothing is pushed, so comparing with the listed prices would make every night
repeat the night before. The run instead remembers what it would have listed
(exports/nightly_shadow.json) and continues from there. A product goes back to its real
price as soon as that changes (a manual reprice, an approved review). A stopped run changes
no shadow prices, so it stops again the next night until the cause is dealt with.

    python -m station.nightly_reprice           # nightly from cron, after the snapshot

This module contains no code that sends anything to ManaPool.
"""

import datetime
import json
import os
import sys
from typing import Any, Dict, List, Optional, Tuple

from station import manapool_client
from station import mode
from station import notify
from station import price_reviews
from station import repricer

STATUS_PATH = os.path.join(mode.EXPORTS_DIR, "nightly_reprice.json")
SHADOW_PATH = os.path.join(mode.EXPORTS_DIR, "nightly_shadow.json")
STALE_AFTER = datetime.timedelta(hours=36)  # The nightly run missed at least one night

# A "moved" product for the whole-run limit: ignores the few-cent moves of cheap cards.
MOVED_PCT = 10.0
MOVED_CENTS = 5


# --------------------------------------------------------------------------- planning


def apply_review_rules(plan: List[Dict[str, Any]], references: Dict[str, int], config: Dict[str, Any]) -> None:
    """Turns automatic changes over a nightly limit into reviews, in place, with their reason.

    A product pinned at a fixed price is left alone: the owner chose that price.
    """
    for i in plan:
        if i["status"] not in ("auto", "review") or i["reason"] == "pinned fixed price":
            continue
        reason = price_reviews.change_reason(i["listed_cents"], i["target_cents"], references.get(i["product_id"]), config)
        if reason:
            i.update({"status": "review", "review_reason": reason})


def measure(plan: List[Dict[str, Any]]) -> Dict[str, float]:
    """Whole-run figures the stop limits apply to (reviews count as if accepted).

    Double-sided combo tokens never have market data, so they are left out.
    """
    items = [i for i in plan if not i["is_combo"]]
    priced = [i for i in items if i["status"] != "skipped"]
    changes = [i for i in priced if i["status"] in ("auto", "review") and i["listed_cents"]]
    big = sum(1 for i in changes if price_reviews.moved(i["listed_cents"], i["target_cents"], MOVED_PCT)
              and abs(i["target_cents"] - i["listed_cents"]) > MOVED_CENTS)
    value = sum((i["listed_cents"] or 0) * i["quantity"] for i in priced)
    change = sum((i["target_cents"] - i["listed_cents"]) * i["quantity"] for i in changes)
    return {
        "priced_pct": 100 * len(priced) / len(items) if items else 0.0,
        "moved_pct": 100 * big / len(priced) if priced else 0.0,
        "value_change_pct": 100 * change / value if value else 0.0,
        "reviews": sum(1 for i in priced if i["status"] == "review"),
    }


def stop_reasons(figures: Dict[str, float], config: Dict[str, Any]) -> List[str]:
    """Which whole-run limits are exceeded (empty: the run looks normal)."""
    stop = config["nightly"]["stop"]
    reasons = []
    if figures["priced_pct"] < stop["min_priced_pct"]:
        reasons.append(f"only {figures['priced_pct']:.1f}% of products could be priced (minimum {stop['min_priced_pct']:g}%)")
    if figures["moved_pct"] > stop["max_moved_pct"]:
        reasons.append(f"{figures['moved_pct']:.1f}% of products would move over {MOVED_PCT:g}% (limit {stop['max_moved_pct']:g}%)")
    if abs(figures["value_change_pct"]) > stop["max_value_change_pct"]:
        reasons.append(f"total listed value would change {figures['value_change_pct']:+.1f}% "
                       f"(limit {stop['max_value_change_pct']:g}%)")
    if figures["reviews"] > stop["max_reviews"]:
        reasons.append(f"{figures['reviews']} changes need review (limit {stop['max_reviews']})")
    return reasons


# --------------------------------------------------------------------------- shadow prices


def load_shadow(path: str) -> Dict[str, Tuple[int, int]]:
    """product_id -> (real listed cents when saved, shadow cents); empty before the first run."""
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        return {pid: (real, shadow) for pid, (real, shadow) in json.load(f).items()}


def with_shadow_prices(products: List[Dict[str, Any]], shadow: Dict[str, Tuple[int, int]]) -> List[Dict[str, Any]]:
    """Products priced where the last shadow run left them, keeping 'real_listed_cents'."""
    out = []
    for p in products:
        real, price = shadow.get(p["product_id"], (None, None))
        listed = price if price is not None and real == p["listed_cents"] else p["listed_cents"]
        out.append({**p, "real_listed_cents": p["listed_cents"], "listed_cents": listed})
    return out


def _write_json(path: str, data: Any) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f)
    os.replace(tmp, path)


# --------------------------------------------------------------------------- run


def run(config: Optional[Dict[str, Any]] = None, output_dir: str = mode.EXPORTS_DIR,
        shadow_path: str = SHADOW_PATH) -> Dict[str, Any]:
    """Runs the nightly reprice in shadow mode.

    Returns:
        Dict[str, Any]: 'ran_at', 'stopped' (reasons, empty if the run was normal), 'changes',
            'reviews' (saved for a decision), 'already_rejected', 'figures' and 'report'.

    Raises:
        ValueError: If [nightly] mode is anything but "shadow".
        RuntimeError: If the review queue table is missing, or the feed or live prices cannot be read.
    """
    config = config or repricer.load_config()
    if config["nightly"]["mode"] != "shadow":
        raise ValueError(f"[nightly] mode must be \"shadow\", not {config['nightly']['mode']!r}: "
                         "the nightly run cannot push prices yet.")
    if not price_reviews.is_ready():
        raise RuntimeError(price_reviews.NOT_READY)
    ran_at = datetime.datetime.now()
    window = config["risers"]["window_days"]

    drift = repricer.check_drift()
    as_of, feed = repricer.load_feed(config)
    products = with_shadow_prices(repricer.load_products(), load_shadow(shadow_path))
    history = repricer.load_history_starts(window)
    references = {**repricer.load_references(products, history, config), **price_reviews.approved_since(window)}
    plan = repricer.plan_reprice(products, feed, repricer.load_pins(), history, config,
                                 not_listed={p["product_id"] for p in drift["not_listed"]})
    apply_review_rules(plan, references, config)
    figures = measure(plan)
    stopped = stop_reasons(figures, config)
    if drift["price_drift"]:
        stopped.insert(0, f"{len(drift['price_drift'])} live ManaPool prices differ from the database "
                          "(python -m station.repricer sync --apply)")

    autos = [i for i in plan if i["status"] == "auto"]
    reviews = [i for i in plan if i["status"] == "review"]
    saved = {"saved": 0, "already_rejected": 0}
    if not stopped:
        price_reviews.supersede_settled(plan, references, config)
        # The queue holds real prices: approving one pushes from what is listed now.
        saved = price_reviews.save_pending([{**i, "listed_cents": i["real_listed_cents"]} for i in reviews
                                            if i["real_listed_cents"] != i["target_cents"]],
                                           config["nightly"]["repeat_pct"])
        _write_json(shadow_path, {i["product_id"]: (i["real_listed_cents"], i["target_cents"] if i["status"] == "auto"
                                                    else i["listed_cents"])
                                  for i in plan if i["listed_cents"] is not None})

    header = [
        f"Run:        {ran_at:%Y-%m-%d %H:%M}   [NIGHTLY, SHADOW MODE - nothing pushed]",
        f"Feed as of: {as_of:%Y-%m-%d %H:%M} UTC",
        *([f"STOPPED:    {r}" for r in stopped] or ["Checks:     whole run within limits"]),
        f"Products:   {len(autos)} would change, {len(reviews)} need review ({saved['already_rejected']} already rejected)",
        f"Figures:    {figures['priced_pct']:.1f}% priced, {figures['moved_pct']:.1f}% moved over {MOVED_PCT:g}%, "
        f"listed value {figures['value_change_pct']:+.2f}%",
        "Now prices: what this run would have listed on earlier nights, not always the live price",
    ]
    report, _ = repricer.write_report(plan, {}, header, output_dir, prefix="nightly")
    return {"ran_at": ran_at.isoformat(timespec="seconds"), "error": None, "stopped": stopped, "changes": len(autos),
            "reviews": saved["saved"], "already_rejected": saved["already_rejected"], "figures": figures,
            "report": report, "header": header}


def load_status(path: str = STATUS_PATH) -> Optional[Dict[str, Any]]:
    """The last run's saved result, or None if there is none (or it cannot be read)."""
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def status_line(status: Optional[Dict[str, Any]], pending: int,
                now: Optional[datetime.datetime] = None) -> Tuple[str, str]:
    """One line for the TUI's main menu: (text, level), level 'ok', 'warn' or 'alert'."""
    waiting = f"{pending} price reviews waiting [V]" if pending else "no price reviews waiting"
    if status is None:
        return f"Nightly repricer: never run; {waiting}", "warn" if pending else "ok"
    at = datetime.datetime.fromisoformat(status["ran_at"])
    when = f"{at:%m-%d %H:%M}"
    if status["error"]:
        return f"Nightly repricer {when} failed: {status['error']}", "alert"
    if status["stopped"]:
        return f"Nightly repricer {when} stopped: {status['stopped'][0]}; {waiting}", "alert"
    if (now or datetime.datetime.now()) - at > STALE_AFTER:
        return f"Nightly repricer last ran {when}: is the nightly cron running? {waiting}", "warn"
    return f"Nightly repricer {when} (shadow): {status['changes']} would change; {waiting}", "warn" if pending else "ok"


def summary_message(status: Dict[str, Any], pending: List[Dict[str, Any]], top: int = 3) -> Tuple[str, str, int]:
    """Phone summary of a run: (title, message, priority).

    Args:
        status: The run's saved result.
        pending: Every review waiting for a decision, most important first.
        top: Reviews to list by name.
    """
    if status["error"]:
        return "Nightly repricer FAILED", status["error"], notify.NORMAL
    lines = []
    if status["stopped"]:
        title, priority = "Nightly repricer STOPPED", notify.NORMAL
        lines += [r[:1].upper() + r[1:] for r in status["stopped"]]
    else:
        title, priority = "Nightly repricer (shadow)", notify.QUIET
        lines.append(f"{status['changes']:,} prices would change, listed value "
                     f"{status['figures']['value_change_pct']:+.2f}%. Nothing was pushed.")
    lines.append(f"{len(pending)} reviews waiting (TUI [V])" + (":" if pending else "."))
    lines += [f"- {r['name']} ({r['set_code']}{' foil' if r['is_foil'] else ''}) {repricer._fmt(r['listed_cents'])} -> "
              f"{repricer._fmt(r['target_cents'])}{', ' + r['reason'] if r['reason'] else ''}" for r in pending[:top]]
    if len(pending) > top:
        lines.append(f"...and {len(pending) - top} more")
    return title, "\n".join(lines), priority


def _notify(status: Dict[str, Any]) -> None:
    """Sends the phone summary; a problem here never fails the run."""
    if not notify.is_configured():
        return
    try:
        notify.send(*summary_message(status, [] if status["error"] else price_reviews.list_pending()))
    except Exception as e:
        print(f"Notification not sent: {type(e).__name__}: {e}", file=sys.stderr)


def main() -> None:
    """CLI entry point; saves the result, or the error, for the TUI."""
    if len(sys.argv) > 1:
        print(__doc__)
        return
    if not manapool_client.is_configured():
        print("ManaPool API is not configured: nothing to price.")
        return
    try:
        res = run()
    except Exception as e:
        failed = {"ran_at": datetime.datetime.now().isoformat(timespec="seconds"),
                  "error": str(e) or type(e).__name__, "stopped": []}
        _write_json(STATUS_PATH, failed)
        print(f"{datetime.datetime.now():%Y-%m-%d %H:%M} Error: {e}", file=sys.stderr)
        _notify(failed)
        sys.exit(1)
    _write_json(STATUS_PATH, res)
    print("\n".join(res["header"]) + f"\nReport:     {res['report']}\n")
    _notify(res)


if __name__ == "__main__":
    main()
