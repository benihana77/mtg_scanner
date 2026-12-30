"""Nightly repricer: an unattended run, in shadow mode (reports only) or live mode (pushes prices).

Each run plans prices with the repricer's own formula, holds unusual changes for review
(price_reviews.change_reason), and stops completely if the run as a whole looks wrong
(`stop_reasons`, limits in [nightly.stop] of config/repricer.toml). It then writes a report,
saves the reviews to the queue, records the result for the TUI's main menu, and sends a phone
summary if Pushover is set up (station/notify.py). [nightly] mode picks what else it does:

- "live": pushes the automatic changes (price only) with read-back, and updates the database
  for the prices that read back. Before pushing it writes an undo file of the old prices
  (`undo` below puts them back). A stopped run pushes nothing. The run holds the price lock
  (repricer.price_lock) throughout, so it cannot overlap a TUI reprice or review decisions.
- "shadow": pushes nothing. Comparing with the listed prices would make every night repeat the
  night before, so the run remembers what it would have listed (exports/nightly_shadow.json)
  and continues from there. A product goes back to its real price as soon as that changes.
  Live mode deletes this file, so a later shadow run starts fresh from the real prices.

    python -m station.nightly_reprice                    # nightly from cron, after the snapshot
    python -m station.nightly_reprice undo <undo file>   # put a night's old prices back
"""

import contextlib
import csv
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
    """Runs the nightly reprice in the [nightly] mode, "shadow" or "live".

    Returns:
        Dict[str, Any]: 'ran_at', 'mode', 'stopped' (reasons, empty if the run was normal), 'changes',
            'reviews' (saved for a decision), 'already_rejected', 'figures', 'report', and for a
            live run 'pushed', 'verified', 'mismatches' (count), 'errors' and 'undo' (file path).

    Raises:
        ValueError: If [nightly] mode is neither "shadow" nor "live".
        RuntimeError: If the review queue table is missing, the feed or live prices cannot be
            read, or (live) another run holds the price lock.
    """
    config = config or repricer.load_config()
    run_mode = config["nightly"]["mode"]
    if run_mode not in ("shadow", "live"):
        raise ValueError(f"[nightly] mode must be \"shadow\" or \"live\", not {run_mode!r}.")
    if not price_reviews.is_ready():
        raise RuntimeError(price_reviews.NOT_READY)
    with repricer.price_lock() if run_mode == "live" else contextlib.nullcontext():
        return _run(config, output_dir, shadow_path, run_mode == "live")


def _run(config: Dict[str, Any], output_dir: str, shadow_path: str, live: bool) -> Dict[str, Any]:
    ran_at = datetime.datetime.now()
    window = config["risers"]["window_days"]

    drift = repricer.check_drift()
    as_of, feed = repricer.load_feed(config)
    products = with_shadow_prices(repricer.load_products(), {} if live else load_shadow(shadow_path))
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
    pushed: Dict[str, Any] = {}
    stamp = f"{ran_at:%Y%m%d_%H%M%S}"
    if not stopped:
        if live:
            pushed = _push(autos, os.path.join(output_dir, f"nightly_{stamp}_undo.csv"))
            if os.path.exists(shadow_path):
                os.remove(shadow_path)
        price_reviews.supersede_settled(plan, references, config)
        # The queue holds real prices: approving one pushes from what is listed now.
        saved = price_reviews.save_pending([{**i, "listed_cents": i["real_listed_cents"]} for i in reviews
                                            if i["real_listed_cents"] != i["target_cents"]],
                                           config["nightly"]["repeat_pct"])
        if not live:
            _write_json(shadow_path, {i["product_id"]: (i["real_listed_cents"], i["target_cents"] if i["status"] == "auto"
                                                        else i["listed_cents"])
                                      for i in plan if i["listed_cents"] is not None})

    label = "LIVE" if live else "SHADOW MODE - nothing pushed"
    verb = "changed" if live and not stopped else "would change"
    header = [
        f"Run:        {ran_at:%Y-%m-%d %H:%M}   [NIGHTLY, {label}]",
        f"Feed as of: {as_of:%Y-%m-%d %H:%M} UTC",
        *([f"STOPPED:    {r}" for r in stopped] or ["Checks:     whole run within limits"]),
        f"Products:   {len(autos)} {verb}, {len(reviews)} need review ({saved['already_rejected']} already rejected)",
        f"Figures:    {figures['priced_pct']:.1f}% priced, {figures['moved_pct']:.1f}% moved over {MOVED_PCT:g}%, "
        f"listed value {figures['value_change_pct']:+.2f}%",
    ]
    if pushed:
        header += [f"Pushed:     {pushed['pushed']} prices, {pushed['verified']} read back, "
                   f"{pushed['mismatches']} mismatches (database updated for the read-back ones only)",
                   *[f"ERROR:      {e[:150]}" for e in pushed["errors"][:5]],
                   f"Undo file:  {pushed['undo']}"]
    elif live and stopped:
        header.append("Pushed:     nothing (run stopped)")
    if not live:
        header.append("Now prices: what this run would have listed on earlier nights, not always the live price")
    report, _ = repricer.write_report(plan, {}, header, output_dir, prefix="nightly")
    return {"ran_at": ran_at.isoformat(timespec="seconds"), "mode": "live" if live else "shadow", "error": None,
            "stopped": stopped, "changes": len(autos), "reviews": saved["saved"],
            "already_rejected": saved["already_rejected"], "figures": figures, "report": report, "header": header,
            **pushed}


UNDO_FIELDS = ["product_id", "name", "set", "number", "finish", "quantity", "old_cents", "new_cents"]


def _push(autos: List[Dict[str, Any]], undo_path: str) -> Dict[str, Any]:
    """Writes the undo file, then pushes the automatic changes with read-back (live mode)."""
    changes = {i["product_id"]: i["target_cents"] for i in autos}
    os.makedirs(os.path.dirname(os.path.abspath(undo_path)), exist_ok=True)
    with open(undo_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(UNDO_FIELDS)
        w.writerows([i["product_id"], i["name"], i["set_code"], i["collector_number"],
                     "FOIL" if i["is_foil"] else "NF", i["quantity"], i["listed_cents"], i["target_cents"]]
                    for i in autos)
    if not changes:
        return {"pushed": 0, "verified": 0, "mismatches": 0, "errors": [], "undo": undo_path}
    n, errors, verified, mismatches = repricer.push_and_verify(changes)
    return {"pushed": n, "verified": len(verified), "mismatches": len(mismatches), "errors": errors, "undo": undo_path}


def plan_undo(undo_path: str, live_prices: Dict[str, Optional[int]]) -> Tuple[Dict[str, int], List[str]]:
    """Which old prices from an undo file can go back: (product_id -> old cents, skipped lines).

    A product is put back only if its live price is still the one the night set; one that has
    changed since (a later run, a review, a manual edit) or is no longer listed is left alone.
    """
    with open(undo_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    restore, skipped = {}, []
    for r in rows:
        pid, old, new = r["product_id"], int(r["old_cents"]), int(r["new_cents"])
        now = live_prices.get(pid)
        if now == new:
            restore[pid] = old
        else:
            why = "no longer listed" if pid not in live_prices else f"live price is now {repricer._fmt(now)}"
            skipped.append(f"{r['name']} ({r['set']} {r['number']} {r['finish']}): {why}, not {repricer._fmt(new)}")
    return restore, skipped


def undo(undo_path: str, confirm=input) -> Dict[str, Any]:
    """Puts a live night's old prices back (price only, read back, database updated), holding the lock."""
    with repricer.price_lock():
        live_prices = {i["product_id"]: i.get("price_cents") for i in manapool_client.fetch_seller_inventory()}
        restore, skipped = plan_undo(undo_path, live_prices)
        result: Dict[str, Any] = {"restore": len(restore), "skipped": skipped, "pushed": 0, "verified": 0,
                                  "mismatches": [], "errors": []}
        if not restore or confirm(f"Put {len(restore)} old prices back on ManaPool "
                                  f"({len(skipped)} skipped)? (y/n) ").strip().lower() != "y":
            return result
        n, errors, verified, mismatches = repricer.push_and_verify(restore)
        result.update({"pushed": n, "verified": len(verified), "mismatches": mismatches, "errors": errors})
        return result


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
    if status.get("mismatches") or status.get("errors"):
        return (f"Nightly repricer {when}: {status.get('mismatches', 0)} prices did not read back "
                f"(see report); {waiting}"), "alert"
    if (now or datetime.datetime.now()) - at > STALE_AFTER:
        return f"Nightly repricer last ran {when}: is the nightly cron running? {waiting}", "warn"
    if status.get("mode") == "live":
        return f"Nightly repricer {when} (live): {status['changes']} changed; {waiting}", "warn" if pending else "ok"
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
    elif status.get("mismatches") or status.get("errors"):
        title, priority = "Nightly repricer: PUSH PROBLEMS", notify.NORMAL
        lines.append(f"{status['pushed']:,} prices pushed, only {status['verified']:,} read back "
                     f"({status['mismatches']} mismatches). The database has only the read-back ones.")
        lines += [f"Error: {e[:120]}" for e in status.get("errors", [])[:2]]
        lines.append(f"Undo: python -m station.nightly_reprice undo {status['undo']}")
    elif status.get("mode") == "live":
        title, priority = "Nightly repricer", notify.QUIET
        lines.append(f"{status['changes']:,} prices changed, all read back. Listed value "
                     f"{status['figures']['value_change_pct']:+.2f}%.")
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
    if len(sys.argv) == 3 and sys.argv[1] == "undo":
        try:
            res = undo(sys.argv[2])
        except (OSError, RuntimeError, KeyError, ValueError) as e:
            print(f"Undo failed: {e}", file=sys.stderr)
            sys.exit(1)
        for line in res["skipped"]:
            print(f"Skipped: {line}")
        print(f"{res['restore']} to put back, {len(res['skipped'])} skipped; pushed {res['pushed']}, "
              f"{res['verified']} read back, {len(res['mismatches'])} mismatches.")
        for e in res["errors"]:
            print(f"Error: {e}")
        sys.exit(1 if res["mismatches"] or res["errors"] else 0)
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
