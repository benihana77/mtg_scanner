# MTG Inventory Management & Fulfillment Station

A high-velocity inventory management station and fulfillment optimizer for Magic: The Gathering card singles, designed for seamless integration with **ManaPool** and backed by **PostgreSQL**.

> **Status:** In use. As of Oct 2026 the database and ManaPool match after a physical audit, and the repricer and quantity pushes have run against the live store with read-back verification. The camera/scanner hardware pipeline is not built yet; card intake uses intake sheets (one set at a time, built from ManaPool's catalog API and counted in the TUI).

---

## Repository Layout

```text
mtg_scanner/
├── tui.py                 # Curses TUI: python tui.py
├── station/               # Daily tools and the shared library: python -m station.<module>
│   ├── db.py, schema.sql  #   PostgreSQL connection and schema
│   ├── mode.py            #   Dev/live mode guard (MTG_MODE)
│   ├── scryfall_mirror.py #   Local Scryfall mirror
│   ├── manapool_client.py #   ManaPool API client and push tools
│   ├── intake_sheet.py    #   Intake sheets: one set's ManaPool catalog CSV, priced, to count
│   ├── csv_pipeline.py    #   Intake, relocation, inventory listing
│   ├── pull_list_optimizer.py, collection_pull.py  # Order picking, personal pulls
│   ├── pick_sheet_pdf.py, printing.py              # PDF pick sheets, sending them to the printer
│   ├── packing_slip.py                             # Packing slips (address in the #10 envelope window)
│   ├── stock_check.py                              # Nightly check: database vs ManaPool quantities
│   ├── repricer.py, audit.py                       # Pricing, physical audits
│   └── import_live_inventory.py                    # Full rebuild from a ManaPool export (rare)
├── tools/                 # Occasional reports, dev_db.py (dev database copy): python -m tools.<module>
├── archive/               # Finished one-time code, kept for reference (not maintained)
├── tests/                 # python -m unittest discover -s tests
├── config/                # repricer.toml, set_box_map.csv (set -> box)
└── intake/ exports/ audits/ backups/   # Generated data, git-ignored (backups/*.dump only)
```

Run every command from the repository root.

---

## Physical Storage Model

- Storage boxes are labelled **M1–M19**. `config/set_box_map.csv` maps each set to its box.
- Each set lives in one box, split into append-only **sections** (`Sec-1`, `Sec-2`, …). Each intake batch becomes the next section, sorted in shelf order and indexed `1..N`. Shelf order ignores case and accents (Éomer files under E), puts leading symbols first, and lists same-name printings by collector number (regular printing before showcase variants).
- **Tokens** (Scryfall layout `token`, `double_faced_token` or `emblem`) form a shelf set called `TOKENS`, currently in box **M19**. Each intake batch's tokens, from any set, become the next append-only chunk (`TOKEN-1`, `TOKEN-2`, …). Tokens keep their real set code.
- Box **M19** also holds `PROMOS` (standalone promo sets).

---

## Key Features

1. **Interactive Curses TUI (`tui.py`)**:
   - Keyboard-driven terminal console with real-time database and API indicators.
   - Menu: [N] new intake sheet (count a set), batch intake, push inventory to ManaPool, pick sheet from live API orders, pick sheet from a picklist CSV, browse inventory, box shuffle, diagnostics, Scryfall mirror refresh, personal collection pulls, [R] reprice, and [P] price pins.

2. **Intake Sheets (`station/intake_sheet.py`, TUI [N])**:
   - Replaces downloading the catalog CSV from ManaPool's "Export Catalog" page. One set per sheet, so small batches can go up without waiting for a large one.
   - NM, English only. Non-foil by default; a foil sheet holds only foils. Tokens and emblems are left out (handled separately) and a token-only set code is refused.
   - Cards come from the local Scryfall mirror (a set missing from the mirror stops with a prompt to refresh it); products and prices come from ManaPool's public `/products/singles` lookup. Mirror cards with no matching ManaPool product are listed by number and name.
   - `price` is pre-filled with the repricer rule (`max(lowest NM, market) - 1%`, floor $0.15; cards with no data get the floor). Products already in stock keep their pin and are never priced under our own lowest listing.
   - Same columns as the website export, every card at quantity 0, written to `intake/intake_<SET>[_foil]_<date>.csv`. A hidden sidecar records when it was priced and the pre-filled prices.
   - **Count screen:** cards in shelf order; type a quantity and press Enter, `+`/`-` or Right/Left adjust by one, `/` finds a name or collector number, `Q` finishes. Every change is saved immediately. Starting the same set again offers to resume an unfinished sheet; a sheet priced more than 24 h ago is re-priced, keeping counts and any price edited by hand. Leaving with nothing counted offers to discard the sheet; otherwise it offers to ingest.
   - Sheets can also be filled in a spreadsheet and ingested with [1].

3. **ManaPool Batch Ingestion (`station/csv_pipeline.py`)**:
   - Ingests intake sheets or any ManaPool catalog CSV (the TUI lists the sheets waiting in `intake/`).
   - Filters in-stock singles (`quantity > 0`, `product_type = mtg_single`).
   - Resolves every card against the local Scryfall mirror (`scryfall_cards`), including ManaPool double-sided token combos (`8-11`, `17-TMOM-10`). If any row is missing from the mirror, nothing is ingested and the rows are listed.
   - Routes tokens from every set into one new `TOKEN-n` chunk in the token box.
   - Auto-resolves each set's box from existing inventory (prompts for brand-new sets).
   - Auto-allocates next physical section (`Sec-1`, `Sec-2`, ...) for each (Box, Set) pair.
   - Sorts each section in shelf order and assigns sequential index numbers (`1, 2, 3... N`).
   - Exports a **ManaPool Upload CSV** (`exports/manapool_upload_*.csv`), ready for web dashboard upload ("Add to existing").
   - With the API push, **adds** the batch to each live listing: reads the live ManaPool quantity just before sending, sends live + batch, and reads it back. (ManaPool's API only sets totals; sending the database total would re-list copies that sold but have not been picked yet.)
   - A sheet ingested from `intake/` moves to `intake/ingested/`, so it can't be ingested twice.

4. **Box Capacity Management & "Box Shuffle" (`relocate`)**:
   - When a box runs out of room, move a whole set to another box: give the set code (e.g. `BLC`) and the target box (e.g. `M20`), check the preview (sections, rows, copies, current box or boxes, new box or not) and confirm.
   - Every section of the set (`Sec-1`, `Sec-2`, ...) moves in one transaction, with section labels and index numbers unchanged, so the shelf order inside each section stays the same. Single sections are not moved on their own.
   - `TOKENS` moves every token chunk (`TOKEN-1`, `TOKEN-2`, ...) from whatever box it is in. Token rows never move with their real set code.
   - Refused if the set has the same section label in two boxes (the move would merge two sections).
   - Local only: only `box_label` changes and nothing is sent to ManaPool. `config/set_box_map.csv` is not changed; later intake finds the set's new box from inventory.
   - Box labels are always upper case: a box typed as `m20` (here, at the new-set prompt or as an intake override) is box `M20`, and the database refuses a lower-case label.

5. **Order Pull List Optimizer (`station/pull_list_optimizer.py`)**:
   - Ingests ManaPool picklists either from **live ManaPool API** (`GET /seller/orders?needs_shipping=true`, every page) or local CSV exports (`picklist-*.csv`). Only line items are kept for picking; buyer details are read only to print packing slips and are never stored.
   - Resolves order lines through the Scryfall mirror (same rules as intake), matching foil to foil, and physical coordinates: `Box -> Set -> Section -> Index` (token chunks: `Box -> Section -> Index`).
   - **Zero-Backtracking Path Optimization**: Sorts the picking sequence sequentially along the warehouse walking route.
   - Generates printable PDF pick sheets (`exports/pick_sheet_<date>_<time>.pdf`, so a second sheet the same day never replaces the first; drawn by `station/pick_sheet_pdf.py`). US Letter portrait, 10 pt, columns `Box · Set · Sec · Qty · Card Name · Num · Fin · Ord`. Every other row is shaded light gray so a row reads across the page, and a row that pulls more than one copy or a foil is bold. Orders are shown by a short letter (`A`, `B`, ...) listed with its full order label in the header; card names print in full (a name too long for its cell is set smaller). The column header repeats on every page, with "Page n of N" in the footer. The header's `Stock:` line (bold) says whether the sheet's picks were deducted. Dev-mode sheets carry a black "DEV — NOT REAL ORDERS" banner on every page.
   - **Printing.** After building a sheet, TUI [3] asks "Print now?" (default yes; no in dev mode) and sends it one-sided, at actual size, to the printer named by `SHEET_PRINTER` in `.env` (`station/printing.py`, through CUPS `lp`), then the packing slips of its orders. The CLI prints both with `--print`. If printing fails, the PDF is still saved.
   - **Packing slips (`station/packing_slip.py`).** ManaPool's API has no packing slip download, so the slips are drawn here, one page per order, at the exact positions of ManaPool's own slip: the recipient address shows through the window of a #10 double-window envelope once the sheet is folded in thirds along the dashed line. The store's logo and name replace ManaPool's logo: both stay out of this public repository, so copy the logo to `config/store_logo.png` (git-ignored) and set `STORE_NAME` in `.env` on each machine that prints slips (without them that corner stays empty); the QR code links to the order's receipt confirmation page (orders shipping to the ManaPool hub get none); the pick sheet's order letter is printed by the order number. Buyer details are fetched from ManaPool only when the slips print, written to a temporary file just long enough for `lp`, and deleted. Dev mode prints no slips. To print them again: `python -m station.packing_slip` (every order waiting to ship, or `--order LABEL`).
   - **Live orders are deducted when their sheet is built.** ManaPool already took the sold copies off the listing at the sale, so the database follows right away and nothing needs confirming after pulling and packing. The deduction happens first and the sheet is written only after it succeeds. `--preview` builds a sheet without deducting (marked "NOT deducted").
   - **Each live order is deducted once.** A deduction records the order in the `picked_orders` ledger in the same transaction. Recorded orders are left off later sheets (listed as "already picked") and are never deducted again.
   - **Reprint.** A lost sheet is rebuilt from the ledger for deducted orders still waiting to ship (`--reprint`, or TUI [3] offers it when it lists already-picked orders). Each pick is shown where its row is now; nothing is deducted again.
   - Picklist CSVs have no ManaPool order IDs: they are deducted only when confirmed after pulling (`--commit`, or `y` in TUI [4]) and are **not** recorded, so deducting the same CSV twice, or deducting its orders again with the API pick, removes the stock twice. Use the API pick for live orders.
   - **Stock check (`station/stock_check.py`).** Compares every product's database total with its live ManaPool quantity, allowing for orders still waiting for a pick sheet. Anything else is drift: a sale shipped without its sheet being built (database higher), or a cancelled order or a quantity changed on ManaPool (ManaPool higher). Reads only. Runs nightly from cron and on TUI [7]; the latest result (`exports/stock_check.json`) is shown on the TUI header's second line, in red when anything differs or the check failed, and in yellow when it has not run for 36 hours.

6. **ManaPool API v1 Integration (`station/manapool_client.py`)**:
   - `python -m station.manapool_client` checks credentials with a read-only `GET /account`.
   - `python -m station.manapool_client preview-push [--set MOM ...] [--baseline <csv>]` is a dry run: it builds the exact payload a push would send, optionally compares it with a ManaPool inventory export, and writes a comparison CSV plus the JSON payload. Nothing is sent. Use a fresh export as the baseline, or use `python -m station.audit push` / `python -m station.repricer sync`, which compare against live ManaPool.
   - `python -m station.manapool_client push-changed --set MOM [--set ...] --baseline <csv> [--send]` pushes the quantity (price left unchanged) of products whose quantity differs from the baseline (or that are new), then reads each one back and reports mismatches.
   - `python -m station.manapool_client push-one --product <uuid> [--send]` reads the live listing, shows the payload, and with `--send` pushes just that product's database total and price and reads it back. Use it to list an in-stock product that has no ManaPool listing yet.
   - Endpoints and payloads follow ManaPool's published spec: https://manapool.com/api/docs/v1/openapi.json
   - Direct batch inventory updates via `POST /seller/inventory/product` (up to 2,000 items per request, retried when rate-limited). Quantity syncs send `price_cents: null` and price pushes send `quantity: null`, so each leaves the other field as it is on ManaPool.
   - Order retrieval for orders waiting to ship (`needs_shipping=true`, cursor-paged). The deprecated `is_unfulfilled` filter means "payout not earned yet", so it keeps shipped orders, and is not used.
   - Graceful fallback to offline CSV mode when API credentials are not set.

7. **Personal Collection Pulls (`station/collection_pull.py`)**:
   - Search in-stock cards by name (case/accent-insensitive), or pull one card or a whole decklist (`4 Lightning Bolt`, `1 Name (SET) 123`, `*F*` for foil).
   - Takes the cheapest in-stock printing first (oldest section first), prints a pull sheet in walk order (`exports/personal_pull_*.txt`), and lists anything missing or short. A row picked from a TUI search pulls exactly that copy (condition and location).
   - Holds back copies needed by ManaPool orders waiting to ship. Orders already picked and deducted are not held, since their copies are already out of the database. If open orders cannot be fully checked (API error, or no API credentials), nothing is pulled unless `--force` is given; the TUI asks before forcing.
   - On confirmation, deducts the cards and takes them off ManaPool: for each product it reads the live quantity, sends live − pulled (quantity only, price unchanged, never below 0), and reads it back. It does not send the database total, because a sold copy that has not been picked is already off the live listing but still in the database, so the database total would list it again. Without API credentials (or if the push fails) it writes `exports/manapool_sync_*.csv` to upload by hand. If live quantities could not be read, that CSV holds database totals; lower any product with an unpicked order before uploading.

8. **Repricer (`station/repricer.py`, settings in `config/repricer.toml`)**:
   - Prices every in-stock listing at max(lowest NM listing, market) −1%, floor $0.15, from ManaPool's public price feed (one request per run).
   - Never undercuts itself: when the lowest NM listing equals our own price (it may be our listing), the price is held, or raised if the market anchor alone is higher. Products with no ManaPool listing are skipped.
   - Changes over both review limits (30% and $0.50) need your review; everything else is applied automatically. Risers (lowest listing far above market, supply draining, market climbing) are flagged in the report.
   - Refuses to push while live ManaPool prices differ from the database (`sync --apply` fixes that); pushes price only, then reads prices back to verify.
   - Reviews you leave for later, and those found by a preview, are saved in the `price_reviews` table. Decide them with `reviews --decide` or TUI [V]: accept, reject, or set a price. Accepted prices are rechecked (stock, pins, live price, market) and only those products are pushed. A rejected change is asked again only once the proposed price moves 10%.
   - `snapshot` records daily price history (run nightly from cron, see below); pins hold or fix individual prices. TUI: [R] reprice, [V] reviews, [P] pins.
   - **Nightly run (`station/nightly_reprice.py`)**: an unattended reprice with tighter review limits that stops the whole run if it looks wrong (`[nightly]` in the config). In `mode = "live"` (since 2026-12-29) it pushes the automatic changes, price only, reads them back and updates the database for the ones that read back; before pushing it writes `exports/nightly_<stamp>_undo.csv`, and `python -m station.nightly_reprice undo <file>` puts those old prices back (only where the live price is still the night's). `mode = "shadow"` pauses it: it then reports and saves reviews but pushes nothing. Over-limit changes wait in the review queue ([V]). Every pushing run (nightly, TUI [R] and [V], undo) holds one lock (`exports/reprice.lock`), so two can never push at once; the nightly run stops and notifies you if a TUI reprice is open at a prompt. Reports go to `exports/nightly_*.txt/.csv`, and the TUI main menu shows the last result. With Pushover keys in `.env` it also sends a phone summary (`station/notify.py`): silent for a normal night, with sound if the run stopped, failed or some prices did not read back. `python -m station.notify` sends a test message. `python -m tools.reprice_replay` replays the recorded price history against the limits.

9. **Scryfall Mirror (`station/scryfall_mirror.py`)**:
   - `python -m station.scryfall_mirror refresh` loads Scryfall's Default Cards bulk file (about a minute); `status` shows its size and age. Refresh before intaking a newly released set.

10. **Physical Audit (`station/audit.py`)**:
   - `generate` writes a walk-order count sheet (`audits/audit_<date>.txt`) and a fillable CSV covering listings where ManaPool and the database disagree (sampled per set, `--full-sets` counted in full; in-stock products with no ManaPool listing count as disagreeing), a random baseline of agreeing listings, and every listing worth $1+. Rows counted in the last 30 days are left out (`--skip-counted-days N` to change).
   - `apply <csv|xlsx>` imports the `counted` column, updates those rows, logs them to `audits/applied_counts.csv`, and writes a follow-up full-count sheet for any set whose sample had an overcount. A count is skipped if its row no longer holds the sheet's product at the sheet's box / section / index (e.g. inventory rebuilt or relocated since printing).
   - `push [--send] [--zero <csv>]` pushes audited database quantities (quantity only) to every ManaPool listing that differs, then reads them back; `--zero` sets dropped products (e.g. `audits/dropped_sets_*.csv`) to 0. In-stock products with no ManaPool listing are reported, not pushed (list them with `push-one`).
   - Conservative listing: listings not yet counted are held at ManaPool's lower quantity and recorded in `audits/needs_count.csv` (with the previous database quantity); `generate --needs-count [--sets CMR NEO]` prints a count sheet for them. All 828 such listings were counted by Oct 29, 2026 and the list was removed.
   - Oct 2026: SOI and BFZ were dropped from the database and ManaPool for a clean relist (`audits/dropped_sets_2026-10-21_SOI_BFZ.csv`).
   - `audits/` holds data, not code: it is git-ignored, so count sheets, `applied_counts.csv` and the dropped-sets list live only on the station's machine.
   - Oct 30, 2026: the counted database was declared final and dumped to `backups/pg_dump_locked_20261030-101257.dump`. `backups/pg_dump_pre_drop_20261021-104925.dump` is kept until SOI/BFZ are relisted. Dumps are git-ignored. Restore with `docker exec -i mtg_postgres pg_restore -U mtg_admin -d mtg_inventory --clean < backups/<file>.dump`.

11. **Rebuild, Reports & Archive**:
   - `python -m station.import_live_inventory --inventory-csv <export>`: fresh import of a ManaPool inventory export against the Scryfall mirror and Set/Box map. Previews by default; `--rebuild` drops and recreates the inventory tables atomically (take a `pg_dump` first).
   - `python -m tools.token_validation_report`: read-only report of tokens filed in set sections, non-tokens in token sections, and rows missing from the mirror.
   - `python -m tools.special_cases_report --inventory-csv <export>`: printable check sheet of unusual cards (combos, emblems, helper cards, promos, accent/symbol names, same-name printings, The List) at their planned locations.
   - `archive/audit_inventory.py`: one-time audit that assigned boxes to unmapped sets and produced the original token extraction walk sheet (finished).
   - `archive/hashing_engine.py`: early scanner work; not part of the current workflow.

---

## Quick Start

### 1. Environment Setup
```bash
# Activate virtual environment
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 2. Start PostgreSQL and Initialize the Schema
```bash
docker compose up -d
python -m station.db   # runs schema.sql (idempotent: re-run after an update that adds tables, e.g. picked_orders)
python -m station.scryfall_mirror refresh
```

### 3. Configure Environment (`.env`)
```ini
DB_HOST=localhost
DB_PORT=5432
DB_NAME=mtg_inventory
DB_USER=mtg_admin
DB_PASS=password
SCRYFALL_USER_AGENT=mtg_scanner/1.0

# Optional: For live ManaPool API integration
MANAPOOL_EMAIL=your_email@example.com
MANAPOOL_API_TOKEN=mpat_your_token_here

# Optional: live (default when unset) or dev; see "Development Mode" below
MTG_MODE=live

# Optional: CUPS printer for pick sheets and packing slips (`lpstat -p` lists the names)
SHEET_PRINTER=Brother_HL_L2340D_series
# Optional: store name on packing slips (logo: config/store_logo.png, git-ignored)
STORE_NAME=Your Store Name

# Pushover phone notifications (optional; both are needed)
PUSHOVER_APP_TOKEN=
PUSHOVER_USER_KEY=
```

### 4. Launch the Curses TUI
```bash
python tui.py
```
The header shows `LIVE` or `DEV MODE`. The TUI refuses to start if the mode and `DB_NAME` don't match.

### Development Mode (Scanning Station Work)
Scanning-station development runs on a copy of the live database and never touches the store:
```bash
# On the database host: copy the live database into mtg_inventory_dev (live is only read)
python -m tools.dev_db refresh            # --replace to overwrite an existing copy
python -m tools.dev_db status             # sizes and inventory totals of both databases
```
A dev checkout (for example on the Pi) sets `MTG_MODE=dev` and `DB_NAME=mtg_inventory_dev` in its `.env`, plus `DB_HOST` set to the database host's address. On the home computer, leave `.env` on live (the nightly snapshot cron uses it) and start dev runs with the settings on the command line:
```bash
MTG_MODE=dev DB_NAME=mtg_inventory_dev python tui.py
```
Dev mode:
- refuses to open the live database (`mtg_inventory`)
- refuses every ManaPool write; catalog, price and inventory reads, previews and dry runs still work
- writes intake sheets, exports and audit files under `dev/` (git-ignored), never into the live `intake/`, `exports/` or `audits/`
- writes no ManaPool upload CSVs, and marks every pick and pull sheet "DEV MODE ... Do not pull cards from it"

ManaPool writes also need the live database in live mode, so a copy or test database can never be pushed to the store. In dev mode, don't do anything to the store's boxes: dev sheets describe the copy, not the shelves.

---

## Command-Line Usage (CLI)

### Intake Sheets
```bash
# Build a sheet for one set (or resume its unfinished one); --foil for a foil-only sheet
python -m station.intake_sheet new SOI
python -m station.intake_sheet new SOI --foil --fresh   # --fresh: start another even if one is unfinished

# Sheets waiting to be ingested, and re-pricing one (keeps counts and hand-edited prices)
python -m station.intake_sheet list
python -m station.intake_sheet refresh intake/intake_SOI_2026-11-02.csv
```

### Ingest ManaPool Set Batch
```bash
# Ingest batch (box auto-resolved per set, next section auto-allocated)
python -m station.csv_pipeline ingest intake/intake_SOI_2026-11-02.csv

# Force a specific box
python -m station.csv_pipeline ingest batch.csv --box M18

# Ingest and add the batch to the live ManaPool listings
python -m station.csv_pipeline ingest batch.csv --push-api
```

### Relocate Set Between Boxes (Box Shuffle)
```bash
# Move every section of BLC to box M20 (shows what will move, then asks y/n)
python -m station.csv_pipeline relocate --set BLC --target M20

# Move every token chunk to a new box, without the confirm prompt
python -m station.csv_pipeline relocate --set TOKENS --target M20 --yes
```

### Pull Cards for a Personal Collection
```bash
python -m station.collection_pull search "lightning bolt"
python -m station.collection_pull pull "Lightning Bolt" --qty 4
python -m station.collection_pull pull --decklist mydeck.txt
python -m station.collection_pull pull --decklist mydeck.txt --force   # pull even if open orders cannot be checked
```

### Reprice
```bash
python -m station.repricer run --preview     # plan and report only
python -m station.repricer run               # drift check, review, confirm, push, verify
python -m station.repricer sync [--apply]    # compare / copy live ManaPool prices into the database
python -m station.repricer reviews [--decide]  # list / decide saved price reviews
python -m station.repricer snapshot          # record today's price history (nightly via cron)
python -m station.nightly_reprice            # nightly run: live pushes, or report only in shadow mode
python -m station.nightly_reprice undo exports/nightly_<stamp>_undo.csv   # put a night's old prices back
python -m tools.reprice_replay               # replay price history against the nightly limits (reads only)
python -m station.repricer pin --set CMR --number 123 [--foil] [--price 2.50]
```

Nightly jobs (crontab): price history, the stock check (reads only), then the nightly repricer (live: pushes prices; run `python -m station.db` once first to create its review table):
```
0 3 * * * cd /home/bbrown/mtg_scanner && venv/bin/python -m station.repricer snapshot >> exports/snapshot.log 2>&1
10 3 * * * cd /home/bbrown/mtg_scanner && venv/bin/python -m station.stock_check >> exports/stock_check.log 2>&1
20 3 * * * cd /home/bbrown/mtg_scanner && venv/bin/python -m station.nightly_reprice >> exports/nightly_reprice.log 2>&1
```

### Physical Audit
```bash
python -m station.audit generate [--full-sets SOI] [--skip-counted-days 30]
python -m station.audit generate --needs-count [--sets CMR NEO]
python -m station.audit apply audits/audit_2026-10-19.csv
python -m station.audit push             # dry run against live ManaPool
python -m station.audit push --send      # push differing quantities, then read back
```

### Browse Physical Inventory
```bash
python -m station.csv_pipeline list
python -m station.csv_pipeline list --box M1
```

### Run Order Fulfillment Picklist
```bash
# Pick sheet for every live order waiting to ship; deducts them as it is built
# (recorded in picked_orders; already-picked orders are skipped)
python -m station.pull_list_optimizer --api
python -m station.pull_list_optimizer --api --order 750676-2640391   # only this order (repeatable)
python -m station.pull_list_optimizer --api --preview                # look only: nothing deducted
python -m station.pull_list_optimizer --api --print                  # also print the sheet and packing slips
python -m station.packing_slip                                       # packing slips again (orders waiting to ship)

# Lost sheet: reprint deducted orders still waiting to ship (deducts nothing)
python -m station.pull_list_optimizer --reprint

# Database vs ManaPool quantities (reads only; nightly from cron)
python -m station.stock_check

# Picklist CSV (not recorded in the order ledger: deduct a CSV only once)
python -m station.pull_list_optimizer picklist-<date>.csv
python -m station.pull_list_optimizer picklist-<date>.csv --commit
```

### Fulfilling an Order
ManaPool lowers the live quantity as soon as an order is placed. The database follows when the order's pick sheet is built. Until then, anything that pushes database totals would list the sold copy again.

1. **Pick sheet.** TUI [3] (or `python -m station.pull_list_optimizer --api`). It deducts the sheet's orders as it builds the sheet; there is nothing to confirm afterwards. Answer `y` to "Print now?": the pick sheet prints, then one packing slip per order (or print `exports/pick_sheet_<date>_<time>.pdf` yourself and the slips with `python -m station.packing_slip`). Orders deducted earlier are listed as "already picked", not as picks; if that sheet was lost, answer `y` when [3] offers to reprint it. Lines marked missing are not in stock: find the card or cancel that item on ManaPool (the missing lines were not deducted).
2. **Pull and pack.** Walk the sheet top to bottom; bold rows pull more than one copy or a foil. Each packing slip carries its order's letter from the sheet; fold it in thirds on the dashed line so the address shows in the envelope window.
3. **Ship and mark shipped on ManaPool.** Once marked shipped, the order leaves the `needs_shipping` list.
4. **Check (automatic).** The nightly stock check confirms the database still matches ManaPool; the TUI header turns red if not, and [7] lists the products. If an order is cancelled after its sheet was built, put the card back and count it with the physical audit (`python -m station.audit generate`, then `apply`); until then the check shows it as ManaPool higher.

The ledger table is created by `python -m station.db`. Until it exists, [3] refuses live orders; `--api --preview` still builds a sheet, marked "NOT deducted".

---

## Running Automated Tests
```bash
python -m unittest discover -s tests -v
```
The integration tests run against a separate `mtg_inventory_test` database (override with `TEST_DB_NAME`), which they create and reset themselves; the live database is never touched.

---

## Known Limitations
- **ManaPool combo names:** a combo token's displayed name comes from Scryfall's face order, which can differ from ManaPool's product name (e.g. ZNR `5-10`).
