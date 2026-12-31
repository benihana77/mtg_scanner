Master Design Document & Technical Specification (v2)
> **Target Audience:** LLM Coding Agents (Cursor, Claude Code, GitHub Copilot) & Systems Engineers  
> **Project:** Custom MTG Card Scanning & Inventory Management Station  
> **Repository:** `benihana77/mtg_scanner`
---
🤖 Prompt Engineering Directives for LLM Coding Agents
When executing tasks within this repository, all LLM coding agents MUST adhere to the following operational directives:
Role & Mindset: Act as a Senior Systems and Computer Vision Engineer specializing in embedded Linux (Raspberry Pi), real-time OpenCV processing, FastAPI, and PostgreSQL database pipelines.
Hardware-First Constraint Rule: DO NOT attempt to replace physical hardware constraints (e.g., cross-polarization, a solid-colour scanning mat, pre-sorted batches) with complex machine learning or auto-grading algorithms. Software design MUST assume fixed lighting and NM (Near Mint) condition hardcoding.
Incremental Execution: Implement features step-by-step according to Section 8 (Implementation Roadmap). Do not refactor unrelated files or modules unless explicitly instructed.
Code Quality Standards:
Write clean, production-grade Python 3.12+ code.
Enforce strict type hints (`typing` module) across all function signatures.
Include clear docstrings (Google style) for all classes, methods, and API routes.
Maintain defensive error handling, specifically for camera feed drops, Scryfall API rate limits, and database connection retries.
Database Integrity: Do not modify table schema definitions or column names without explicit instructions. Strictly preserve the schema specified in Section 6.
---
1. Project Overview & System Philosophy
This project defines a custom, hardware-anchored Magic: The Gathering (MTG) card scanning and inventory listing system designed to streamline bulk card cataloging for a ManaPool storefront.
Core Philosophy
Commercial scanning apps often bottleneck high-volume bulk processing due to foil glare, set misidentification, and reliance on touchscreen interactions. This project replaces software complexity with physical environment controls and targeted scope bounds:
Glare Elimination: Cross-polarized lighting cancels reflections physically rather than in software.
Search Space Reduction: Matching is scoped exclusively to the stored image hashes of the one set being scanned (about 300–500 printings).
Human-in-the-Loop Velocity: A physical USB numpad allows instant quantity entry and visual confirmation without taking hands off the card stack.
Physical Fulfillment Efficiency: Location-aware inventory indexing enables optimized, sequential order pull lists that eliminate physical warehouse backtracking.
Operational Constraints & Assumptions
Condition: All scanned cards are assumed to be Near Mint (NM). Automated condition grading is explicitly out of scope.
Batching: Cards are pre-sorted by set and alphabetized by hand before scanning; one scan session covers one set. Foils go in the same stack as their non-foil copies (one session is one set, both finishes); the operator marks each foil on the numpad, since the polarizers hide foil shine. Tokens, non-English cards and anything else not in the set's catalog go to a set-aside pile.
Identical Stacks: The workflow handles consecutive identical cards (e.g., 10+ copies of the same card) via manual quantity selection on a numpad, avoiding frame-differencing failure modes.
---
2. Hardware Architecture & Rig Specifications
Component	Specification	Technical Function
Compute Node	Raspberry Pi 4, 4 GB (two owned: one for the station, one kept as a spare with a copy of the station's SD card), current Raspberry Pi OS 64-bit, on the official 5.1V 3A USB-C supply, mounted on the back of the Touch Display 2 with a heatsink and small fan (a full case only if M3a shows it throttling). No Pi 5 is owned: if the Pi 4 still misses the speed target (Section 4) after tuning (e.g. finding the card in a low-resolution preview stream and hashing only the full-resolution crop), or the kiosk browser struggles, a Pi 5 is bought then; the code is unchanged, but it needs its own camera cable (22-pin to 15-pin) and a 5A supply	Runs the camera, matching, the station web app (FastAPI) and the full-screen browser showing it
Camera Module	Raspberry Pi Camera Module 3 Standard (12MP Sony IMX708, autofocus, 75° FoV), on the Pi's CSI port (`picamera2`). On order; all camera code is designed for this module. The owned Camera Module 2 NoIR (no IR filter, so its colours are off under normal light) is not used for the photo library or tuning	Faces down inside a short piece of 2-inch PVC pipe (about 60 mm across), which the stand clamps and the ring light clamps around; lens about 7–8 inches above the mat (tuned in M3b). Connected by a 500 mm 15-pin camera cable (the 200 mm one it ships with is too short)
Illumination	iFixes iL37 polarized microscope ring light (chosen 2026-12-30): 96 LEDs, about 82 mm across, built-in polarizer with a 360° rotatable analyzer, clamps onto 45–64 mm (the PVC tube). Powered from its own USB wall plug, not the Pi (the Pi 4's USB ports share 1.2 A). On arrival: checked for flicker when dimmed (phone camera: dark rolling bands) and for glare cancelling on a foil card; returned if either fails. Built for a microscope's short working distance, hence the 7–8 inch height	Surrounds the camera lens to provide direct, uniform lighting
Optics / Polarization	The iL37's own polarizer (over the LEDs) and analyzer (in front of the lens); no separate film	The analyzer is rotated until it is crossed with the polarizer, cancelling glare. This also hides foil shine, so foil status is set by the operator (Section 5)
Scanning Bed	Plain matte medium-green playmat, about 24 × 14 inches (solid colour, no print or contrasting stitched edge), being ordered with the ring light; mid-grey is the fallback. Chosen 2026-12-29 instead of black: NEO and most modern sets have black borders, which vanish on a black mat	The card is found by its colour distance from the mat, so black and white borders both stand out (Section 4). Matte, so the polarizers keep glare off it
Operator Screen	Raspberry Pi Touch Display 2 (7-inch, 720×1280, DSI), owned	Shows the station web page full screen; touch handles session setup, review and listing
Input Controller	USB numpad (21-key: the standard 17 keys plus Esc, Tab, Backspace and Fn), owned	Quantity entry, confirmation, foil, search and undo while scanning (Section 5)
Copy Stand	The user's benchtop test rig, height set with clamps; the numpad is not fixed to it	Holds the camera tube and ring light level and still over the mat
Database Host	The home computer (VM at 192.168.0.159, DHCP address to be reserved in the router), PostgreSQL in Docker	The Pi connects to it over the home network; over the internet later through a private VPN (e.g. Tailscale), never an open port
Approved budget: about $150–200 for the rig on top of the camera (about $25); prices to be checked before buying. Shopping list agreed 2026-12-30: the iL37 ring light, a 500 mm 15-pin camera cable, a Pi 4 heatsink and fan kit, the green mat and a short length of 2-inch PVC pipe. Not bought: a Pi 5 (decided by M3a), a light shroud (added only if room light turns out to matter), a case.
---
3. Repository File Structure & Module Map
```text
benihana77/mtg_scanner/
├── .gitignore               # Git ignore configuration (Python, Docker, DB files, generated data)
├── docker-compose.yml       # PostgreSQL container deployment
├── tui.py                   # Curses terminal UI over the interim workflow (python tui.py)
├── station/                 # Daily tools + shared library (python -m station.<module>)
│   ├── __init__.py          # Repository paths (ROOT, config/, Set/Box map)
│   ├── schema.sql           # Canonical DDL for scryfall_cards / inventory / price_history / price_pins (see Section 6)
│   ├── db.py                # PostgreSQL connection management & parameterized queries
│   ├── mode.py              # Dev/live mode guard: dev never opens the live database or writes to ManaPool
│   ├── scryfall_mirror.py   # Local Scryfall mirror: bulk refresh, set/number + token-combo resolution
│   ├── manapool_client.py   # ManaPool API v1 client (orders, inventory push, price feed)
│   ├── intake_sheet.py      # Intake sheets: one set's ManaPool catalog as a priced CSV to count
│   ├── csv_pipeline.py      # ManaPool CSV intake, box/section allocation, relocation
│   ├── pull_list_optimizer.py # Order ingestion, location optimization & printable pick sheet generator
│   ├── pick_sheet_pdf.py    # PDF pick sheets: banded rows, bold rows, repeated header, page numbers
│   ├── printing.py          # Sends sheets to the printer named by SHEET_PRINTER (CUPS lp)
│   ├── packing_slip.py      # Packing slips at ManaPool's slip positions (address in the envelope window)
│   ├── stock_check.py       # Nightly check: database vs ManaPool quantities (reads only)
│   ├── collection_pull.py   # Search / pull cards (or a decklist) for a personal collection, then sync ManaPool
│   ├── repricer.py          # Repricer: ManaPool market-data pricing, risers, price history snapshots, pins
│   ├── audit.py             # Physical audit: count sheets, count import, ManaPool quantity push
│   └── import_live_inventory.py # Fresh import of a ManaPool export against scryfall_cards (preview, or --rebuild)
├── scanner/                 # Scanning station (Sections 4–5); M1 matching and M2 web app built, Pi camera backend (M3a) [PLANNED]
│   ├── __init__.py          # Settings (config/scanner.toml) and the image cache path
│   ├── images.py            # Scryfall image URLs, image versions, download cache (cache/scryfall/, git-ignored)
│   ├── phash.py             # Whole-card pHash (256-bit default, 64-bit compared), normalized size and trim
│   ├── detect.py            # Card found by colour distance from the mat, line-fitted corners, perspective warp
│   ├── match.py             # In-memory set index, Hamming ranking, matched / ambiguous / no-match / no-card
│   ├── hashes.py            # card_hashes: set preparation (prepare / status CLI) and loading a set's index
│   ├── synth.py             # Synthetic camera frames for testing (mat, tilt, rotation, glare, blur, cast, noise)
│   ├── evaluate.py          # Whole-set matching evaluation on synthetic frames, report under dev/scanner/
│   ├── camera.py            # Camera interface; FileCamera plays a folder of frames (PiCamera added in M3a)
│   ├── fakedeck.py          # Builds fake-camera decks (frame folders) from synthetic frames
│   ├── still.py             # Card-settled / mat-empty detector over successive frames
│   ├── shelf.py             # Shelf-order check of a session's confirmed cards
│   ├── session.py           # Scanning session: catalog, pending card, entries, undo, totals, session file
│   ├── confirm_log.py       # Append-only confirm log and saved crops (dev/scanner/, git-ignored)
│   ├── station.py           # Station web app (FastAPI): camera worker, WebSocket state, MJPEG view, /api/timings
│   ├── timing.py            # Step timings and Pi health (temperature, throttling) for the M3a speed test
│   ├── bench.py             # Speed test of the pipeline on a deck folder (python -m scanner.bench)
│   └── static/              # Station page (plain HTML/JS/CSS)
├── deploy/pi/               # Station Pi (M3a): setup.sh, systemd unit, kiosk browser, README with the steps
├── tools/                   # Occasional reports and maintenance (python -m tools.<module>)
│   ├── dev_db.py            # Development copy of the live database (mtg_inventory_dev)
│   ├── token_validation_report.py # Read-only report of tokens / non-tokens filed in the wrong place
│   └── special_cases_report.py    # Printable check sheet of unusual cards at their planned locations
├── archive/                 # Finished one-time code, kept for reference
│   ├── audit_inventory.py   # One-time audit: unmapped set assignment + token extraction sheet
│   └── hashing_engine.py    # [STUB] pHash helper only; camera/OpenCV capture not yet implemented
├── tests/                   # unittest suites (python -m unittest discover -s tests)
└── config/
    ├── repricer.toml        # Repricer settings (adjustment, floor, review limits, riser thresholds)
    ├── scanner.toml         # Scanner settings (mat colour, detection, method, candidates, no-match and ambiguity cutoffs)
    └── set_box_map.csv      # Set -> physical box (M1..M19) mapping
```
Module Responsibilities
`station/db.py`: PostgreSQL connection management and parameterized queries against `scryfall_cards`, `inventory`, `price_history` and `price_pins`; `python -m station.db` initializes the schema from `station/schema.sql`. Every connection first passes `mode.ensure_db_allowed`.
`station/mode.py`: Dev/live mode from `MTG_MODE` (`live` when unset; `dev`). Dev mode refuses the live database (`mtg_inventory`) on every connection and refuses every ManaPool write; ManaPool reads still work. A ManaPool write also needs the live database in live mode, so a copy or test database can never be pushed to the store. Front ends (the TUI now, the station later) refuse to start unless mode and database match both ways, and show the mode in their header. Writes are blocked in `manapool_client` at its two senders: `_request` (every non-GET request) and `push_inventory_batch`. Generated files are kept apart (`mode.data_dir`): dev mode writes intake sheets, exports and audit files under `dev/` (git-ignored), so a dev sheet is never offered for live ingest and dev files never replace live ones (pick sheets, `audits/needs_count.csv`). Dev mode writes no ManaPool upload CSVs (ingest, personal-pull fallback), pick sheets printed in dev mode carry a black "DEV — NOT REAL ORDERS" banner on every page, and personal pull sheets start with a "DEV MODE ... Do not pull cards from it" line. `archive/audit_inventory.py` (rewrites `config/set_box_map.csv`) refuses to run in dev mode.
`station/scryfall_mirror.py`: Downloads Scryfall's "Default Cards" bulk file and upserts it into `scryfall_cards` (`refresh`; `status` shows size and age). Run manually (CLI or TUI [8]) before an intake that contains a new set. Also resolves ManaPool set + collector numbers, including double-sided token combos.
`station/manapool_client.py`: ManaPool API v1 client. Reads orders waiting to ship (`GET /seller/orders?needs_shipping=true`, cursor-paged; only line items are kept, never buyer data), and full orders for packing slips only (`fetch_order_details`: returns the shipping address and totals, which `packing_slip` prints and never keeps), the seller's live inventory (cursor-paged) and the public price feed. Writes through `POST /seller/inventory/product` in batches of 2,000 with 429/Retry-After retries: quantity-only pushes (`price_cents: null`), price-only pushes (`quantity: null`), full pushes (database total + price, used by `push-one`, which can also create a listing), additive intake pushes (`push_added_stock`: live quantity read just before sending + the batch, then read back; the database total is not used because a copy that sold but has not been picked is already off the live listing), and the matching removal push for personal pulls (`push_removed_stock`: live − pulled, quantity only, never below 0, unlisted products skipped, read back). Also looks up catalog products by Scryfall ID or product ID through the public `GET /products/singles` (100 IDs per request, in stock or not). `build_inventory_payload` fails if database totals cannot be read rather than falling back to per-item quantities. CLI: `test`, `preview-push` (dry run, optional `--baseline` export), `push-changed` (quantity only, `--baseline` required), `push-one`.
`station/intake_sheet.py`: Builds intake sheets, replacing the manual "Export Catalog" download from the ManaPool website. One set per sheet (small batches), NM English only, non-foil or foil-only; tokens are excluded (a token-only set code is refused). Cards come from `scryfall_cards` (a set missing from the mirror stops the build), products and prices from `GET /products/singles`; mirror cards without a matching product are listed. `price` is pre-filled with the repricer rule (floor for cards with no data), honoring pins and the no-self-undercut rule for products already in stock. Same columns as the website export, all cards at quantity 0, in `intake/` (git-ignored) with a hidden sidecar holding the pricing time and pre-filled prices; refreshing a sheet more than 24 h old replaces only prices not edited by hand. CLI: `new`, `refresh`, `list`. The TUI [N] count screen fills quantities in shelf order, saving on every change, then offers to ingest.
`station/csv_pipeline.py`: Interim intake from ManaPool set CSVs until the scanner exists: box/section allocation, `TOKEN-n` chunks, upload CSV, relocation ("box shuffle": a whole set, or every `TOKEN-n` chunk, to another box) and inventory listing. The optional API push adds the batch to the live listings (`push_added_stock`) and syncs the database's listed price to what reads back. An ingested sheet in `intake/` moves to `intake/ingested/` so it cannot be ingested twice.
`station/pull_list_optimizer.py`: Fetches ManaPool orders waiting to ship (API) or reads a picklist CSV, resolves each line to its physical location (foil matched to foil), sorts the picks along the walking route and writes a PDF pick sheet (`build_pick_sheet` builds its contents, `pick_sheet_pdf` draws it, TUI [3] offers to print it through `printing`). Live orders are deducted as their sheet is built (`--api`; `--preview` builds one without deducting; `--order` limits it to given labels): the deduction runs first and the sheet, whose header says whether it was deducted, is written only after it succeeds. Each live order is deducted once: the deduction and its `picked_orders` ledger row are one transaction (`INSERT ... ON CONFLICT DO NOTHING`, so a second run or a stale sheet deducts nothing), and recorded orders are listed as already picked instead of being picked again. A lost sheet is reprinted from the ledger for deducted orders still waiting to ship (`--reprint`, offered by TUI [3]), at each row's current location, deducting nothing. Sheet files carry the time, so none is overwritten. Picklist CSVs have no order IDs: they are deducted only when confirmed (`--commit`, TUI [4]) and are not ledgered. Without the ledger table, live deductions are refused.
`station/stock_check.py`: Compares every product's database total with its live ManaPool quantity, allowing for orders waiting for a pick sheet (sold, not yet deducted); anything else is drift (a sale shipped without its sheet, a cancellation, a one-sided edit). Reads only. Runs nightly from cron and on TUI [7]; the latest result (`exports/stock_check.json`) is the TUI header's second line (red on drift or failure, yellow when over 36 hours old).
`station/collection_pull.py`: Pulls cards out of store inventory for a personal collection or deck (CLI and TUI). Picks the cheapest in-stock printing, oldest section first, or exactly the row chosen in a TUI search. Holds back copies needed by ManaPool orders waiting to ship, except orders already in `picked_orders` (their copies are already out of the database); if the orders cannot be fully checked (API error or no credentials) nothing is pulled unless forced. Deducts on confirmation, then takes the pulled copies off ManaPool with `push_removed_stock` (live − pulled, price untouched, read back) for only the affected products; it never pushes the database total, which would re-list a sold but unpicked copy. If the push is unavailable or fails it writes a CSV of absolute quantities instead (live − pulled when live was read, otherwise database totals with a warning). Pulled cards are not tracked; returns go back through normal intake.
`station/repricer.py`: Market-data repricer, price history snapshots and pins (see Section 6).
`station/audit.py`: Physical audit: walk-order count sheets, count import (`.csv`/`.xlsx`) with a location check, applied-count log, and quantity-only ManaPool push with read-back.
`station/import_live_inventory.py`: Fresh import of a ManaPool inventory export (`--inventory-csv`, required) against `scryfall_cards`, using the Set/Box map to assign boxes (preview by default, `--rebuild` to write). Also holds the shelf-order sort keys used by intake and pulls.
`tui.py`: Keyboard-driven terminal front end: intake sheets and count screen [N], intake, pick sheets (API or CSV), browsing, relocation, diagnostics and the stock check [7], mirror refresh, personal pulls, repricing [R] and pins [P]. Shows the mode (LIVE / DEV MODE) and the latest stock check in its header and refuses to start unless the mode and database match (`mode.check_pairing`).
`tools/dev_db.py`: `refresh` copies the live database into `mtg_inventory_dev` (pg_dump | pg_restore inside the `mtg_postgres` container; the live database is only read; `--replace` to overwrite an existing copy). `status` shows both databases and whether the Pi's login exists. `pi-login --db-host <address> --write-env dev/pi.env` creates the Pi's own login `mtg_station` (or gives it a new password) and writes the Pi's `.env` (dev mode, the dev copy, that login, no ManaPool or Pushover keys): it is no superuser, gets CONNECT and table read/write on `mtg_inventory_dev` only (with default privileges for tables made later, such as `card_hashes`), and CONNECT on every other database, the live one included, is revoked from PUBLIC (`mtg_admin` is a superuser, so the TUI and cron jobs are unaffected). `refresh` re-grants it on each fresh copy. Run on the database host.
`tools/token_validation_report.py`, `tools/special_cases_report.py`: Read-only reports used during the token clean-up; kept for re-checks.
`archive/audit_inventory.py`: One-time audit that assigned boxes to unmapped sets and produced the token extraction walk sheet (finished; not maintained).
`archive/hashing_engine.py`: Stub with a single perceptual-hash helper, replaced by `scanner/phash.py` (which does not use `imagehash`).
`scanner/` (M1): `python -m scanner.hashes prepare <SET>` hashes a set's non-token printings from Scryfall's `normal` front-face images into `card_hashes` (only rows whose method or image version changed; `--force` redoes all; `status` counts them). `python -m scanner.evaluate <SET>` makes synthetic frames of every printing from its `large` image (so a test never matches a card against its own pixels) on green, grey and black mats at mild, moderate and harsh levels, matches them with every method, and writes a report and per-frame CSV to `dev/scanner/` (`--quick`: one moderate green frame per printing; `--save-frames N` keeps some frames to look at). Needs `numpy` and `opencv-python-headless`. `tools/dev_db.py refresh --replace` rebuilds the dev database from live, which has no `card_hashes` until M6, so sets are prepared again afterwards (from the image cache, without downloading).
`docker-compose.yml`: Provisions the persistent PostgreSQL instance.
---
3a. Physical Storage Model
Boxes: Storage boxes are labelled `M1`–`M19`. Each set is assigned to one box via `config/set_box_map.csv`; brand-new sets are assigned at intake by operator prompt.
Sections: Within a box, each set is split into append-only sections (`Sec-1`, `Sec-2`, …). Every intake batch for a set becomes the next section, alphabetized by card name and indexed `1..N`. Shelf order: names are compared case- and accent-insensitively (Éomer files under E; leading symbols like `+2 Mace` file first), and same-name printings go in numeric collector-number order, so the regular printing comes before showcase/other variants. Existing sections are never re-sorted. No divider slips are printed.
Box shuffle: when a box runs out of room, a whole set moves to another box (TUI [6], or `python -m station.csv_pipeline relocate --set BLC --target M20`). The operator gives only the set code and the target box, sees what will move (sections, rows, copies, current box or boxes, and whether the target is a new box) and confirms. Every section of the set moves in one transaction; section labels and index numbers stay the same, so the shelf order inside each section is unchanged. Sections are not moved one at a time. Only `box_label` changes: box location is local and is never sent to ManaPool. The move is refused if one of the set's section labels is in two boxes, because it would merge two sections. `config/set_box_map.csv` is not updated: later intake finds the set's box from inventory, so new sections follow the move.

Box labels are upper case (added 2026-12-14). SOS was intaken into a box typed `m19`, which sorted as a separate box after M19 on pick sheets; its 70 rows were moved to M19 with Box Shuffle and SOS was added to `config/set_box_map.csv`. Every writer now upper-cases the label (`db.normalize_box_label`: the new-set prompt, a box override, Box Shuffle's target, the set/box map and the rebuild import), and the `inventory_box_label_upper` CHECK refuses anything else; `schema.sql` upper-cases existing labels once before adding it.
Special sections (box M19): `PROMOS` holds standalone promo sets (unchanged by the token design below).
Tokens (approved design):
- Detection: a card is a token if and only if its Scryfall `layout` (from `scryfall_cards`) is `token`, `double_faced_token` or `emblem`. No set-code or name heuristics. Art Series cards are not sold and get no special handling.
- Set code: tokens keep their real set code (`TMOM`, `DDR`, `TCMR`, …), so orders still resolve on set + collector number.
- `TOKENS` pseudo-set: all tokens behave as one set named `TOKENS`. Each intake batch's tokens, from any set, become one new append-only chunk with the next section label `TOKEN-1`, `TOKEN-2`, …, alphabetized by name → set code → collector number. A batch with no tokens creates no chunk.
- Token box: resolved like any set's box: from existing `TOKEN-n` rows in the database, else the `TOKENS` row of the Set/Box map (currently `M19`), else an operator prompt. Relocating `TOKENS` moves every `TOKEN-n` chunk, from whatever box it is in, to the target box, keeping section labels and indexes. A token row never moves with its real set code (relocating `MOM` leaves `MOM`-coded tokens in their chunk).
- Double-sided token combos: ManaPool sells each double-sided token pairing as one product whose collector number joins the faces (`8-11` = front #8 / back #11 in the row's set; `17-TMOM-10` = front #17 in the row's set / back TMOM #10). Scryfall lists each face as a separate card, so a combo is stored as `inventory.scryfall_id` (front) + `inventory.back_scryfall_id` (back). Resolution order for a ManaPool set + number: (1) exact mirror match; (2) parse `front-back` / `front-SET-back` and resolve both faces; (3) if both faces are the same Scryfall card (e.g. `18-18`) and it is a `double_faced_token`, use that single card with no back; (4) otherwise refuse and list. A combo is a token if its front face is. Combos are sorted by ManaPool's product name, because ManaPool's name order does not always follow its number order (e.g. ZNR `5-10` is named "Construct // Drake" but #5 is the Drake).
- Singles only: import and intake only take `product_type = mtg_single` rows; other product types are skipped and counted in the summary.
- Unknown layout at intake: cannot occur. Every resolved card has a Scryfall layout; a row missing from the mirror stops the whole intake (nothing is written) and is listed, so the operator refreshes the mirror or fixes the CSV and re-runs.
Token clean-up (one-time, completed 2026-10-19):
1. Wipe the provisional Oct 7 MOM `Sec-2` test rows (box M18) from the database.
2. Validation report against the current database: a text walk sheet (box → set → section → index) plus CSV listing (a) tokens sitting in set boxes and (b) non-tokens sitting in `TOKENS`. Report only; it moves nothing.
3. Operator verifies and moves cards by hand. `tools/special_cases_report.py` prints a check sheet of every unusual card (combos, emblems, helper cards, promos, meld names, symbol/accent names, same-name printings in text order, The List) at the box / section / index the fresh import will assign.
4. Fresh import (`python -m station.import_live_inventory --inventory-csv <export> --rebuild`; preview without the flag) from the Sept 27, 2026 audited ManaPool export (since removed from the repository) with real Scryfall IDs and the `layout` rule, using the shelf sort order above: one alphabetized `Sec-1` per set plus `TOKEN-1`, together with a list of sets that need physical re-sorting (sets that had several sections or gain/lose tokens).
Inventory reconciliation (October 2026, completed):
- Quantity drift between ManaPool and the database was traced to a SortSwift sync overwriting ManaPool quantities; the SortSwift token was revoked.
- A physical audit (`station/audit.py`) counted drifted, sampled and $1+ listings; counts matched the database except in SOI and BFZ. SOI and BFZ were dropped from the database and set to 0 on ManaPool for a clean relist (pending; product list in `audits/dropped_sets_2026-10-21_SOI_BFZ.csv`, rows in `backups/pg_dump_pre_drop_20261021-104925.dump`).
- The remaining 828 uncounted listings were counted and pushed. On 2026-10-30 ManaPool and the database matched exactly and the database was declared final (`backups/pg_dump_locked_20261030-101257.dump`).
---
4. Computer Vision & Perceptual Hashing Pipeline (planned: built in M1 against distorted Scryfall images, tuned on real photos in M4, `scanner/`)
```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│ Camera Capture  │ ──> │ Still Card +     │ ──> │ Perspective Warp    │
│ (Pi Camera 3)   │     │ Contour Detection│     │ & Normalized Crop   │
└─────────────────┘     └──────────────────┘     └─────────────────────┘
                                                            │
                                                            ▼
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│ Station Screen: │ <── │ Hamming Distance │ <── │ Perceptual Hash     │
│ Match+Candidates│     │ Rank (one set)   │     │ (whole card)        │
└─────────────────┘     └──────────────────┘     └─────────────────────┘
```
Reference Hashes: stored in the `card_hashes` table (Section 6, created in M1), one row per printing (front face only: cards are sorted and placed by their front face), keyed by Scryfall ID, with the matching-method version and the Scryfall image version each hash came from. The first session of a set that has no hashes downloads that set's Scryfall images (about 110 KB each: about 57 MB for NEO's 515 printings, roughly 1–2 minutes including hashing, once per set) and stores the hashes, with a progress bar on the station screen. Later sessions load them in one query (32 bytes a printing: about 16 KB for NEO) and keep them in memory. Only rows whose method or image version changed are recalculated. The home computer can prepare a set ahead of time from the CLI and keeps a git-ignored image cache for development; the station keeps no image copies (the browser loads match images from Scryfall's image server and caches them).
Frame Capture: `picamera2` video feed from the Camera Module 3 (backend built in M3a). Until then a fake camera backend reads image files through the same interface (M1–M2).
Still-Card Detection: a match is attempted once a card has sat still on the mat. After each confirm, the next match is armed only after the mat has been seen empty, so one card cannot be counted twice and two identical cards scanned one after the other are both counted.
Card Boundary Detection (built in M1, `scanner/detect.py`): on a copy of the frame scaled to 768 px wide (`detect_width`; 1152 until M3a, lowered for the Pi 4's speed), each pixel's colour distance from the mat colour (`[mat]` in `config/scanner.toml`; set in M3b by sampling the empty mat under the ring light) is thresholded (Otsu's method, capped by the mat's own spread so a frame colour close to the mat cannot split the card). The largest card-sized blob is reduced to four sides, a line is fitted to each side away from the rounded corners, and the corners are where neighbouring lines meet. The mat is a solid medium green (Section 2): on synthetic frames the corners land within about 1–3 px on green and grey mats, while on a black mat the black border cannot be told from the mat and the art box is found instead.
Perspective Transformation: 4-point transform of the full-resolution frame to the normalized card size, 488 × 680 (Scryfall's `normal` size). Cards are always placed upright, so the crop is hashed one way only.
Image Hashing & Lookup: perceptual hash (pHash, 256 bits: method `phash16-v1`; the 64-bit `phash8-v1` is kept for comparison) of the whole card after trimming 2.5% from each side (inside the black border, so the rounded corners are left out and the bottom text line stays in for a possible collector-number check), ranked by Hamming distance against the session set's hashes; the best match and the next candidates go to the station screen. A best distance above `no_match_distance` is "no match in this set"; a best match closer than `ambiguous_gap` to a printing with another name is flagged to check (other printings of the same name are picked with `*`). Both values are in `config/scanner.toml`, set from the evaluation report and measured again on real photos in M4. A second check (frame edges, or reading the collector number) is added only if the NEO test shows it is needed. Extended-art printings (same art, wider frame) are the expected weak spot.
Accuracy Target (NEO test set): the right printing is the top match for 95% of cards and in the top 3 for 99%; the match appears within about 1 second of the card settling, on the Pi 4. Missing the speed target after tuning is the signal to buy a Pi 5 (Section 2). Every confirm is logged with the rank and distance of the accepted candidate, so accuracy is measured by normal use, and the same log later decides whether auto-accept is safe. Ease Target (agreed 2026-12-30, measured from the confirm log in M4): for at least 95 of every 100 cards in the set the operator presses only digits and Enter: no `*`, no search, no set-aside. Ease matters more than throughput; there is no cards-per-hour target.
---
5. Scanning Station (planned: M2 in dev mode with a fake camera, M3a on the Pi with the real camera, M3b on the rig, M5 listing, `scanner/`)
Scope: the station lists new inventory and takes over the whole listing flow: start a set, scan, review, prices, box allocation and the ManaPool push with read-back. The TUI keeps orders, personal pulls, repricing, pins, audits, relocation and the mirror refresh, and keeps its own listing (intake sheets [N], CSV ingest [1]) as a backup.
Architecture: the Pi runs a checkout of this repository and calls `station/` directly against the database on the home computer, with its own ManaPool API key and `.env` (`DB_HOST`, `DB_NAME`, `MTG_MODE`). The station web app (FastAPI, plain HTML/JS, no build step) is served by the Pi, starts at boot (systemd) and is shown full screen on the touch display; any other device on the network can open the same page.
Sessions: one set per session. The operator types the set code and the station builds the set's catalog with prices exactly like `intake_sheet new` (NM English, non-foil and foil rows, tokens excluded, repricer-rule prices from the current feed; a session open more than 24 h refreshes its prices except hand-edited ones). Matching only looks at that set's printings. An open session is a file on the Pi, saved after every card, so a network drop or a restarted home computer does not interrupt scanning; starting a session and listing need the network.
Numpad (21-key; the key map is the `[keys]` table of `config/scanner.toml`, read by the page as browser `event.code` values, which do not depend on NumLock; a key-test panel in the station's settings shows the code of each key pressed, so the map can be checked against the keypad once):
Key	Action
`0`–`9`	Quantity for the card on the mat, digits building up to 99 (nothing typed means 1); a stack of identical copies goes down as one card
`Backspace`	Delete the last typed digit
`.`	Clear the typed quantity
`Enter`	Confirm the highlighted candidate and quantity (every card is confirmed; nothing is auto-accepted in this phase)
`*`	Next candidate printing (e.g. showcase or borderless instead of the regular printing), through the top 5 and back to the first
`/`	Switch this card between non-foil and foil (every match starts as non-foil; it goes back to non-foil after the card is confirmed, set aside or discarded)
`-`	Undo the last confirmed card (pressed again, the one before)
`+`	Set this card aside (counted, not listed)
`Tab`	Open or close the search
`Esc`	Cancel: close the search, or discard the pending card
`Fn` is not used (most keypads handle it themselves). Starting and finishing a session are on the touch screen. Foils are sorted and scanned in the same stack as non-foils, so one session (one set, both finishes) becomes one section.
Scanning Screen: the live camera view with the detected card outlined; the best match (Scryfall image, name, number, finish, listing price) and the next candidates; the quantity being typed and the foil mode; session totals (copies, distinct cards, value at listing prices); the last few confirmed cards with undo. More can be added as the workflow develops. A card that matches nothing in the set is shown as such and set aside with `+`. Tokens are set aside and listed through the existing TUI path for now.
Station App (built in M2, `scanner/station.py`): one FastAPI process (uvicorn, with the `websockets` package for the WebSocket). A worker thread reads the camera, runs the still detector and the matcher, and holds the session; the page gets state pushed over one WebSocket (status, candidates, typed quantity, totals, warnings) and sends key actions back, which the server applies. The camera view is a separate MJPEG stream about 640 px wide at about 10 fps with the detected outline drawn on. Laid out for the Touch Display 2 turned to landscape (1280×720): camera view and match panel side by side; the page works in any browser. It listens on 127.0.0.1 only and has no login; M3 opens it to the home network (`--host`). Start: `python -m scanner.station --camera files:<deck folder>` (`--camera pi` from M3).
Fake Camera (M2, `scanner/camera.py`, `scanner/fakedeck.py`): `FileCamera` plays a folder of numbered frames at a fixed frame rate. `python -m scanner.fakedeck NEO --cards 40` builds such a folder from synthetic frames (Section 4) imitating a real stack: empty mat, the card sliding in, the card still, the card lifted off, the next card; it mixes in identical copies one after another, a stack placed as one card, a card from another set and a token. M3 records real camera sequences in the same folder format, so M2's tests replay on real footage. A replayed deck plays only while a session is scanning, and stops on a card held behind a pending one (as an operator would wait with it on the mat), so it can be stepped through at the operator's pace; a live camera never pauses.
Still and Empty (M2, `scanner/still.py`, thresholds in `[still]` of `config/scanner.toml`): a card is still when its detected corners move less than about 2 px (on the 768-px detection image, the same distance as 3 px at 1152) over 3 frames in a row (about 0.3 s at 10 fps); then one full-resolution match runs. The mat is empty when less than 1% of the frame differs from the mat colour for 3 frames in a row. A hand, a moving card or a card touching the frame edge is neither: it does not re-arm and does not trigger a match. After a match the next one is armed only once the mat has been seen empty.
Pending Card and Statuses: a match stays on screen, pending, until it is confirmed (`Enter`), set aside (`+`) or discarded (`Esc`). A card lifted off unconfirmed stays pending, and the next card is not matched until it is dealt with ("previous card not confirmed" in amber), so no card is skipped or swapped silently. Matched or ambiguous: `Enter` confirms the highlighted candidate (ambiguous is shown in amber with the next candidate's image beside it). No match: `Enter` does nothing; `+`, `*` (step through the closest candidates anyway) or the search move on. The highlight starts on the best match for each new card. A printing with no ManaPool product in the chosen finish shows "not sold in non-foil" (or foil) in amber, and `Enter` then sets it aside.
Search: a touch-screen panel (or `Tab`) over the session's set. Digits typed on the numpad go into it, so collector numbers are quick; names are typed on a keyboard drawn by the page (the Pi's on-screen keyboard does not appear reliably in kiosk mode), which also types the set code on the start screen. `Enter` picks the highlighted result; the confirm is logged as picked by search, which measures how often the matcher misses.
Set Aside: `+` records the typed quantity, the best guess if any and a reason (no match, not sold in this finish, set aside by the operator). Set-aside cards count in the session totals as set aside, never in value, and are listed apart in the review.
Session File (M2, `scanner/session.py`): one JSON file per session in `mode.data_dir("sessions")` (`dev/sessions/` in dev mode), rewritten safely (temporary file + rename) after every change: the catalog (non-foil and foil rows with prices, built by `intake_sheet.build_rows`), the confirmed and set-aside entries in order, the pending card, and when it was opened and priced. Undo goes back one entry at a time. One session is open at a time; the start screen offers to resume it or to close it unlisted (the file is kept). Start screen: set code (on-page keyboard or a recently used set) → catalog and prices (ManaPool reads, allowed in dev mode) → the set's hashes prepared if missing, with a progress bar → scanning. A set missing from the mirror is refused as `intake_sheet` refuses it.
Confirm Log (M2, `scanner/confirm_log.py`): every confirm, set-aside and undo is appended to `dev/scanner/confirm_log.jsonl` (the mode's data folder): session, set, card, finish, quantity, the accepted candidate's rank and distance, the name gap, the status, the method, whether it was picked by search, and a frame id. Each confirm and set-aside also saves the straightened crop (about 50 KB JPEG) and the detection-size frame next to it, so normal use builds a labelled real-photo library (about 5 MB per 100 cards, git-ignored) for M4 and the auto-accept decision.
Listing Flow:
1. Review (built in M2): every confirmed card; any row (printing, finish, quantity, price) can be fixed or removed; set-aside cards are listed apart. Shelf-order check (`scanner/shelf.py`, Section 3a's rules: case- and accent-insensitive names, same-name printings by collector number, a printing's foil copies before its non-foil copies): the longest run of confirmed cards already in shelf order is kept and only the cards outside it are flagged, each with where it goes ("goes between A and B"), so the fewest cards are moved. Copies of one printing and finish count as one run wherever they were scanned. The scanning screen also warns at confirm time when a card sorts before the card confirmed just before it ("out of order: belongs before …"), so it can be fixed while it is in hand. In M2, finishing a reviewed session writes an intake sheet in the existing format (`intake/`, `dev/intake/` in dev mode) with the confirmed quantities filled in, which the TUI's ingest [1] can list until M5 exists (and as a backup after it); M2 writes nothing to the database.
2. Preview: box, new section label (e.g. `Sec-3`), copies and value. A box is asked for only when the set has none yet.
3. Confirm: one confirm writes the database rows and pushes with read-back (the same `csv_pipeline` ingest and `push_added_stock` that intake sheets use). In dev mode this step shows the exact payload and sends nothing.
4. Result: listings verified and any mismatches; the session is closed so it cannot be listed twice. If the push fails after the database write, a retry button re-runs the push.
Dev/Live Mode (built in M0, `station/mode.py`): development runs with `MTG_MODE=dev` against `mtg_inventory_dev`, a copy of the live database made by `python -m tools.dev_db refresh`, so boxes and the next section numbers behave like the store's. Dev mode never opens the live database and never writes to ManaPool; catalog and price reads still work. Its files go under `dev/`, it writes no ManaPool upload CSVs, and its pick and pull sheets are marked as not for pulling cards. In dev mode nothing is done to the store's boxes: the only physical work is scanning the test cards, which stay out of the boxes. The station will show the mode at all times, will need `MTG_MODE` set explicitly (no default), and refuses to start if the mode and the database do not match. The NEO test cards come from unlisted stock and stay out of live inventory until M6.
---
6. Database Architecture & PostgreSQL Schema
The storage pipeline uses PostgreSQL deployed via Docker. The relational model decouples static Scryfall catalog data, physical inventory, and temporal pricing logs.
The canonical definition lives in `station/schema.sql`; this section mirrors it.
```sql
-- Local Scryfall Mirror (catalog source of truth)
-- Loaded from Scryfall's "Default Cards" bulk file and refreshed manually.
-- Intake and import resolve cards here; they never call the Scryfall API live.
CREATE TABLE IF NOT EXISTS scryfall_cards (
    scryfall_id VARCHAR(50) PRIMARY KEY,
    name TEXT NOT NULL,
    set_code VARCHAR(10) NOT NULL,          -- Upper-cased to match ManaPool exports
    set_type VARCHAR(30),
    collector_number VARCHAR(20) NOT NULL,
    rarity VARCHAR(20),
    layout VARCHAR(30) NOT NULL,            -- token / double_faced_token / emblem => token
    type_line TEXT,
    image_uri TEXT,
    raw JSONB NOT NULL,                     -- Full Scryfall card object
    refreshed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Physical Storefront Inventory Table
CREATE TABLE IF NOT EXISTS inventory (
    inventory_id SERIAL PRIMARY KEY,
    scryfall_id VARCHAR(50) NOT NULL REFERENCES scryfall_cards(scryfall_id),
    back_scryfall_id VARCHAR(50) REFERENCES scryfall_cards(scryfall_id),  -- Back face of a ManaPool double-sided token combo
    manapool_product_id VARCHAR(50),
    condition VARCHAR(10) DEFAULT 'NM',
    is_foil BOOLEAN DEFAULT FALSE,
    quantity INTEGER NOT NULL DEFAULT 1,
    manapool_listed_price DECIMAL(10, 2),
    box_label VARCHAR(50) NOT NULL,         -- Upper case only (check inventory_box_label_upper)
    section_label VARCHAR(10) NOT NULL,     -- Sec-N for sets, TOKEN-N for token chunks
    index_num INTEGER NOT NULL,
    scanned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Daily Market Price Ledger Table
CREATE TABLE IF NOT EXISTS price_history (
    price_id SERIAL PRIMARY KEY,
    scryfall_id VARCHAR(50) REFERENCES scryfall_cards(scryfall_id),
    recorded_date DATE NOT NULL DEFAULT CURRENT_DATE,
    market_price_normal DECIMAL(10, 2),
    market_price_foil DECIMAL(10, 2)
);

-- Price history additions for the repricer (idempotent, so init_db migrates older databases).
-- One row per Scryfall card per snapshot date; prices are dollars, quantities are ManaPool-wide.
ALTER TABLE price_history ADD COLUMN IF NOT EXISTS low_price_normal DECIMAL(10, 2);   -- Lowest NM listing
ALTER TABLE price_history ADD COLUMN IF NOT EXISTS low_price_foil DECIMAL(10, 2);
ALTER TABLE price_history ADD COLUMN IF NOT EXISTS available_quantity INTEGER;         -- Copies listed on ManaPool
ALTER TABLE price_history ADD COLUMN IF NOT EXISTS listed_price_normal DECIMAL(10, 2); -- Our listing price at snapshot
ALTER TABLE price_history ADD COLUMN IF NOT EXISTS listed_price_foil DECIMAL(10, 2);
ALTER TABLE price_history ADD COLUMN IF NOT EXISTS feed_as_of TIMESTAMP;               -- ManaPool feed timestamp

-- Repricer pins: products the repricer must not change (or must hold at fixed_price)
CREATE TABLE IF NOT EXISTS price_pins (
    manapool_product_id VARCHAR(50) PRIMARY KEY,
    fixed_price DECIMAL(10, 2),              -- NULL = keep whatever price is listed
    note TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Order pick ledger: one row per ManaPool order whose stock was deducted, written in the same
-- transaction as the deduction, so an order is deducted only once (picklist CSVs carry no order ID
-- and are not recorded). Copies of a recorded order are already out of `inventory`.
CREATE TABLE IF NOT EXISTS picked_orders (
    order_id VARCHAR(50) PRIMARY KEY,        -- ManaPool order UUID
    order_label VARCHAR(50),                 -- e.g. 750676-2640391
    picked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,  -- Written as the station's local time
    lines JSONB NOT NULL,                    -- Deducted rows: inventory_id, product_id, qty, card, location
    missing JSONB NOT NULL DEFAULT '[]'      -- Order lines not found in stock (nothing deducted for them)
);

-- Scanner reference hashes: one row per printing (front face) and matching method (Section 4)
CREATE TABLE IF NOT EXISTS card_hashes (
    scryfall_id VARCHAR(50) NOT NULL REFERENCES scryfall_cards(scryfall_id),
    method VARCHAR(30) NOT NULL,             -- Matching method + version, e.g. phash16-v1
    image_version VARCHAR(30) NOT NULL,      -- Scryfall image URL timestamp the hash came from
    hash BYTEA NOT NULL,                     -- Packed hash bits (32 bytes for phash16)
    computed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (scryfall_id, method)
);

-- Performance Indexes
CREATE INDEX IF NOT EXISTS idx_scryfall_cards_lookup ON scryfall_cards (set_code, collector_number);
CREATE INDEX IF NOT EXISTS idx_scryfall_cards_name ON scryfall_cards (name);
CREATE INDEX IF NOT EXISTS idx_scryfall_cards_layout ON scryfall_cards (layout);
CREATE INDEX IF NOT EXISTS idx_inventory_location ON inventory (box_label, section_label, index_num);
CREATE INDEX IF NOT EXISTS idx_inventory_scryfall ON inventory (scryfall_id);
CREATE INDEX IF NOT EXISTS idx_inventory_product_id ON inventory (manapool_product_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_price_history_card_date ON price_history (scryfall_id, recorded_date);  -- one snapshot row per card per day
```
Catalog model: `scryfall_cards` replaces the former `cards` table and is the single source of card facts (name, set, number, rarity, layout, image). `inventory` and `price_history` reference it directly; card facts are obtained by joining, never copied.
Double-sided token combos: `back_scryfall_id` holds the back face of a ManaPool combo product and is NULL for every other card (see Section 3a).
Order pick ledger (added 2026-11-04): `picked_orders` records each live ManaPool order whose stock was deducted (rows taken and lines missing as JSONB), so an order is deducted only once (Section 7). Rows are never removed; an order that has shipped simply stops appearing in the `needs_shipping` list. Created by `python -m station.db` (idempotent).
No synthetic IDs: a card that cannot be resolved against `scryfall_cards` (after a refresh) is refused at intake/import and listed in the run summary. A `custom_cards` table will only be added if such rows turn out to be a real need.
Card hashes (approved 2026-11-23, created in M1): `card_hashes` keyed by (`scryfall_id` → `scryfall_cards`, `method`), one row per printing (front face) and method, so two methods can be compared side by side: `image_version` (the `?timestamp` of the Scryfall image URL the hash came from), `hash` (BYTEA, 32 bytes for `phash16-v1`), `computed_at` (Section 4). Hashes are not stored in `scryfall_cards`. Created in the dev database in M1; the live database gets it at M6 (`python -m station.db`).
Migration: completed 2026-10-19. The old `cards` table and synthetic `mp-<set>-<num>` IDs were replaced by the token clean-up fresh import (Section 3a); the live database has no `cards` table.
Repricer (`station/repricer.py`, settings in `config/repricer.toml`) — replaces ManaPool's bulk pricer
Market data: ManaPool's public `GET /prices/singles` feed (one unauthenticated request covering every in-stock single, refreshed about hourly, keyed by Scryfall ID, prices in cents). Feed data older than `[feed] max_age_hours` is refused.
Base price per listing: max(lowest NM listing, market price) × (1 + adjustment_pct/100) — default −1%, matching ManaPool's "High of Low Listed & Market Price −1%" — using foil fields for foils, rounded half up to the cent, never below the $0.15 floor (ManaPool's minimum). Cards with neither anchor (including double-sided combo tokens) are skipped and keep their price, as are products with no live ManaPool listing.
No self-undercut: if the lowest NM listing equals our own listed price (it may be our listing), the price is held, or raised to the market anchor if that alone is higher, so repeated runs cannot ratchet it down. (In the 2026-10-30 feed the lowest listing did not appear to include our own listings, so this is a safeguard.)
Review: a change is applied automatically unless it exceeds BOTH `max_auto_change_pct` and `max_auto_change_dollars` (default 30% and $0.50); those go to a review list (accept all / reject all / one by one with optional custom price / later). Undecided and previewed reviews are saved in `price_reviews` (one pending row per product; status pending, approved, rejected or superseded) and settled with `reviews --decide` or TUI [V], which rechecks stock, pins, live price and market, then pushes only the accepted products.
Risers: flagged if any signal fires — lowest listing ≥ 1.5× market; ManaPool-wide available quantity down ≥ 50% within 7 days; market up ≥ 50% and ≥ $0.25 within 7 days. Risers use the normal formula and only need review when over the limits; they are highlighted in the report.
Pins: `price_pins` (by ManaPool product ID) hold the listed price or a fixed price; managed via CLI (`pin`/`unpin`/`pins`) and the TUI.
Run flow (manual, CLI `run` or TUI [R]): drift check against live prices (`GET /seller/inventory`, cursor-paged) — refuses to push if any live price differs from the database (`sync --apply` copies live prices in) → plan → review → confirm → price-only push (`quantity: null`, batches of 2,000, 429/Retry-After honoured) → read back and update `manapool_listed_price` for verified products → report (`exports/reprice_*.txt/.csv`). `--preview` plans and reports without pushing. First live run 2026-10-29: 7,640 prices pushed and verified.
Nightly snapshot (cron, 3:00 AM): `python -m station.repricer snapshot` upserts one `price_history` row per inventory card per day (combos excluded) and never changes prices; running from cron since 2026-10-30. Repricing live listings stays a manual run.
Nightly repricer (stage 1 built 2026-12-21 in shadow mode, `station/nightly_reprice.py`; live since 2026-12-29, below). It adds review rules (any change over $3.00; drops over 20% and $0.50; over 30% and $0.75 in a week) and whole-run stops (under 98% of products priced; over 4% of products moving more than 10% and $0.05; listed value changing over 2%; over 25 reviews; any live price drift). It continues from its own shadow prices (`exports/nightly_shadow.json`), so each night shows one night's changes. Limits come from replaying 52 nights (`tools/reprice_replay.py`): worst night 1.4% moved, 0.5% value change, 3 reviews. Each run sends a phone summary through Pushover if its keys are in `.env` (`station/notify.py`). Shadow week (2026-12-22 to 12-29, 8 nights): none stopped; 1,431–2,422 changes a night; worst 1.5% moved, 0.25% value change, 5 reviews; net listed value about +$6; 100% priced. Fixed after it: a pending review is closed once the run would take that change automatically (`supersede_settled` now compares with the plan's own, shadow, price). A minimum change size (skip moves of 2¢ or less) was tried and rejected: replayed over the week it cut pushes 30% but only small rises are skipped (we sit at the lowest listing, so its drops still apply), ratcheting about 1,500 products 1–2¢ lower (−$74 of listed value and growing), and pushes are batched 2,000 per request anyway; the nightly churn is the undercut tracking the lowest listing. Live mode (2026-12-29, after a manual catch-up the same day): `[nightly] mode = "live"` pushes the automatic changes for all products (price only, read back, database updated for the read-back ones only; reviews still wait in the queue); a stopped run pushes nothing. Before each push it writes an undo file of the old prices (`nightly_reprice undo <file>` restores those whose live price is still the night's). Every pushing run (nightly, TUI reprice, review decisions, undo) holds one non-blocking file lock, so a run that finds it held stops rather than waits. Pausing = `mode = "shadow"`; live mode deletes the shadow-price file so a later shadow run starts from real prices. Read-back mismatches or push errors send a notification with sound and turn the TUI line red. Later stages: an alert when a night never ran (e.g. Healthchecks.io).
---
7. Order Pull List Optimizer (`station/pull_list_optimizer.py`)
To optimize physical order fulfillment, incoming ManaPool orders are turned into an optimized physical pick sheet. The design calls for a nightly batch job; currently it is run on demand (CLI or TUI [3]/[4]) and is not scheduled.
```
┌─────────────────────────┐
│ Incoming ManaPool Orders│
│ (Nightly Batch / API)   │
└────────────┬────────────┘
             │
             ▼
┌─────────────────────────┐     ┌───────────────────────────────────┐
│ Query PostgreSQL DB     │ ──> │ Location-Aware Traversal Optimizer│
│ (inventory ⋈ scryfall)  │     │ Sort: Box -> Set -> Section -> Idx│
└─────────────────────────┘     └─────────────────┬─────────────────┘
                                                  │
                                                  ▼
┌─────────────────────────┐     ┌───────────────────────────────────┐
│ Decrement / Allocate    │ <── │ Export Printable Pick Sheet       │
│ Inventory Quantities    │     │ (PDF, banded rows)                │
└─────────────────────────┘     └───────────────────────────────────┘
```
Workflow Mechanics
Order Ingestion: Triggers nightly to fetch sold order line items from ManaPool (via API or CSV order export). Current implementation: on demand, `GET /seller/orders?needs_shipping=true` (the operational worklist; the deprecated `is_unfulfilled` filter tracks seller payout and keeps shipped orders), every cursor page, then each order's line items. Buyer data in the order details is ignored here; it is read again only to print packing slips.
Database Resolution: Performs SQL `JOIN` between order items, `inventory`, and `scryfall_cards` to resolve physical storage coordinates (`box_label`, `section_label`, `index_num`).
Location Sorting & Traversal Optimization:
Regular sections: `box_label` (natural numeric order, M1 → M19) → `set_code` (alphabetical within box) → `section_label` (natural order, Sec-1 → Sec-2) → `index_num`.
Token chunks (`TOKEN-n`): `box_label` → `section_label` (TOKEN-1 → TOKEN-2) → `index_num`, ignoring set code, since each chunk mixes many sets.
Allocation is FIFO: when a card exists in several sections or token chunks, the oldest is drawn from first.
Minimizes human physical movement across storage racks by sorting items sequentially along the physical layout path.
Stock Reservation & Deduction: Updates or decrements `inventory.quantity` to reflect pulled cards, flagging out-of-stock items if discrepancies occur. ManaPool lowers the live quantity when an order is placed, while the database counts the copy until it is deducted, so a live order must be deducted exactly once: the deduction writes the order to `picked_orders` in the same transaction and skips orders already there; later sheets list them as already picked. Fulfilment procedure (changed 2026-12-06): pick sheet (deducts as it is built) → pull and pack → ship and mark shipped on ManaPool; the nightly stock check confirms the database still matches ManaPool. The earlier flow (sheet, pull, then return to the TUI to deduct) left the 2026-11-25 sheet (5 orders, 50 cards) undeducted: the orders were marked shipped first, so they never reappeared to be deducted. They were deducted by hand on 2026-12-06. Picklist CSVs have no order IDs and are not ledgered.
Printable Output Generation: Exports a print-ready pick sheet for rapid manual picking. (Current implementation, changed 2026-12-14 from an 80-character plain-text table: a PDF at `exports/pick_sheet_<date>_<time>.pdf` (reprints: `pick_sheet_reprint_*`), US Letter portrait, half-inch margins, 10 pt DejaVu Sans (core Helvetica if DejaVu is missing). Columns `Box · Set · Sec · Qty · Card Name · Num · Fin · Ord`: the index and checkbox columns were dropped as unused, Qty sits before the name as on the hand-made spreadsheet sheets used earlier, and Set is the code only. Every other row is shaded light gray (the printer is a black-and-white laser) and the whole row is bold when it pulls more than one copy or a foil; a card for two orders stays two rows. Card names print in full; one too long for its cell is set smaller (down to 6 pt), then cut. The column header repeats on every page; the footer has the title, time and "Page n of N". Page 1's header block: Date, Source, Total, Path, a bold `Stock:` line saying whether it was deducted, the order legend (short keys `A`, `B`, ... with labels; `commit_sheet` also accepts the keys) and notes; then out-of-stock and already-picked tables in the same style. Picklist CSV sheets have no order column; dev-mode sheets carry a black banner on every page. After building a sheet, TUI [3] asks "Print now?" (default yes, no in dev mode) and queues it one-sided on `SHEET_PRINTER` (`lp`); the CLI prints with `--print`; a failed print leaves the PDF saved. Variant labels such as "SHOWCASE" are not shown: the database stores no frame data and the collector number tells printings apart.)

Packing slips (added 2026-12-14, `station/packing_slip.py`): printed after the pick sheet, one page per order, replacing the slips printed by hand from ManaPool's website. ManaPool's API (spec v0.74.0) has no slip or document download; its docs ask sellers to put each order's `receipt_confirmation_url` on their own slip as a QR code (null for orders shipping to the ManaPool hub, which prints its own slip). The layout copies ManaPool's slip, measured from a sample it generated (jsPDF, US Letter, laid out in millimetres), because its address block is placed for the window of a #10 double-window envelope with the sheet folded in thirds: recipient address in DejaVu Sans 11 pt, left edge 35 mm, baselines 65 mm + 5 mm per line (up to 4 lines; extra street lines join the first; a line wider than 86 mm is set smaller); dashed fold line at one third of the page (93.13 mm) labelled "Fold"; header: order label and date right-aligned at 176.9 mm (baselines 22 and 30 mm), 22 mm QR code at 181.9 × 12 mm with "View order on Mana Pool" under it, gray rule at 40 mm; below the fold the item table (Qty, Description, Set name, Cond, Finish, Lang, #, Price in Courier) at ManaPool's column positions, item count, shipping and total. Our version matches the sample's text positions to within 0.2 pt. Changes from ManaPool's slip: the store logo (`config/store_logo.png`, git-ignored) and name (`STORE_NAME` in `.env`; both kept out of this public repository) replace ManaPool's logo at 15 × 15 mm ("Purchased from <store>" stays), the pick sheet's order letter is printed bold by the order label, long names wrap to a second line, and a long order continues on further pages. Set names come from `config/set_box_map.csv`. Privacy: until now buyer data was never read into this system; slips must carry the address, so `manapool_client.fetch_order_details` reads full orders at print time only, the slips go to a temporary file that is deleted as soon as `lp` has queued it (CUPS may keep its own spool copy), and nothing is saved or logged. Dev mode prints no slips (a dev run reads live orders). Printing is at actual size (`print-scaling=none`), so the address lands where ManaPool's does.
Box	Set	Sec	Qty	Card Name	Num	Fin	Ord
M1	DKA	Sec-1	2	Fling	87	FOIL	A      (bold: 2 copies, foil)
M1	CLB	Sec-2	4	Lightning Bolt	187	NF	A      (bold: 4 copies)
M2	C21	Sec-1	1	Sol Ring	263	NF	B
---
8. Implementation Roadmap
[ ] Scanning Station (planned 2026-11-23; replaces the former Phases 1–4: jig, frame grabber, hashing engine, web dashboard). One branch and PR per milestone. Test set: NEO (515 printings of 287 names: 115 showcase, 73 extended art, 42 double-faced), from unlisted stock, kept out of live inventory until M6.
[x] M0: Plan and dev safety — done (2026-11-23): this document rewritten for the station plan (Sections 2, 4, 5, 6 and this roadmap); `station/mode.py` dev/live guard (database connections, ManaPool writes, TUI start check and header, separate `dev/` files, no upload CSVs, marked sheets); verified end to end: a dev-mode ingest with the push on changed only the dev database, sent no ManaPool write, and left the live database, live listing and live files byte-for-byte unchanged; `tools/dev_db.py`, and `mtg_inventory_dev` created from the live database (12,499 rows, 44,247 copies, matching live).
[x] M1: Reference hashes and matching engine, built and tested on the home computer — done (2026-12-29): the `card_hashes` table and set preparation from Scryfall images; contour, perspective warp, pHash and Hamming ranking; tested against Scryfall images distorted on purpose (rotation, perspective tilt, blur, glare spot, colour cast). Hardware: none. NEO result (13,905 synthetic frames, `phash16-v1`): green mat, mild + moderate, twins excluded: top-1 99.7%, top-3 100% (pass); green harsh 98.9% / 99.6%; grey mat mild + moderate 99.0–99.9% top-1, harsh 95.0%; black mat 82–87% top-1 (the black border is not found, confirming the green mat). Every remaining green miss is a same-name double-faced printing (regular vs extended-art saga), resolved with `*`. The 64-bit `phash8-v1` scored 93.9% top-1 on green moderate, so 256 bits stays. No card from another set came closer than 60 bits; right matches were within 24 bits in 99% of frames: `no_match_distance = 42`, `ambiguous_gap = 10` (provisional, measured again in M4). Detection + warp about 44 ms a frame on the home computer, hash 1 ms, ranking 0.3 ms.
[x] M2: Station web app in dev mode on the home computer, with a fake camera backend that reads image files: still-card detection (card settled, mat seen empty) on image sequences, start a session, scanning screen, numpad with the configurable key map and key-test panel, search, undo, totals and review with the shelf-order check; the confirm log and saved crops start; finishing writes an intake sheet for the TUI. Designed 2026-12-30 (Section 5). Built 2026-12-30: a 40-card NEO fake deck (44 placements with copies, a stack, foils, hands, a card from another set and a token, 588 frames) played through the station page: every placement identified (the other-set card and the token came up as no match), the planted out-of-order card flagged in the review, edits saved, and the finished intake sheet (`intake_NEO_station_<date>.csv`, both finishes) read by the existing ingest; the end-to-end test plays a drawn-card deck through the web app and its WebSocket. Merged 2026-12-30 (PR #45); checking the key map on the real numpad moved to M3a. Hardware: numpad (owned).
[ ] M3a: Bench test with owned hardware, before the rig is bought (agreed 2026-12-30). Pi 4 set up (64-bit OS, repository checkout, `.env` pointing at the dev database, the database host's address reserved in the router, the station started at boot). The Pi gets its own database login that can open only the dev copy (`tools/dev_db.py refresh` re-grants it), and no ManaPool token until go-live, so even a misconfigured Pi cannot reach live inventory. Touch Display 2 with the full-screen browser; the numpad key map checked in the key-test panel; the station app on the NEO-40 fake deck, measuring the Pi 4's speed (this decides whether a Pi 5 is needed) and whether the page is smooth on the display. When the Camera Module 3 arrives: the real `picamera2` camera backend and live frames on a makeshift mount. Speed measured 2026-12-30 on the Pi 4 (official-grade supply; the first one under-volted), NEO-40 fake deck with the full-screen page running: card settled to match found 0.53 s median (0.59 s p95), match to card image on screen 0.19 s median (0.64 s p95, the first load of a Scryfall image), page at a steady 60 fps, 57 °C without a heatsink and no throttling: no Pi 5 needed. Detection at 1152 px took 125 ms a frame (about 5 fps with the page), so `detect_width` was lowered to 768 (58 ms; all 42 cards still right). Numpad checked 2026-12-30 in the key-test panel on the Pi: every key sends the codes in `[keys]`, so the default map is kept. Hardware: owned (Pi 4, display, numpad), then the camera.
[ ] M3b: The rig: the iL37 ring light, PVC camera tube, green mat and the benchtop clamp stand assembled; lens height (about 7–8 inches), analyzer angle, exposure and white balance tuned; the mat colour sampled into `config/scanner.toml`. Hardware: full rig.
[ ] M4: The NEO photo library shot on the production rig and labelled; matching tuned to Section 4's accuracy target (95% top-1, 99% top-3, about 1 s on the Pi 4) and checked against its ease target (95 of 100 cards with digits and Enter only); speed check on the Pi 4 (a Pi 5 is bought only if it misses after tuning). Hardware: full rig.
[ ] M5: Listing from the station in dev mode: preview and push flow (payload shown, nothing sent). Hardware: full rig.
[ ] M6: Go live: `MTG_MODE=live` on the live database; the NEO test cards become the station's first real listing; read-back verified, and ManaPool and the database still match. Hardware: full rig.
Later (outside this phase): use over the internet through a private VPN, a motorized feeder, token sessions on the station, auto-accept of confident matches, a Pi 5 (bought only if the Pi 4 misses the speed target).
[~] Phase 5: Database Pipeline & Interim CSV Bridge (`station/`) — built and in use: ManaPool API sync (quantity, price and full pushes with read-back), repricer (manual runs, and a live nightly run since 2026-12-29 after a shadow week; nightly history snapshot in cron), personal pulls, physical audit  
Deploy Dockerized PostgreSQL server, connect FastAPI pipeline via `psycopg2`/`SQLAlchemy`, build interim two-way ManaPool CSV sync engine, and implement daily 3:00 AM auto-pricer job.
Token & catalog rework — done (2026-10-19): `scryfall_cards` mirror + refresh, combo-token resolution, validation and special-case reports, fresh import (`--rebuild`) run against the audited backup, token-aware intake (`TOKEN-n` chunks), pick-sheet token walk order and combo matching, `TOKENS` relocation, divider slips removed, integration tests isolated in `mtg_inventory_test`.
Inventory reconciliation — done (2026-10-30): SortSwift drift stopped, physical audit applied, SOI/BFZ dropped for relist, ManaPool and database match, database dump taken (Section 3a). SOI was relisted through intake in November 2026; BFZ was relisted by hand (done by 2026-12-30).
Repository layout — done (2026-10-30): code split into `station/`, `tools/`, `archive/`, `tests/` and `config/`; generated data (`exports/`, `audits/`, dumps) is git-ignored.
Intake sheets — built (2026-11-02): per-set catalog sheets from the ManaPool API with repricer-rule prices, TUI count screen, additive ingest push with read-back. Verified read-only against the live catalog (SOI: 300 non-foil / 298 foil rows, all 166 previously listed SOI product IDs match); in live use since 2026-11-04.
Box shuffle simplified (2026-11-07): TUI [6] and `csv_pipeline relocate` take only a set code (or `TOKENS`) and a target box, preview the move, confirm, and move every section in one transaction. The source-box and single-section options were removed.
[~] Phase 6: Nightly Pull List Optimizer & Fulfillment Engine (`station/pull_list_optimizer.py`) — built; live-order path fixed 2026-11-04 (API pick crashed on a missing `is_foil`, used the deprecated payout filter, and could deduct an order twice; personal pulls pushed database totals that re-listed sold copies). Now `needs_shipping` + paging, the `picked_orders` ledger, and live − pulled pushes. In live use: orders are deducted when the pick sheet is built (the `picked_orders` ledger, since 2026-12-06), with PDF pick sheets and packing slips since 2026-12-14 (PDF pick sheet since 2026-12-14; not scheduled nightly)  
Build ManaPool order ingestion module, write location-sorting query engine (`box_label` $\rightarrow$ `section_label` $\rightarrow$ `index_num`), automate inventory quantity deductions, and implement print-ready spreadsheet exporter.
