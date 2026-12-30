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
    box_label VARCHAR(50) NOT NULL,
    section_label VARCHAR(10) NOT NULL,     -- Sec-N for sets, TOKEN-N for token chunks
    index_num INTEGER NOT NULL,
    scanned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Box labels are upper case (M19, never m19, which sorted as a separate box). The code
-- upper-cases every label it writes (db.normalize_box_label); this check refuses anything
-- else. The first run upper-cases existing labels before adding the check (idempotent).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conname = 'inventory_box_label_upper' AND conrelid = 'inventory'::regclass) THEN
        UPDATE inventory SET box_label = UPPER(box_label) WHERE box_label <> UPPER(box_label);
        ALTER TABLE inventory ADD CONSTRAINT inventory_box_label_upper CHECK (box_label = UPPER(box_label));
    END IF;
END $$;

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

-- Repricer review queue: price changes waiting for a decision, and the decisions made.
-- At most one pending row per product (a later run refreshes it). Times are the station's local time.
CREATE TABLE IF NOT EXISTS price_reviews (
    review_id SERIAL PRIMARY KEY,
    manapool_product_id VARCHAR(50) NOT NULL,
    status VARCHAR(12) NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'approved', 'rejected', 'superseded')),
    listed_price DECIMAL(10, 2),             -- Our listed price when proposed
    target_price DECIMAL(10, 2) NOT NULL,    -- Proposed price
    low_price DECIMAL(10, 2),
    market_price DECIMAL(10, 2),
    reason TEXT NOT NULL DEFAULT '',         -- Which limit it exceeded
    signals TEXT NOT NULL DEFAULT '',        -- Riser signals
    first_seen TIMESTAMP NOT NULL,
    last_seen TIMESTAMP NOT NULL,
    decided_at TIMESTAMP,
    decided_price DECIMAL(10, 2)             -- Approved price (NULL when rejected or superseded)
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

-- Scanner reference hashes: one row per printing (front face) and matching method, made from the
-- Scryfall image whose version (the image URL's ?timestamp) is stored, so only rows whose method or
-- image changed are recalculated (scanner/hashes.py).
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
CREATE UNIQUE INDEX IF NOT EXISTS idx_price_history_card_date ON price_history (scryfall_id, recorded_date);
CREATE UNIQUE INDEX IF NOT EXISTS idx_price_reviews_pending ON price_reviews (manapool_product_id) WHERE status = 'pending';
