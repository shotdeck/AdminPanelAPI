-- Tagging workflow extensions matching the updated Figma board:
--   1. Additional workflow steps on frl_movie_tagger_assignments
--      (title_details_done, locations_done, primary_tags_done, ready_to_drop)
--      plus per-title due date override and QC return timestamps.
--   2. Edit Title Details overrides stored separately from frl_movies.
--   3. Set / Story / Filming Location per key image.
--   4. Technical (glossary) and Story Specific custom tags per key image.
--   5. Tiered pay rates and tagger/admin invoices.
-- The API also creates these on first use via SchemaOnce; safe to run twice.

ALTER TABLE frl.frl_movie_tagger_assignments
    ALTER COLUMN status TYPE VARCHAR(32);

ALTER TABLE frl.frl_movie_tagger_assignments
    ADD COLUMN IF NOT EXISTS title_details_at  TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS locations_at      TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS primary_tags_at   TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS custom_tags_at    TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS qc_returned_at    TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS ready_to_drop_at  TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS ready_to_drop_by  VARCHAR(120),
    ADD COLUMN IF NOT EXISTS due_date_override DATE;

CREATE TABLE IF NOT EXISTS frl.frl_tagging_title_details (
    movie_id      INTEGER      PRIMARY KEY,
    details       JSONB        NOT NULL DEFAULT '{}'::jsonb,
    completed_by  VARCHAR(120),
    completed_at  TIMESTAMPTZ,
    updated_by    VARCHAR(120),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS frl.frl_tagging_shot_locations (
    key_image_id       BIGINT       PRIMARY KEY,
    movie_id           INTEGER      NOT NULL,
    set_general        TEXT,
    set_specific       TEXT,
    story_planet       TEXT,
    story_continent    TEXT,
    story_country      TEXT,
    story_state        TEXT,
    story_city         TEXT,
    story_address      TEXT,
    filming_planet     TEXT,
    filming_continent  TEXT,
    filming_country    TEXT,
    filming_state      TEXT,
    filming_city       TEXT,
    filming_address    TEXT,
    updated_by         VARCHAR(120),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ftsl_movie
    ON frl.frl_tagging_shot_locations (movie_id);

CREATE TABLE IF NOT EXISTS frl.frl_tagging_shot_custom_tags (
    id            BIGSERIAL    PRIMARY KEY,
    key_image_id  BIGINT       NOT NULL,
    movie_id      INTEGER      NOT NULL,
    kind          VARCHAR(24)  NOT NULL,
    tag           TEXT         NOT NULL,
    created_by    VARCHAR(120),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (key_image_id, kind, tag)
);
CREATE INDEX IF NOT EXISTS idx_ftsct_movie_kind
    ON frl.frl_tagging_shot_custom_tags (movie_id, kind);

CREATE TABLE IF NOT EXISTS frl.frl_tagging_pay_rates (
    tier           VARCHAR(32)   PRIMARY KEY,
    min_shots      INTEGER       NOT NULL,
    rate_per_shot  NUMERIC(6,2)  NOT NULL
);

INSERT INTO frl.frl_tagging_pay_rates (tier, min_shots, rate_per_shot) VALUES
    ('Standard', 0, 0.55),
    ('Bonus Tier 1', 500, 0.65),
    ('Bonus Tier 2', 1000, 0.75)
ON CONFLICT (tier) DO NOTHING;

CREATE TABLE IF NOT EXISTS frl.frl_tagging_invoices (
    id                      BIGSERIAL      PRIMARY KEY,
    tagger                  VARCHAR(120)   NOT NULL,
    period_start            DATE           NOT NULL,
    period_end              DATE           NOT NULL,
    due_date                DATE           NOT NULL,
    pay_date                DATE           NOT NULL,
    status                  VARCHAR(32)    NOT NULL DEFAULT 'yet_to_submit',
    adjustment_note         TEXT,
    manual_override_amount  NUMERIC(10,2),
    manual_override_note    TEXT,
    paid_total              NUMERIC(10,2),
    submitted_at            TIMESTAMPTZ,
    paid_at                 TIMESTAMPTZ,
    paid_by                 VARCHAR(120),
    created_at              TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ    NOT NULL DEFAULT now(),
    UNIQUE (tagger, period_start, period_end)
);
CREATE INDEX IF NOT EXISTS idx_fti_period
    ON frl.frl_tagging_invoices (period_start, period_end);
