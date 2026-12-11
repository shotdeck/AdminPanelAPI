using Npgsql;

namespace AdminPanelAPI.Services
{
    /// <summary>
    /// Shared schema and helpers for the extended tagging workflow:
    /// Edit Title Details, Set/Story/Filming Locations, Technical/Custom Tags,
    /// QC Queue / Ready to Drop, and Invoices.
    /// </summary>
    public static class TaggingWorkflowStore
    {
        public sealed record PayRate(string Tier, int MinShots, decimal RatePerShot);

        public static readonly IReadOnlyList<PayRate> DefaultPayRates = new[]
        {
            new PayRate("Standard", 0, 0.55m),
            new PayRate("Bonus Tier 1", 500, 0.65m),
            new PayRate("Bonus Tier 2", 1000, 0.75m)
        };

        /// <summary>Mirrors migrations/063_tagging_workflow_extensions.sql.</summary>
        public const string Schema = @"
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
    ON frl.frl_tagging_invoices (period_start, period_end);";

        /// <summary>
        /// Picks the highest pay tier whose shot threshold is met by the
        /// cumulative shots billed in the period so far.
        /// </summary>
        public static PayRate PickPayRate(int cumulativeShots, IReadOnlyList<PayRate> rates)
        {
            var ordered = (rates.Count > 0 ? rates : DefaultPayRates)
                .OrderByDescending(r => r.MinShots)
                .ToList();
            foreach (var r in ordered)
            {
                if (cumulativeShots >= r.MinShots)
                    return r;
            }
            return ordered[^1];
        }

        /// <summary>
        /// Monthly billing window: start/end of month, invoice due the day before
        /// month end, pay date on the last day of the month.
        /// </summary>
        public static (DateOnly Start, DateOnly End, DateOnly DueDate, DateOnly PayDate) BillingWindow(
            DateOnly today, int monthOffset = 0)
        {
            var first = new DateOnly(today.Year, today.Month, 1).AddMonths(monthOffset);
            var end = first.AddMonths(1).AddDays(-1);
            var due = end.AddDays(-1);
            return (first, end, due, end);
        }

        public static async Task<List<PayRate>> LoadPayRatesAsync(
            NpgsqlConnection connection, CancellationToken ct)
        {
            var list = new List<PayRate>();
            await using var cmd = new NpgsqlCommand(
                "SELECT tier, min_shots, rate_per_shot FROM frl.frl_tagging_pay_rates ORDER BY min_shots;",
                connection);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                list.Add(new PayRate(
                    reader.GetString(0),
                    reader.GetInt32(1),
                    reader.GetDecimal(2)));
            }
            return list.Count > 0 ? list : DefaultPayRates.ToList();
        }
    }
}
