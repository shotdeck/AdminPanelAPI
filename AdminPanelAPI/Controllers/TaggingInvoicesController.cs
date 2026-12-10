using AdminPanelAPI.Services;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Npgsql;
using NpgsqlTypes;
using System.Data;

namespace ShotDeckSearch.Controllers
{
    /// <summary>
    /// Tagger &amp; Admin invoices matching the Figma board:
    /// Upcoming / Past monthly invoices, tiered per-shot pay rates
    /// (Standard / Bonus Tier 1 / Bonus Tier 2), tagger submit &amp; adjustment
    /// requests, and admin all-taggers overview, manual override, and pay.
    /// </summary>
    [ApiController]
    [Route("api/admin/movie-tagging/invoices")]
    public sealed class TaggingInvoicesController : ControllerBase
    {
        private readonly NpgsqlConnection _connection;

        public TaggingInvoicesController(NpgsqlConnection connection)
        {
            _connection = connection;
        }

        public sealed class SubmitInvoiceRequest
        {
            public string? Tagger { get; set; }
            public string? PeriodStart { get; set; }
            public string? PeriodEnd { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class AdjustmentRequest
        {
            public string? Tagger { get; set; }
            public string? PeriodStart { get; set; }
            public string? PeriodEnd { get; set; }
            public string? Note { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class OverrideInvoiceRequest
        {
            public string? Tagger { get; set; }
            public string? PeriodStart { get; set; }
            public string? PeriodEnd { get; set; }
            public decimal? ManualOverrideAmount { get; set; }
            public string? ManualOverrideNote { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class PayInvoiceRequest
        {
            public string? Tagger { get; set; }
            public string? PeriodStart { get; set; }
            public string? PeriodEnd { get; set; }
            public string? ActingUser { get; set; }
        }

        /// <summary>One tagger's upcoming or past invoice with per-title pay breakdown.</summary>
        [HttpGet("")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetInvoice(
            [FromQuery] string? tagger = null,
            [FromQuery] string? period = "upcoming",
            CancellationToken ct = default)
        {
            var name = (tagger ?? "").Trim();
            if (name == "")
                return BadRequest(new { error = "tagger is required." });

            await EnsureReadyAsync(ct);
            var rates = await TaggingWorkflowStore.LoadPayRatesAsync(_connection, ct);
            var today = DateOnly.FromDateTime(DateTime.UtcNow);
            var isPast = string.Equals(period, "past", StringComparison.OrdinalIgnoreCase);

            if (!isPast)
            {
                var win = TaggingWorkflowStore.BillingWindow(today, 0);
                var invoice = await BuildInvoiceAsync(name, win.Start, win.End, win.DueDate, win.PayDate, rates, ct);
                return Ok(new { period = "upcoming", invoice, rates });
            }

            // Past invoices: previous 6 billing periods that have titles or stored invoice rows
            var pastList = new List<object>();
            for (var m = -1; m >= -6; m--)
            {
                var win = TaggingWorkflowStore.BillingWindow(today, m);
                var inv = await BuildInvoiceAsync(name, win.Start, win.End, win.DueDate, win.PayDate, rates, ct);
                if (inv.Lines.Count > 0 || inv.HasStoredRow)
                    pastList.Add(inv);
            }
            return Ok(new { period = "past", invoices = pastList, rates });
        }

        /// <summary>Admin All Taggers invoice summary for upcoming or past period.</summary>
        [HttpGet("all")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> GetAllTaggers(
            [FromQuery] string? period = "upcoming",
            [FromQuery] string? actingUser = null,
            CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin can view all tagger invoices." });

            var rates = await TaggingWorkflowStore.LoadPayRatesAsync(_connection, ct);
            var today = DateOnly.FromDateTime(DateTime.UtcNow);
            var isPast = string.Equals(period, "past", StringComparison.OrdinalIgnoreCase);
            var win = TaggingWorkflowStore.BillingWindow(today, isPast ? -1 : 0);

            var taggers = new List<string>();
            await using (var cmd = new NpgsqlCommand(@"
SELECT name FROM (
    SELECT DISTINCT name FROM (
        SELECT name FROM frl.frl_camera_movement_users WHERE NOT is_admin
        UNION
        SELECT tagger AS name FROM frl.frl_movie_tagger_assignments
        UNION
        SELECT tagger AS name FROM frl.frl_tagging_invoices
    ) u
    WHERE name IS NOT NULL AND trim(name) <> ''
) d
ORDER BY lower(name);", _connection))
            await using (var r = await cmd.ExecuteReaderAsync(ct))
            {
                while (await r.ReadAsync(ct))
                    taggers.Add(r.GetString(0));
            }

            var rows = new List<object>();
            foreach (var t in taggers)
            {
                var inv = await BuildInvoiceAsync(t, win.Start, win.End, win.DueDate, win.PayDate, rates, ct);
                rows.Add(new
                {
                    tagger = t,
                    titleCount = inv.Lines.Count,
                    shotCount = inv.TotalShots,
                    computedPay = inv.ComputedPay,
                    manualOverrideAmount = inv.ManualOverrideAmount,
                    totalPay = inv.TotalPay,
                    status = inv.Status,
                    submittedAt = inv.SubmittedAt,
                    paidAt = inv.PaidAt
                });
            }

            return Ok(new
            {
                period = isPast ? "past" : "upcoming",
                periodStart = TaggingDropStore.Format(win.Start),
                periodEnd = TaggingDropStore.Format(win.End),
                dueDate = TaggingDropStore.Format(win.DueDate),
                payDate = TaggingDropStore.Format(win.PayDate),
                taggers = rows
            });
        }

        [HttpPost("submit")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> SubmitInvoice(
            [FromBody] SubmitInvoiceRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            var tagger = string.IsNullOrWhiteSpace(request.Tagger) ? actingUser : request.Tagger.Trim();
            if (actingUser == "" || tagger == "")
                return BadRequest(new { error = "actingUser and tagger are required." });

            await EnsureReadyAsync(ct);
            if (!string.Equals(actingUser, tagger, StringComparison.OrdinalIgnoreCase)
                && !await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "You can only submit your own invoice." });

            var (start, end, due, pay) = ResolveWindow(request.PeriodStart, request.PeriodEnd);
            await using var cmd = new NpgsqlCommand(@"
INSERT INTO frl.frl_tagging_invoices (tagger, period_start, period_end, due_date, pay_date, status, submitted_at)
VALUES (@tagger, @start, @end, @due, @pay, 'to_be_paid', now())
ON CONFLICT (tagger, period_start, period_end) DO UPDATE
SET status = CASE WHEN frl_tagging_invoices.status = 'paid' THEN 'paid' ELSE 'to_be_paid' END,
    submitted_at = COALESCE(frl_tagging_invoices.submitted_at, now()),
    updated_at = now();", _connection);
            cmd.Parameters.AddWithValue("@tagger", tagger);
            cmd.Parameters.AddWithValue("@start", start);
            cmd.Parameters.AddWithValue("@end", end);
            cmd.Parameters.AddWithValue("@due", due);
            cmd.Parameters.AddWithValue("@pay", pay);
            await cmd.ExecuteNonQueryAsync(ct);

            return Ok(new { tagger, status = "to_be_paid" });
        }

        [HttpPost("request-adjustment")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> RequestAdjustment(
            [FromBody] AdjustmentRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            var tagger = string.IsNullOrWhiteSpace(request.Tagger) ? actingUser : request.Tagger.Trim();
            var note = (request.Note ?? "").Trim();
            if (actingUser == "" || tagger == "" || note == "")
                return BadRequest(new { error = "actingUser, tagger, and note are required." });

            await EnsureReadyAsync(ct);
            if (!string.Equals(actingUser, tagger, StringComparison.OrdinalIgnoreCase)
                && !await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "You can only request an adjustment on your own invoice." });

            var (start, end, due, pay) = ResolveWindow(request.PeriodStart, request.PeriodEnd);
            await using var cmd = new NpgsqlCommand(@"
INSERT INTO frl.frl_tagging_invoices (tagger, period_start, period_end, due_date, pay_date, status, adjustment_note)
VALUES (@tagger, @start, @end, @due, @pay, 'adjustment_requested', @note)
ON CONFLICT (tagger, period_start, period_end) DO UPDATE
SET status = CASE WHEN frl_tagging_invoices.status = 'paid' THEN 'paid' ELSE 'adjustment_requested' END,
    adjustment_note = @note,
    updated_at = now();", _connection);
            cmd.Parameters.AddWithValue("@tagger", tagger);
            cmd.Parameters.AddWithValue("@start", start);
            cmd.Parameters.AddWithValue("@end", end);
            cmd.Parameters.AddWithValue("@due", due);
            cmd.Parameters.AddWithValue("@pay", pay);
            cmd.Parameters.AddWithValue("@note", note);
            await cmd.ExecuteNonQueryAsync(ct);

            return Ok(new { tagger, status = "adjustment_requested", adjustmentNote = note });
        }

        [HttpPost("override")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> ManualOverride(
            [FromBody] OverrideInvoiceRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            var tagger = (request.Tagger ?? "").Trim();
            if (actingUser == "" || tagger == "")
                return BadRequest(new { error = "actingUser and tagger are required." });

            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin can apply a manual override." });

            var (start, end, due, pay) = ResolveWindow(request.PeriodStart, request.PeriodEnd);
            await using var cmd = new NpgsqlCommand(@"
INSERT INTO frl.frl_tagging_invoices (
    tagger, period_start, period_end, due_date, pay_date,
    manual_override_amount, manual_override_note)
VALUES (@tagger, @start, @end, @due, @pay, @amount, @note)
ON CONFLICT (tagger, period_start, period_end) DO UPDATE
SET manual_override_amount = @amount,
    manual_override_note = @note,
    updated_at = now();", _connection);
            cmd.Parameters.AddWithValue("@tagger", tagger);
            cmd.Parameters.AddWithValue("@start", start);
            cmd.Parameters.AddWithValue("@end", end);
            cmd.Parameters.AddWithValue("@due", due);
            cmd.Parameters.AddWithValue("@pay", pay);
            cmd.Parameters.Add(new NpgsqlParameter("@amount", NpgsqlDbType.Numeric)
                { Value = (object?)request.ManualOverrideAmount ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@note", NpgsqlDbType.Text)
                { Value = string.IsNullOrWhiteSpace(request.ManualOverrideNote) ? DBNull.Value : request.ManualOverrideNote.Trim() });
            await cmd.ExecuteNonQueryAsync(ct);

            return Ok(new { tagger, manualOverrideAmount = request.ManualOverrideAmount });
        }

        [HttpPost("pay")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> MarkPaid(
            [FromBody] PayInvoiceRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            var tagger = (request.Tagger ?? "").Trim();
            if (actingUser == "" || tagger == "")
                return BadRequest(new { error = "actingUser and tagger are required." });

            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin can mark an invoice paid." });

            var (start, end, due, pay) = ResolveWindow(request.PeriodStart, request.PeriodEnd);
            var rates = await TaggingWorkflowStore.LoadPayRatesAsync(_connection, ct);
            var snapshot = await BuildInvoiceAsync(tagger, start, end, due, pay, rates, ct);
            await using var cmd = new NpgsqlCommand(@"
INSERT INTO frl.frl_tagging_invoices (tagger, period_start, period_end, due_date, pay_date, status, paid_total, paid_at, paid_by)
VALUES (@tagger, @start, @end, @due, @pay, 'paid', @paidTotal, now(), @user)
ON CONFLICT (tagger, period_start, period_end) DO UPDATE
SET status = 'paid',
    paid_total = COALESCE(frl.frl_tagging_invoices.paid_total, @paidTotal),
    paid_at = now(),
    paid_by = @user,
    updated_at = now();", _connection);
            cmd.Parameters.AddWithValue("@tagger", tagger);
            cmd.Parameters.AddWithValue("@start", start);
            cmd.Parameters.AddWithValue("@end", end);
            cmd.Parameters.AddWithValue("@due", due);
            cmd.Parameters.AddWithValue("@pay", pay);
            cmd.Parameters.AddWithValue("@paidTotal", snapshot.TotalPay);
            cmd.Parameters.AddWithValue("@user", actingUser);
            await cmd.ExecuteNonQueryAsync(ct);

            return Ok(new { tagger, status = "paid", paidTotal = snapshot.TotalPay });
        }

        private sealed class InvoiceLine
        {
            public int MovieId { get; set; }
            public string Title { get; set; } = "";
            public int? Year { get; set; }
            public string MediaType { get; set; } = "";
            public string PayRate { get; set; } = "Standard";
            public int ShotCount { get; set; }
            public decimal PayPerShot { get; set; }
            public decimal PayPerTitle { get; set; }
            public DateTime? CompletedAt { get; set; }
        }

        private sealed class InvoiceDto
        {
            public string Tagger { get; set; } = "";
            public string PeriodStart { get; set; } = "";
            public string PeriodEnd { get; set; } = "";
            public string DueDate { get; set; } = "";
            public string PayDate { get; set; } = "";
            public string Status { get; set; } = "yet_to_submit";
            public string? AdjustmentNote { get; set; }
            public decimal? ManualOverrideAmount { get; set; }
            public string? ManualOverrideNote { get; set; }
            public decimal? PaidTotal { get; set; }
            public DateTime? SubmittedAt { get; set; }
            public DateTime? PaidAt { get; set; }
            public string? PaidBy { get; set; }
            public int TotalShots { get; set; }
            public decimal ComputedPay { get; set; }
            public decimal TotalPay { get; set; }
            public bool HasStoredRow { get; set; }
            public List<InvoiceLine> Lines { get; set; } = new();
        }

        private async Task<InvoiceDto> BuildInvoiceAsync(
            string tagger, DateOnly start, DateOnly end, DateOnly due, DateOnly pay,
            IReadOnlyList<TaggingWorkflowStore.PayRate> rates, CancellationToken ct)
        {
            var dto = new InvoiceDto
            {
                Tagger = tagger,
                PeriodStart = TaggingDropStore.Format(start),
                PeriodEnd = TaggingDropStore.Format(end),
                DueDate = TaggingDropStore.Format(due),
                PayDate = TaggingDropStore.Format(pay)
            };

            await using (var sCmd = new NpgsqlCommand(@"
SELECT status, adjustment_note, manual_override_amount, manual_override_note,
       submitted_at, paid_at, paid_by, paid_total
FROM frl.frl_tagging_invoices
WHERE lower(tagger) = lower(@tagger) AND period_start = @start AND period_end = @end
LIMIT 1;", _connection))
            {
                sCmd.Parameters.AddWithValue("@tagger", tagger);
                sCmd.Parameters.AddWithValue("@start", start);
                sCmd.Parameters.AddWithValue("@end", end);
                await using var r = await sCmd.ExecuteReaderAsync(ct);
                if (await r.ReadAsync(ct))
                {
                    dto.HasStoredRow = true;
                    dto.Status = r.GetString(0);
                    dto.AdjustmentNote = r.IsDBNull(1) ? null : r.GetString(1);
                    dto.ManualOverrideAmount = r.IsDBNull(2) ? (decimal?)null : r.GetDecimal(2);
                    dto.ManualOverrideNote = r.IsDBNull(3) ? null : r.GetString(3);
                    dto.SubmittedAt = r.IsDBNull(4) ? (DateTime?)null : r.GetDateTime(4);
                    dto.PaidAt = r.IsDBNull(5) ? (DateTime?)null : r.GetDateTime(5);
                    dto.PaidBy = r.IsDBNull(6) ? null : r.GetString(6);
                    dto.PaidTotal = r.IsDBNull(7) ? (decimal?)null : r.GetDecimal(7);
                }
            }

            var startTs = start.ToDateTime(TimeOnly.MinValue, DateTimeKind.Utc);
            var endTs = end.AddDays(1).ToDateTime(TimeOnly.MinValue, DateTimeKind.Utc);

            await using (var cmd = new NpgsqlCommand(@"
SELECT a.movie_id, COALESCE(m.title, '') AS title, m.year, m.media_type::text,
       COALESCE(shots.cnt, 0) AS shot_count,
       COALESCE(a.ready_to_drop_at, a.tags_confirmed_at, a.updated_at) AS completed_at
FROM frl.frl_movie_tagger_assignments a
LEFT JOIN frl.frl_movies m ON m.idnum = a.movie_id
LEFT JOIN (
    SELECT movie_id, COUNT(*)::int AS cnt
    FROM frl.frl_movie_key_images
    WHERE decision = 'kept'
    GROUP BY movie_id
) shots ON shots.movie_id = a.movie_id
WHERE lower(a.tagger) = lower(@tagger)
  AND a.status IN ('tags_confirmed', 'ready_to_drop')
  AND COALESCE(a.ready_to_drop_at, a.tags_confirmed_at, a.updated_at) >= @startTs
  AND COALESCE(a.ready_to_drop_at, a.tags_confirmed_at, a.updated_at) < @endTs
ORDER BY completed_at, a.movie_id;", _connection))
            {
                cmd.Parameters.AddWithValue("@tagger", tagger);
                cmd.Parameters.AddWithValue("@startTs", startTs);
                cmd.Parameters.AddWithValue("@endTs", endTs);

                var cumulative = 0;
                await using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    var shots = r.GetInt32(4);
                    var tier = TaggingWorkflowStore.PickPayRate(cumulative, rates);
                    cumulative += shots;
                    var payTitle = Math.Round(shots * tier.RatePerShot, 2, MidpointRounding.AwayFromZero);
                    dto.Lines.Add(new InvoiceLine
                    {
                        MovieId = r.GetInt32(0),
                        Title = r.GetString(1),
                        Year = r.IsDBNull(2) ? (int?)null : r.GetInt32(2),
                        MediaType = r.IsDBNull(3) ? "" : r.GetString(3),
                        PayRate = tier.Tier,
                        ShotCount = shots,
                        PayPerShot = tier.RatePerShot,
                        PayPerTitle = payTitle,
                        CompletedAt = r.IsDBNull(5) ? (DateTime?)null : r.GetDateTime(5)
                    });
                }
            }

            dto.TotalShots = dto.Lines.Sum(l => l.ShotCount);
            dto.ComputedPay = dto.Lines.Sum(l => l.PayPerTitle);
            dto.TotalPay = string.Equals(dto.Status, "paid", StringComparison.OrdinalIgnoreCase) && dto.PaidTotal.HasValue
                ? dto.PaidTotal.Value
                : (dto.ManualOverrideAmount ?? dto.ComputedPay);
            return dto;
        }

        private static (DateOnly Start, DateOnly End, DateOnly Due, DateOnly Pay) ResolveWindow(
            string? periodStart, string? periodEnd)
        {
            var s = TaggingDropStore.Parse(periodStart);
            var e = TaggingDropStore.Parse(periodEnd);
            if (s != null && e != null)
                return (s.Value, e.Value, e.Value.AddDays(-1), e.Value);
            return TaggingWorkflowStore.BillingWindow(DateOnly.FromDateTime(DateTime.UtcNow), 0);
        }

        private async Task EnsureReadyAsync(CancellationToken ct)
        {
            if (_connection.State != ConnectionState.Open)
                await _connection.OpenAsync(ct);
            await SchemaOnce.EnsureAsync(_connection, TaggingWorkflowStore.Schema, ct);
        }

        private async Task<bool> IsAdminAsync(string? name, CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(name)) return false;
            await using var cmd = new NpgsqlCommand(
                "SELECT is_admin FROM frl.frl_camera_movement_users WHERE lower(name) = lower(@name) LIMIT 1;",
                _connection);
            cmd.Parameters.AddWithValue("@name", name.Trim());
            return await cmd.ExecuteScalarAsync(ct) is bool isAdmin && isAdmin;
        }
    }
}
