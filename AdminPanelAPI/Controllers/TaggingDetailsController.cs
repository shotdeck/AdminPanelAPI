using AdminPanelAPI.Services;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Npgsql;
using NpgsqlTypes;
using System.Data;
using System.Text.Json;

namespace ShotDeckSearch.Controllers
{
    /// <summary>
    /// Extended tagging workflow endpoints matching the updated Figma board:
    /// Edit Title Details (stored separately from frl_movies),
    /// Set / Story / Filming Location per shot,
    /// Technical (glossary) &amp; Story Specific Custom Tags per shot,
    /// and the QC Queue / Send Back / Mark Ready to Drop actions.
    /// </summary>
    [ApiController]
    [Route("api/admin/movie-tagging")]
    public sealed class TaggingDetailsController : ControllerBase
    {
        private const string PosterBaseUrl = "https://image.tmdb.org/t/p/w342";

        private readonly NpgsqlConnection _connection;

        public TaggingDetailsController(NpgsqlConnection connection)
        {
            _connection = connection;
        }

        public sealed class SaveTitleDetailsRequest
        {
            public Dictionary<string, JsonElement>? Details { get; set; }
            public bool Complete { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class SaveLocationsRequest
        {
            public int MovieId { get; set; }
            public long[]? KeyImageIds { get; set; }
            public string? SetGeneral { get; set; }
            public string? SetSpecific { get; set; }
            public string? StoryPlanet { get; set; }
            public string? StoryContinent { get; set; }
            public string? StoryCountry { get; set; }
            public string? StoryState { get; set; }
            public string? StoryCity { get; set; }
            public string? StoryAddress { get; set; }
            public string? FilmingPlanet { get; set; }
            public string? FilmingContinent { get; set; }
            public string? FilmingCountry { get; set; }
            public string? FilmingState { get; set; }
            public string? FilmingCity { get; set; }
            public string? FilmingAddress { get; set; }
            public bool ClearUnset { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class CustomTagBatchRequest
        {
            public int MovieId { get; set; }
            public long[]? KeyImageIds { get; set; }
            /// <summary>"technical" or "story".</summary>
            public string? Kind { get; set; }
            public string? Tag { get; set; }
            /// <summary>"add" or "remove".</summary>
            public string? Action { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class QcSendBackItem
        {
            public int MovieId { get; set; }
            public string? Category { get; set; }
            public string? Note { get; set; }
            public long[]? KeyImageIds { get; set; }
        }

        public sealed class QcSendBackRequest
        {
            public List<QcSendBackItem>? Items { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class QcReadyRequest
        {
            public int[]? MovieIds { get; set; }
            public string? ActingUser { get; set; }
        }

        // ── Edit Title Details ──────────────────────────────────────────

        [HttpGet("title-details/{movieId:int}")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetTitleDetails(int movieId, CancellationToken ct = default)
        {
            if (movieId <= 0)
                return BadRequest(new { error = "movieId is required." });

            await EnsureReadyAsync(ct);

            var movieDefaults = new Dictionary<string, object?>();
            await using (var mCmd = new NpgsqlCommand(
                "SELECT to_jsonb(m) FROM frl.frl_movies m WHERE m.idnum = @movieId LIMIT 1;", _connection))
            {
                mCmd.Parameters.AddWithValue("@movieId", movieId);
                var raw = await mCmd.ExecuteScalarAsync(ct) as string;
                if (!string.IsNullOrWhiteSpace(raw))
                {
                    using var doc = JsonDocument.Parse(raw);
                    foreach (var prop in doc.RootElement.EnumerateObject())
                        movieDefaults[prop.Name] = prop.Value.Clone();
                }
            }

            Dictionary<string, JsonElement>? saved = null;
            string? completedBy = null;
            DateTime? completedAt = null;
            string? updatedBy = null;
            DateTime? updatedAt = null;

            await using (var dCmd = new NpgsqlCommand(@"
SELECT details::text, completed_by, completed_at, updated_by, updated_at
FROM frl.frl_tagging_title_details
WHERE movie_id = @movieId;", _connection))
            {
                dCmd.Parameters.AddWithValue("@movieId", movieId);
                await using var reader = await dCmd.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    var json = reader.IsDBNull(0) ? "{}" : reader.GetString(0);
                    saved = JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(json);
                    completedBy = reader.IsDBNull(1) ? null : reader.GetString(1);
                    completedAt = reader.IsDBNull(2) ? (DateTime?)null : reader.GetDateTime(2);
                    updatedBy = reader.IsDBNull(3) ? null : reader.GetString(3);
                    updatedAt = reader.IsDBNull(4) ? (DateTime?)null : reader.GetDateTime(4);
                }
            }

            return Ok(new
            {
                movieId,
                defaults = movieDefaults,
                details = saved ?? new Dictionary<string, JsonElement>(),
                completedBy,
                completedAt,
                updatedBy,
                updatedAt
            });
        }

        [HttpPut("title-details/{movieId:int}")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> SaveTitleDetails(
            int movieId, [FromBody] SaveTitleDetailsRequest request, CancellationToken ct = default)
        {
            if (movieId <= 0)
                return BadRequest(new { error = "movieId is required." });
            var actingUser = (request.ActingUser ?? "").Trim();
            if (actingUser == "")
                return BadRequest(new { error = "actingUser is required." });

            await EnsureReadyAsync(ct);
            if (!await CanEditMovieAsync(movieId, actingUser, ct))
                return StatusCode(403, new { error = "Only the assigned tagger or an admin can edit title details." });

            var json = JsonSerializer.Serialize(request.Details ?? new Dictionary<string, JsonElement>());
            await using (var cmd = new NpgsqlCommand(@"
INSERT INTO frl.frl_tagging_title_details (movie_id, details, completed_by, completed_at, updated_by, updated_at)
VALUES (@movieId, @details::jsonb,
        CASE WHEN @complete THEN @user ELSE NULL END,
        CASE WHEN @complete THEN now() ELSE NULL END,
        @user, now())
ON CONFLICT (movie_id) DO UPDATE
SET details = EXCLUDED.details,
    completed_by = CASE WHEN @complete THEN @user ELSE frl_tagging_title_details.completed_by END,
    completed_at = CASE WHEN @complete THEN COALESCE(frl_tagging_title_details.completed_at, now())
                        ELSE frl_tagging_title_details.completed_at END,
    updated_by = @user,
    updated_at = now();", _connection))
            {
                cmd.Parameters.AddWithValue("@movieId", movieId);
                cmd.Parameters.AddWithValue("@details", json);
                cmd.Parameters.AddWithValue("@complete", request.Complete);
                cmd.Parameters.AddWithValue("@user", actingUser);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            if (request.Complete)
            {
                await using var adv = new NpgsqlCommand(@"
UPDATE frl.frl_movie_tagger_assignments
SET title_details_at = COALESCE(title_details_at, now()),
    status = CASE
        WHEN status IN ('tagger_allocated', 'movie_watched', 'key_images_extracted')
            THEN 'title_details_done'
        ELSE status
    END,
    updated_at = now()
WHERE movie_id = @movieId;", _connection);
                adv.Parameters.AddWithValue("@movieId", movieId);
                await adv.ExecuteNonQueryAsync(ct);
            }

            return Ok(new { movieId, saved = true, completed = request.Complete });
        }

        // ── Set / Story / Filming Locations ─────────────────────────────

        [HttpGet("locations")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetLocations(
            [FromQuery] int? movieId = null,
            [FromQuery] string? movieIds = null,
            CancellationToken ct = default)
        {
            var ids = ParseMovieIds(movieId, movieIds);
            if (ids.Count == 0)
                return BadRequest(new { error = "movieId or movieIds is required." });

            await EnsureReadyAsync(ct);

            var locations = new List<object>();
            await using var cmd = new NpgsqlCommand(@"
SELECT key_image_id, movie_id,
       set_general, set_specific,
       story_planet, story_continent, story_country, story_state, story_city, story_address,
       filming_planet, filming_continent, filming_country, filming_state, filming_city, filming_address,
       updated_by, updated_at
FROM frl.frl_tagging_shot_locations
WHERE movie_id = ANY(@ids)
ORDER BY key_image_id;", _connection);
            cmd.Parameters.AddWithValue("@ids", ids.ToArray());

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                locations.Add(new
                {
                    keyImageId = reader.GetInt64(0),
                    movieId = reader.GetInt32(1),
                    setGeneral = reader.IsDBNull(2) ? null : reader.GetString(2),
                    setSpecific = reader.IsDBNull(3) ? null : reader.GetString(3),
                    storyPlanet = reader.IsDBNull(4) ? null : reader.GetString(4),
                    storyContinent = reader.IsDBNull(5) ? null : reader.GetString(5),
                    storyCountry = reader.IsDBNull(6) ? null : reader.GetString(6),
                    storyState = reader.IsDBNull(7) ? null : reader.GetString(7),
                    storyCity = reader.IsDBNull(8) ? null : reader.GetString(8),
                    storyAddress = reader.IsDBNull(9) ? null : reader.GetString(9),
                    filmingPlanet = reader.IsDBNull(10) ? null : reader.GetString(10),
                    filmingContinent = reader.IsDBNull(11) ? null : reader.GetString(11),
                    filmingCountry = reader.IsDBNull(12) ? null : reader.GetString(12),
                    filmingState = reader.IsDBNull(13) ? null : reader.GetString(13),
                    filmingCity = reader.IsDBNull(14) ? null : reader.GetString(14),
                    filmingAddress = reader.IsDBNull(15) ? null : reader.GetString(15),
                    updatedBy = reader.IsDBNull(16) ? null : reader.GetString(16),
                    updatedAt = reader.GetDateTime(17)
                });
            }

            return Ok(new { locations });
        }

        [HttpPut("locations")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> SaveLocations(
            [FromBody] SaveLocationsRequest request, CancellationToken ct = default)
        {
            if (request.MovieId <= 0)
                return BadRequest(new { error = "movieId is required." });
            if (request.KeyImageIds == null || request.KeyImageIds.Length == 0)
                return BadRequest(new { error = "keyImageIds is required." });
            var actingUser = (request.ActingUser ?? "").Trim();
            if (actingUser == "")
                return BadRequest(new { error = "actingUser is required." });

            await EnsureReadyAsync(ct);
            if (!await CanEditMovieAsync(request.MovieId, actingUser, ct))
                return StatusCode(403, new { error = "Only the assigned tagger or an admin can edit locations." });

            var ids = request.KeyImageIds.Distinct().ToArray();
            var sql = request.ClearUnset
                ? @"
INSERT INTO frl.frl_tagging_shot_locations (
    key_image_id, movie_id, set_general, set_specific,
    story_planet, story_continent, story_country, story_state, story_city, story_address,
    filming_planet, filming_continent, filming_country, filming_state, filming_city, filming_address,
    updated_by, updated_at)
SELECT k.id, k.movie_id, @setGeneral, @setSpecific,
       @storyPlanet, @storyContinent, @storyCountry, @storyState, @storyCity, @storyAddress,
       @filmingPlanet, @filmingContinent, @filmingCountry, @filmingState, @filmingCity, @filmingAddress,
       @user, now()
FROM frl.frl_movie_key_images k
WHERE k.id = ANY(@ids) AND k.movie_id = @movieId
ON CONFLICT (key_image_id) DO UPDATE SET
    set_general = EXCLUDED.set_general,
    set_specific = EXCLUDED.set_specific,
    story_planet = EXCLUDED.story_planet,
    story_continent = EXCLUDED.story_continent,
    story_country = EXCLUDED.story_country,
    story_state = EXCLUDED.story_state,
    story_city = EXCLUDED.story_city,
    story_address = EXCLUDED.story_address,
    filming_planet = EXCLUDED.filming_planet,
    filming_continent = EXCLUDED.filming_continent,
    filming_country = EXCLUDED.filming_country,
    filming_state = EXCLUDED.filming_state,
    filming_city = EXCLUDED.filming_city,
    filming_address = EXCLUDED.filming_address,
    updated_by = EXCLUDED.updated_by,
    updated_at = now();"
                : @"
INSERT INTO frl.frl_tagging_shot_locations (
    key_image_id, movie_id, set_general, set_specific,
    story_planet, story_continent, story_country, story_state, story_city, story_address,
    filming_planet, filming_continent, filming_country, filming_state, filming_city, filming_address,
    updated_by, updated_at)
SELECT k.id, k.movie_id, @setGeneral, @setSpecific,
       @storyPlanet, @storyContinent, @storyCountry, @storyState, @storyCity, @storyAddress,
       @filmingPlanet, @filmingContinent, @filmingCountry, @filmingState, @filmingCity, @filmingAddress,
       @user, now()
FROM frl.frl_movie_key_images k
WHERE k.id = ANY(@ids) AND k.movie_id = @movieId
ON CONFLICT (key_image_id) DO UPDATE SET
    set_general = COALESCE(EXCLUDED.set_general, frl_tagging_shot_locations.set_general),
    set_specific = COALESCE(EXCLUDED.set_specific, frl_tagging_shot_locations.set_specific),
    story_planet = COALESCE(EXCLUDED.story_planet, frl_tagging_shot_locations.story_planet),
    story_continent = COALESCE(EXCLUDED.story_continent, frl_tagging_shot_locations.story_continent),
    story_country = COALESCE(EXCLUDED.story_country, frl_tagging_shot_locations.story_country),
    story_state = COALESCE(EXCLUDED.story_state, frl_tagging_shot_locations.story_state),
    story_city = COALESCE(EXCLUDED.story_city, frl_tagging_shot_locations.story_city),
    story_address = COALESCE(EXCLUDED.story_address, frl_tagging_shot_locations.story_address),
    filming_planet = COALESCE(EXCLUDED.filming_planet, frl_tagging_shot_locations.filming_planet),
    filming_continent = COALESCE(EXCLUDED.filming_continent, frl_tagging_shot_locations.filming_continent),
    filming_country = COALESCE(EXCLUDED.filming_country, frl_tagging_shot_locations.filming_country),
    filming_state = COALESCE(EXCLUDED.filming_state, frl_tagging_shot_locations.filming_state),
    filming_city = COALESCE(EXCLUDED.filming_city, frl_tagging_shot_locations.filming_city),
    filming_address = COALESCE(EXCLUDED.filming_address, frl_tagging_shot_locations.filming_address),
    updated_by = EXCLUDED.updated_by,
    updated_at = now();";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@ids", ids);
            cmd.Parameters.AddWithValue("@movieId", request.MovieId);
            AddNullableText(cmd, "@setGeneral", request.SetGeneral);
            AddNullableText(cmd, "@setSpecific", request.SetSpecific);
            AddNullableText(cmd, "@storyPlanet", request.StoryPlanet);
            AddNullableText(cmd, "@storyContinent", request.StoryContinent);
            AddNullableText(cmd, "@storyCountry", request.StoryCountry);
            AddNullableText(cmd, "@storyState", request.StoryState);
            AddNullableText(cmd, "@storyCity", request.StoryCity);
            AddNullableText(cmd, "@storyAddress", request.StoryAddress);
            AddNullableText(cmd, "@filmingPlanet", request.FilmingPlanet);
            AddNullableText(cmd, "@filmingContinent", request.FilmingContinent);
            AddNullableText(cmd, "@filmingCountry", request.FilmingCountry);
            AddNullableText(cmd, "@filmingState", request.FilmingState);
            AddNullableText(cmd, "@filmingCity", request.FilmingCity);
            AddNullableText(cmd, "@filmingAddress", request.FilmingAddress);
            cmd.Parameters.AddWithValue("@user", actingUser);

            var affected = await cmd.ExecuteNonQueryAsync(ct);
            return Ok(new { updated = affected });
        }

        // ── Technical (Glossary) & Custom Story Tags ────────────────────

        [HttpGet("custom-tags")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetCustomTags(
            [FromQuery] int? movieId = null,
            [FromQuery] string? movieIds = null,
            [FromQuery] string? kind = null,
            CancellationToken ct = default)
        {
            var ids = ParseMovieIds(movieId, movieIds);
            if (ids.Count == 0)
                return BadRequest(new { error = "movieId or movieIds is required." });

            await EnsureReadyAsync(ct);

            var kindFilter = string.IsNullOrWhiteSpace(kind) ? "" : " AND kind = @kind";
            await using var cmd = new NpgsqlCommand($@"
SELECT id, key_image_id, movie_id, kind, tag, created_by, created_at
FROM frl.frl_tagging_shot_custom_tags
WHERE movie_id = ANY(@ids){kindFilter}
ORDER BY kind, tag, key_image_id;", _connection);
            cmd.Parameters.AddWithValue("@ids", ids.ToArray());
            if (!string.IsNullOrWhiteSpace(kind))
                cmd.Parameters.AddWithValue("@kind", kind.Trim().ToLowerInvariant());

            var rows = new List<object>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(new
                {
                    id = reader.GetInt64(0),
                    keyImageId = reader.GetInt64(1),
                    movieId = reader.GetInt32(2),
                    kind = reader.GetString(3),
                    tag = reader.GetString(4),
                    createdBy = reader.IsDBNull(5) ? null : reader.GetString(5),
                    createdAt = reader.GetDateTime(6)
                });
            }

            return Ok(new { tags = rows });
        }

        [HttpPut("custom-tags/batch")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> BatchCustomTags(
            [FromBody] CustomTagBatchRequest request, CancellationToken ct = default)
        {
            var kind = (request.Kind ?? "story").Trim().ToLowerInvariant();
            if (kind != "technical" && kind != "story")
                return BadRequest(new { error = "kind must be 'technical' or 'story'." });
            var tag = (request.Tag ?? "").Trim();
            if (tag == "")
                return BadRequest(new { error = "tag is required." });
            if (request.KeyImageIds == null || request.KeyImageIds.Length == 0)
                return BadRequest(new { error = "keyImageIds is required." });
            var actingUser = (request.ActingUser ?? "").Trim();
            if (actingUser == "")
                return BadRequest(new { error = "actingUser is required." });
            var action = (request.Action ?? "add").Trim().ToLowerInvariant();
            if (action != "add" && action != "remove")
                return BadRequest(new { error = "action must be 'add' or 'remove'." });

            await EnsureReadyAsync(ct);

            var ids = request.KeyImageIds.Distinct().ToArray();
            // Verify user can edit every referenced movie
            var movieIds = new List<int>();
            await using (var mCmd = new NpgsqlCommand(
                "SELECT DISTINCT movie_id FROM frl.frl_movie_key_images WHERE id = ANY(@ids);", _connection))
            {
                mCmd.Parameters.AddWithValue("@ids", ids);
                await using var r = await mCmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct)) movieIds.Add(r.GetInt32(0));
            }
            foreach (var mid in movieIds)
            {
                if (!await CanEditMovieAsync(mid, actingUser, ct))
                    return StatusCode(403, new { error = $"Not allowed to edit tags for movie {mid}." });
            }

            int affected;
            if (action == "add")
            {
                await using var cmd = new NpgsqlCommand(@"
INSERT INTO frl.frl_tagging_shot_custom_tags (key_image_id, movie_id, kind, tag, created_by)
SELECT k.id, k.movie_id, @kind, @tag, @user
FROM frl.frl_movie_key_images k
WHERE k.id = ANY(@ids)
ON CONFLICT (key_image_id, kind, tag) DO NOTHING;", _connection);
                cmd.Parameters.AddWithValue("@ids", ids);
                cmd.Parameters.AddWithValue("@kind", kind);
                cmd.Parameters.AddWithValue("@tag", tag);
                cmd.Parameters.AddWithValue("@user", actingUser);
                affected = await cmd.ExecuteNonQueryAsync(ct);
            }
            else
            {
                await using var cmd = new NpgsqlCommand(@"
DELETE FROM frl.frl_tagging_shot_custom_tags
WHERE key_image_id = ANY(@ids) AND kind = @kind AND lower(tag) = lower(@tag);", _connection);
                cmd.Parameters.AddWithValue("@ids", ids);
                cmd.Parameters.AddWithValue("@kind", kind);
                cmd.Parameters.AddWithValue("@tag", tag);
                affected = await cmd.ExecuteNonQueryAsync(ct);
            }

            return Ok(new { action, kind, tag, affected });
        }

        // ── QC Queue, Send Back to Tagger, Mark Ready to Drop ───────────

        [HttpGet("qc-queue")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetQcQueue(CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var sql = $@"
SELECT a.movie_id, a.tagger, a.status, a.updated_at,
       COALESCE(m.title, '') AS title, m.year, m.media_type::text AS media_type, m.poster,
       d.drop_date, COALESCE(a.due_date_override, t.due_date_override, d.due_date),
       COALESCE(t.priority, false),
       COALESCE(shots.cnt, 0) AS shot_count,
       COALESCE(qn.open_cnt, 0) AS open_qc_notes,
       COALESCE(qn.addressed_cnt, 0) AS addressed_qc_notes,
       a.qc_returned_at, a.ready_to_drop_at, a.ready_to_drop_by
FROM frl.frl_movie_tagger_assignments a
LEFT JOIN frl.frl_movies m ON m.idnum = a.movie_id
{TaggingDropStore.AssignmentJoin}
LEFT JOIN (
    SELECT movie_id, COUNT(*)::int AS cnt
    FROM frl.frl_movie_key_images
    WHERE decision = 'kept'
    GROUP BY movie_id
) shots ON shots.movie_id = a.movie_id
LEFT JOIN (
    SELECT movie_id,
           COUNT(*) FILTER (WHERE addressed_at IS NULL)::int AS open_cnt,
           COUNT(*) FILTER (WHERE addressed_at IS NOT NULL)::int AS addressed_cnt
    FROM frl.frl_tagging_qc_notes
    GROUP BY movie_id
) qn ON qn.movie_id = a.movie_id
WHERE a.status IN ('tags_confirmed', 'ready_to_drop', 'primary_tags_done')
   OR COALESCE(qn.open_cnt, 0) > 0
   OR COALESCE(qn.addressed_cnt, 0) > 0
ORDER BY COALESCE(t.priority, false) DESC, d.drop_date NULLS LAST, a.updated_at DESC;";

            var titles = new List<object>();
            await using var cmd = new NpgsqlCommand(sql, _connection);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                titles.Add(new
                {
                    movieId = reader.GetInt32(0),
                    tagger = reader.GetString(1),
                    status = reader.GetString(2),
                    updatedAt = reader.GetDateTime(3),
                    title = reader.GetString(4),
                    year = reader.IsDBNull(5) ? (int?)null : reader.GetInt32(5),
                    mediaType = reader.IsDBNull(6) ? "" : reader.GetString(6),
                    poster = reader.IsDBNull(7) ? null : PosterBaseUrl + reader.GetString(7),
                    dropDate = reader.IsDBNull(8) ? null : TaggingDropStore.Format(TaggingDropStore.ReadDate(reader, 8)),
                    dueDate = reader.IsDBNull(9) ? null : TaggingDropStore.Format(TaggingDropStore.ReadDate(reader, 9)),
                    priority = reader.GetBoolean(10),
                    shotCount = reader.GetInt32(11),
                    openQcNotes = reader.GetInt32(12),
                    addressedQcNotes = reader.GetInt32(13),
                    qcReturnedAt = reader.IsDBNull(14) ? (DateTime?)null : reader.GetDateTime(14),
                    readyToDropAt = reader.IsDBNull(15) ? (DateTime?)null : reader.GetDateTime(15),
                    readyToDropBy = reader.IsDBNull(16) ? null : reader.GetString(16)
                });
            }

            return Ok(new { titles });
        }

        [HttpPost("qc/send-back")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> SendBackToTagger(
            [FromBody] QcSendBackRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (actingUser == "")
                return BadRequest(new { error = "actingUser is required." });
            if (request.Items == null || request.Items.Count == 0)
                return BadRequest(new { error = "items is required." });

            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin/QC reviewer can send titles back to a tagger." });

            var created = 0;
            var movieIds = new HashSet<int>();
            foreach (var item in request.Items)
            {
                if (item.MovieId <= 0) continue;
                movieIds.Add(item.MovieId);
                var note = string.IsNullOrWhiteSpace(item.Note)
                    ? $"Please review {item.Category ?? "tags"}."
                    : item.Note.Trim();
                var keyImageIds = item.KeyImageIds is { Length: > 0 } ? item.KeyImageIds : new long?[] { null }.Select(x => x ?? 0L).ToArray();
                var hasFrames = item.KeyImageIds is { Length: > 0 };

                if (!hasFrames)
                {
                    await InsertQcNoteAsync(item.MovieId, null, item.Category, note, actingUser, ct);
                    created++;
                }
                else
                {
                    foreach (var kid in item.KeyImageIds!.Distinct())
                    {
                        await InsertQcNoteAsync(item.MovieId, kid, item.Category, note, actingUser, ct);
                        created++;
                    }
                }
            }

            if (movieIds.Count > 0)
            {
                await using var upd = new NpgsqlCommand(@"
UPDATE frl.frl_movie_tagger_assignments
SET qc_returned_at = now(),
    status = CASE WHEN status = 'ready_to_drop' THEN 'tags_confirmed' ELSE status END,
    updated_at = now()
WHERE movie_id = ANY(@ids);", _connection);
                upd.Parameters.AddWithValue("@ids", movieIds.ToArray());
                await upd.ExecuteNonQueryAsync(ct);
            }

            return Ok(new { notesCreated = created, movieIds = movieIds.ToArray() });
        }

        [HttpPost("qc/ready-to-drop")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> MarkReadyToDrop(
            [FromBody] QcReadyRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (actingUser == "")
                return BadRequest(new { error = "actingUser is required." });
            if (request.MovieIds == null || request.MovieIds.Length == 0)
                return BadRequest(new { error = "movieIds is required." });

            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin/QC reviewer can mark titles ready to drop." });

            var ids = request.MovieIds.Where(id => id > 0).Distinct().ToArray();
            await using var cmd = new NpgsqlCommand(@"
UPDATE frl.frl_movie_tagger_assignments
SET status = 'ready_to_drop',
    ready_to_drop_at = now(),
    ready_to_drop_by = @user,
    tags_confirmed_at = COALESCE(tags_confirmed_at, now()),
    updated_at = now()
WHERE movie_id = ANY(@ids);", _connection);
            cmd.Parameters.AddWithValue("@ids", ids);
            cmd.Parameters.AddWithValue("@user", actingUser);
            var updated = await cmd.ExecuteNonQueryAsync(ct);

            return Ok(new { updated, movieIds = ids });
        }

        private async Task InsertQcNoteAsync(
            int movieId, long? keyImageId, string? category, string note, string actingUser, CancellationToken ct)
        {
            await using var cmd = new NpgsqlCommand(@"
INSERT INTO frl.frl_tagging_qc_notes (movie_id, key_image_id, position_seconds, category, note, created_by)
VALUES (@movieId, @keyImageId,
        (SELECT position_seconds FROM frl.frl_movie_key_images WHERE id = @keyImageId),
        @category, @note, @user);", _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.Add(new NpgsqlParameter("@keyImageId", NpgsqlDbType.Bigint)
                { Value = (object?)keyImageId ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@category", NpgsqlDbType.Varchar)
                { Value = (object?)NullIfBlank(category) ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@note", note);
            cmd.Parameters.AddWithValue("@user", actingUser);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        private static List<int> ParseMovieIds(int? movieId, string? movieIds)
        {
            var set = new HashSet<int>();
            if (movieId is > 0) set.Add(movieId.Value);
            if (!string.IsNullOrWhiteSpace(movieIds))
            {
                foreach (var part in movieIds.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    if (int.TryParse(part, out var id) && id > 0) set.Add(id);
                }
            }
            return set.ToList();
        }

        private static string? NullIfBlank(string? v) =>
            string.IsNullOrWhiteSpace(v) ? null : v.Trim();

        private static void AddNullableText(NpgsqlCommand cmd, string name, string? value)
        {
            cmd.Parameters.Add(new NpgsqlParameter(name, NpgsqlDbType.Text)
                { Value = (object?)NullIfBlank(value) ?? DBNull.Value });
        }

        private async Task EnsureReadyAsync(CancellationToken ct)
        {
            if (_connection.State != ConnectionState.Open)
                await _connection.OpenAsync(ct);
            await SchemaOnce.EnsureAsync(_connection,
                TaggingDropStore.Schema + TaggingQcNoteStore.Schema + TaggingWorkflowStore.Schema, ct);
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

        private async Task<bool> CanEditMovieAsync(int movieId, string actingUser, CancellationToken ct)
        {
            if (await IsAdminAsync(actingUser, ct)) return true;
            await using var cmd = new NpgsqlCommand(
                "SELECT 1 FROM frl.frl_movie_tagger_assignments WHERE movie_id = @movieId AND lower(tagger) = lower(@user) LIMIT 1;",
                _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@user", actingUser);
            return await cmd.ExecuteScalarAsync(ct) != null;
        }
    }
}
