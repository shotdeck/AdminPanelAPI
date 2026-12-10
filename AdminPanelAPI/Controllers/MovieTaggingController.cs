using AdminPanelAPI.Services;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Npgsql;
using System.Collections.Concurrent;
using System.Data;
using System.Text.Json;

namespace ShotDeckSearch.Controllers
{
    /// <summary>
    /// Allocation of uploaded movies to taggers. The admin tagging page assigns
    /// a movie to someone and watches its progress; a tagger reads back only
    /// their own list. Users come from the camera movement roster, which the
    /// dashboard already logs in against.
    ///
    /// A movie moves through hd_uploaded -> sf_created -> tagger_allocated ->
    /// movie_watched -> key_images_extracted -> ai_tags_read -> tags_confirmed.
    /// The first two stages are facts about the movie's R2 folder and so have
    /// no row here; a row starts at
    /// tagger_allocated. Reaching movie_watched needs the tagger to play the
    /// HD movie through, which is why the watched position is held here and
    /// only ever advanced by as much as real playback could have covered.
    /// </summary>
    [ApiController]
    [Route("api/admin/movie-tagging")]
    public sealed class MovieTaggingController : ControllerBase
    {
        private const string PosterBaseUrl = "https://image.tmdb.org/t/p/w342";

        private static readonly string[] Statuses =
        {
            "hd_uploaded", "sf_created", "tagger_allocated", "movie_watched",
            "key_images_extracted", "title_details_done", "locations_done",
            "ai_tags_read", "primary_tags_done", "tags_confirmed", "ready_to_drop"
        };

        private static readonly string[] TrainingRunStatuses =
        {
            TrainingRunStore.Running, TrainingRunStore.Skipped,
            TrainingRunStore.Trained, TrainingRunStore.Failed
        };

        /// <summary>
        /// How far a single progress report may move the watched position. The
        /// player reports every 10s, so anything beyond this is a seek and is
        /// clamped away instead of counting as watched.
        /// </summary>
        private const int MaxAdvanceSecondsPerReport = 45;

        /// <summary>Playback this close to the end counts as watched through.</summary>
        private const int WatchedToleranceSeconds = 15;

        /// <summary>Ceiling for a captured frame's preview data URI.</summary>
        private const int MaxThumbnailCharacters = 400_000;

        /// <summary>
        /// Analysis jobs whose proposals have been pulled back already, so the
        /// polls that follow a completed job do not fetch a thousand of them
        /// again. Storing is idempotent, so losing this on a restart only costs
        /// one extra fetch.
        /// </summary>
        private static readonly ConcurrentDictionary<string, int> StoredJobs = new();

        /// <summary>How many proposals one page of the grid may ask for.</summary>
        private const int MaxProposalPageSize = 500;

        /// <summary>
        /// Where the key-image service puts frames cut from a master, as
        /// opposed to the proxy-sized pictures an analysis proposes.
        /// </summary>
        private const string StillsFolder = "/keyimages/stills/";

        private readonly NpgsqlConnection _connection;
        private readonly IMovieFileStorageService _storage;
        private readonly IKeyImageAnalysisService _analysis;
        private readonly IFilmSynopsisService _synopsis;
        private readonly IWalkthroughService _walkthrough;
        private readonly IImageTechnicalTagService _imageTags;
        private readonly IKeyImageStillService _stills;
        private readonly ILogger<MovieTaggingController> _logger;

        /// <summary>
        /// Whether describing a movie shot by shot is part of the process at
        /// all, under `MovieFiles:Walkthrough`. Switched off, a movie's story
        /// half is judged against its plot and nothing starts a walkthrough;
        /// the ones already made can still be read.
        /// </summary>
        private readonly bool _walkthroughOn;

        public MovieTaggingController(
            NpgsqlConnection connection,
            IMovieFileStorageService storage,
            IKeyImageAnalysisService analysis,
            IFilmSynopsisService synopsis,
            IWalkthroughService walkthrough,
            IImageTechnicalTagService imageTags,
            IKeyImageStillService stills,
            IConfiguration configuration,
            ILogger<MovieTaggingController> logger)
        {
            _walkthroughOn = configuration.GetValue("MovieFiles:Walkthrough", false);
            _connection = connection;
            _storage = storage;
            _analysis = analysis;
            _synopsis = synopsis;
            _walkthrough = walkthrough;
            _imageTags = imageTags;
            _stills = stills;
            _logger = logger;
        }

        public sealed class AssignRequest
        {
            public int MovieId { get; set; }
            public string? Tagger { get; set; }
            public string? Status { get; set; }
            public string? Note { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class StatusRequest
        {
            public string? Status { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class WatchProgressRequest
        {
            public double PositionSeconds { get; set; }
            public double DurationSeconds { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class AnalysisRequest
        {
            public int MovieId { get; set; }
            public string? Description { get; set; }
            public string? ActingUser { get; set; }

            /// <summary>
            /// Analyse even though a run started for this movie by itself is
            /// still going, for a tagger who wants their own description used
            /// rather than the film's synopsis.
            /// </summary>
            public bool Force { get; set; }

            /// <summary>
            /// How the story half is to be judged: "walkthrough" from the
            /// ratings read out of the movie's walkthrough, "description" by
            /// matching frames against its plot, or unset for the walkthrough
            /// if there is one. Naming it is what lets both ways be run over
            /// one movie and their frames compared.
            /// </summary>
            public string? StoryFrom { get; set; }
        }

        public sealed class WalkthroughRequest
        {
            public int MovieId { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class DecisionRequest
        {
            public long[]? Ids { get; set; }
            public string? Decision { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class ResetKeyImagesRequest
        {
            public int MovieId { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class TagRunRequest
        {
            public int MovieId { get; set; }

            /// <summary>Particular frames, or all of the movie's kept ones.</summary>
            public long[]? Ids { get; set; }

            /// <summary>Read a frame again even though it has been read.</summary>
            public bool Force { get; set; }

            /// <summary>
            /// Batches to read in one go, for a run the page waits on. More
            /// batches spread over more of the image tagger at once; too many
            /// and the request outlives the page's patience.
            /// </summary>
            public int? Batches { get; set; }

            public string? ActingUser { get; set; }
        }

        public sealed class TagDecisionRequest
        {
            /// <summary>Category to chosen value, for the categories touched.</summary>
            public Dictionary<string, string>? Tags { get; set; }

            public string? ActingUser { get; set; }
        }

        public sealed class TagConfirmRequest
        {
            /// <summary>True to tick the image off, false to take it back.</summary>
            public bool Confirmed { get; set; } = true;

            public string? ActingUser { get; set; }
        }

        public sealed class KeyImageCropRequest
        {
            public long[]? Ids { get; set; }
            /// <summary>Fractions of the frame; null or the whole frame for no crop.</summary>
            public CropBoxDto? Crop { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class CropBoxDto
        {
            public double X { get; set; }
            public double Y { get; set; }
            public double W { get; set; }
            public double H { get; set; }
        }

        public sealed class TagChangeExportRequest
        {
            public long[]? Ids { get; set; }
        }

        public sealed class TrainingRunStartRequest
        {
            public int Frames { get; set; }
            public int Decisions { get; set; }
            public int Corrections { get; set; }
        }

        public sealed class TrainingRunFinishRequest
        {
            public string? Status { get; set; }
            public string? ModelVersion { get; set; }
            public bool Promoted { get; set; }
            public string? Note { get; set; }
            public JsonElement? Report { get; set; }
        }

        public sealed class KeyImageRequest
        {
            public int MovieId { get; set; }
            public double PositionSeconds { get; set; }
            public int? FrameNumber { get; set; }
            public string? Thumbnail { get; set; }
            public string? ActingUser { get; set; }
        }

        /// <summary>
        /// Every allocation, newest first, with the movie's title and poster.
        /// Filtered to one tagger and/or one status when asked, which is what a
        /// tagger's own screen and the status filter request.
        /// </summary>
        [HttpGet("assignments")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetAssignments(
            [FromQuery] string? tagger = null,
            [FromQuery] string? status = null,
            CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var normalizedStatus = NormalizeStatus(status);
            if (!string.IsNullOrWhiteSpace(status) && normalizedStatus == null)
                return BadRequest(new { error = "status must be one of: " + string.Join(", ", Statuses) });

            var conditions = new List<string>();
            if (!string.IsNullOrWhiteSpace(tagger))
                conditions.Add("lower(a.tagger) = lower(@tagger)");
            if (normalizedStatus != null)
                conditions.Add("a.status = @status");

            var filter = conditions.Count == 0 ? "" : " WHERE " + string.Join(" AND ", conditions);

            var sql = $@"
SELECT a.movie_id, a.tagger, a.status, a.note, a.assigned_by, a.assigned_at, a.updated_at,
       COALESCE(m.title, '') AS title, m.year, m.media_type::text AS media_type, m.poster,
       a.watch_position_seconds, a.watch_duration_seconds, a.watched_at,
       d.drop_date, COALESCE(a.due_date_override, t.due_date_override, d.due_date),
       COALESCE(t.priority, false),
       COALESCE(shots.cnt, 0) AS shot_count,
       COALESCE(qn.open_cnt, 0) AS open_qc_notes,
       COALESCE(qn.addressed_cnt, 0) AS addressed_qc_notes,
       a.qc_returned_at, a.ready_to_drop_at
FROM frl.frl_movie_tagger_assignments a
LEFT JOIN frl.frl_movies m ON m.idnum = a.movie_id{TaggingDropStore.AssignmentJoin}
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
) qn ON qn.movie_id = a.movie_id{filter}
ORDER BY a.updated_at DESC;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            if (!string.IsNullOrWhiteSpace(tagger))
                cmd.Parameters.AddWithValue("@tagger", tagger.Trim());
            if (normalizedStatus != null)
                cmd.Parameters.AddWithValue("@status", normalizedStatus);

            var assignments = new List<object>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                assignments.Add(new
                {
                    movieId = reader.GetInt32(0),
                    tagger = reader.GetString(1),
                    status = reader.GetString(2),
                    note = reader.IsDBNull(3) ? null : reader.GetString(3),
                    assignedBy = reader.IsDBNull(4) ? null : reader.GetString(4),
                    assignedAt = reader.GetDateTime(5),
                    updatedAt = reader.GetDateTime(6),
                    title = reader.GetString(7),
                    year = reader.IsDBNull(8) ? (int?)null : reader.GetInt32(8),
                    mediaType = reader.IsDBNull(9) ? "" : reader.GetString(9),
                    poster = reader.IsDBNull(10) ? null : PosterBaseUrl + reader.GetString(10),
                    watchPositionSeconds = reader.GetInt32(11),
                    watchDurationSeconds = reader.IsDBNull(12) ? (int?)null : reader.GetInt32(12),
                    watchedAt = reader.IsDBNull(13) ? (DateTime?)null : reader.GetDateTime(13),
                    dropDate = reader.IsDBNull(14) ? null : TaggingDropStore.Format(TaggingDropStore.ReadDate(reader, 14)),
                    dueDate = reader.IsDBNull(15) ? null : TaggingDropStore.Format(TaggingDropStore.ReadDate(reader, 15)),
                    priority = reader.GetBoolean(16),
                    shotCount = reader.GetInt32(17),
                    openQcNotes = reader.GetInt32(18),
                    addressedQcNotes = reader.GetInt32(19),
                    qcReturnedAt = reader.IsDBNull(20) ? (DateTime?)null : reader.GetDateTime(20),
                    readyToDropAt = reader.IsDBNull(21) ? (DateTime?)null : reader.GetDateTime(21)
                });
            }

            return Ok(new { assignments });
        }

        /// <summary>Allocate a movie to a tagger, or re-allocate it.</summary>
        [HttpPost("assignments")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> Assign(
            [FromBody] AssignRequest request, CancellationToken ct = default)
        {
            var tagger = (request.Tagger ?? "").Trim();
            if (request.MovieId <= 0)
                return BadRequest(new { error = "movieId is required." });
            if (string.IsNullOrWhiteSpace(tagger))
                return BadRequest(new { error = "tagger is required." });

            var status = NormalizeStatus(request.Status) ?? "tagger_allocated";

            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(request.ActingUser, ct))
                return StatusCode(403, new { error = "Only an admin can allocate movies." });
            if (!await UserExistsAsync(tagger, ct))
                return BadRequest(new { error = "Unknown tagger." });

            const string sql = @"
INSERT INTO frl.frl_movie_tagger_assignments
    (movie_id, tagger, status, note, assigned_by)
VALUES (@movieId, @tagger, @status, @note, @actingUser)
ON CONFLICT (movie_id) DO UPDATE
SET tagger = EXCLUDED.tagger,
    status = CASE
        WHEN lower(EXCLUDED.tagger) = lower(frl_movie_tagger_assignments.tagger)
            THEN frl_movie_tagger_assignments.status
        ELSE EXCLUDED.status
    END,
    watch_position_seconds = CASE
        WHEN lower(EXCLUDED.tagger) = lower(frl_movie_tagger_assignments.tagger)
            THEN frl_movie_tagger_assignments.watch_position_seconds
        ELSE 0
    END,
    watched_at = CASE
        WHEN lower(EXCLUDED.tagger) = lower(frl_movie_tagger_assignments.tagger)
            THEN frl_movie_tagger_assignments.watched_at
        ELSE NULL
    END,
    note = EXCLUDED.note,
    assigned_by = EXCLUDED.assigned_by,
    updated_at = now()
RETURNING movie_id, tagger, status;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", request.MovieId);
            cmd.Parameters.AddWithValue("@tagger", tagger);
            cmd.Parameters.AddWithValue("@status", status);
            cmd.Parameters.AddWithValue("@note", (object?)request.Note?.Trim() ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@actingUser", (object?)request.ActingUser?.Trim() ?? DBNull.Value);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
                return StatusCode(500, new { error = "Assignment failed." });

            return Ok(new
            {
                movieId = reader.GetInt32(0),
                tagger = reader.GetString(1),
                status = reader.GetString(2)
            });
        }

        /// <summary>
        /// Move an allocation along by hand. Only an admin may do this: a tagger
        /// reaches movie_watched by actually watching the movie, not by saying
        /// they have.
        /// </summary>
        [HttpPut("assignments/{movieId:int}/status")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> SetStatus(
            int movieId, [FromBody] StatusRequest request, CancellationToken ct = default)
        {
            var status = NormalizeStatus(request.Status);
            if (status == null)
                return BadRequest(new { error = "status must be one of: " + string.Join(", ", Statuses) });

            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });

            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin can set a status by hand." });

            const string sql = @"
UPDATE frl.frl_movie_tagger_assignments
SET status = @status,
    watched_at = CASE WHEN @status = 'movie_watched' THEN COALESCE(watched_at, now()) ELSE NULL END,
    watch_position_seconds = CASE WHEN @status = 'tagger_allocated' THEN 0 ELSE watch_position_seconds END,
    key_images_at = CASE WHEN @status IN ('key_images_extracted', 'ai_tags_read', 'tags_confirmed')
        THEN COALESCE(key_images_at, now()) ELSE NULL END,
    ai_tags_at = CASE WHEN @status IN ('ai_tags_read', 'tags_confirmed')
        THEN COALESCE(ai_tags_at, now()) ELSE NULL END,
    tags_confirmed_at = CASE WHEN @status = 'tags_confirmed'
        THEN COALESCE(tags_confirmed_at, now()) ELSE NULL END,
    updated_at = now()
WHERE movie_id = @movieId;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@status", status);

            var affected = await cmd.ExecuteNonQueryAsync(ct);
            if (affected == 0)
                return NotFound(new { error = "That movie is not allocated." });
            return Ok(new { movieId, status });
        }

        public sealed class CompleteStepRequest
        {
            /// <summary>selects | title_details | locations | primary_tags | custom_tags</summary>
            public string? Step { get; set; }
            public string? ActingUser { get; set; }
        }

        public sealed class DueDateOverrideRequest
        {
            public int[]? MovieIds { get; set; }
            /// <summary>yyyy-MM-dd or empty string to clear override.</summary>
            public string? DueDate { get; set; }
            public string? ActingUser { get; set; }
        }

        /// <summary>
        /// Tagger (or admin) marks a workflow step complete to advance the title
        /// to the next stage in the Figma pipeline.
        /// </summary>
        [HttpPost("assignments/{movieId:int}/complete-step")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> CompleteStep(
            int movieId, [FromBody] CompleteStepRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (actingUser == "")
                return BadRequest(new { error = "actingUser is required." });

            var step = (request.Step ?? "").Trim().ToLowerInvariant();
            var (nextStatus, tsCol) = step switch
            {
                "selects" => ("key_images_extracted", "key_images_at"),
                "title_details" => ("title_details_done", "title_details_at"),
                "locations" => ("locations_done", "locations_at"),
                "primary_tags" => ("primary_tags_done", "primary_tags_at"),
                "custom_tags" => ("tags_confirmed", "custom_tags_at"),
                _ => ((string?)null, (string?)null)
            };
            if (nextStatus == null)
                return BadRequest(new { error = "step must be selects, title_details, locations, primary_tags, or custom_tags." });

            await EnsureReadyAsync(ct);
            if (!await CanCaptureAsync(movieId, actingUser, ct))
                return StatusCode(403, new { error = "Only the assigned tagger or an admin can complete this step." });

            var extra = nextStatus == "tags_confirmed"
                ? ", tags_confirmed_at = COALESCE(tags_confirmed_at, now())"
                : "";
            await using var cmd = new NpgsqlCommand($@"
UPDATE frl.frl_movie_tagger_assignments
SET status = @status,
    {tsCol} = COALESCE({tsCol}, now()){extra},
    updated_at = now()
WHERE movie_id = @movieId;", _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@status", nextStatus);
            var affected = await cmd.ExecuteNonQueryAsync(ct);
            if (affected == 0)
                return NotFound(new { error = "That movie is not allocated." });

            if (nextStatus == "locations_done")
            {
                await KeyImageTagStore.AdvanceReadMoviesAsync(_connection, ct);
                await using var checkCmd = new NpgsqlCommand(
                    "SELECT status FROM frl.frl_movie_tagger_assignments WHERE movie_id = @movieId;",
                    _connection);
                checkCmd.Parameters.AddWithValue("@movieId", movieId);
                var currentStatus = await checkCmd.ExecuteScalarAsync(ct) as string;
                if (!string.IsNullOrEmpty(currentStatus))
                    nextStatus = currentStatus;
            }

            return Ok(new { movieId, step, status = nextStatus });
        }

        /// <summary>Admin batch override for due dates on one or more titles.</summary>
        [HttpPut("assignments/due-date-override")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> OverrideDueDates(
            [FromBody] DueDateOverrideRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (actingUser == "")
                return BadRequest(new { error = "actingUser is required." });
            if (request.MovieIds == null || request.MovieIds.Length == 0)
                return BadRequest(new { error = "movieIds is required." });

            var clear = string.IsNullOrWhiteSpace(request.DueDate);
            var dueDate = clear ? null : TaggingDropStore.Parse(request.DueDate);
            if (!clear && dueDate == null)
                return BadRequest(new { error = "dueDate must be yyyy-MM-dd or empty to clear." });

            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin can override due dates." });

            var ids = request.MovieIds.Where(id => id > 0).Distinct().ToArray();
            await using (var cmd = new NpgsqlCommand(@"
UPDATE frl.frl_movie_tagger_assignments
SET due_date_override = @dueDate, updated_at = now()
WHERE movie_id = ANY(@ids);", _connection))
            {
                cmd.Parameters.AddWithValue("@ids", ids);
                cmd.Parameters.Add(new NpgsqlParameter("@dueDate", NpgsqlTypes.NpgsqlDbType.Date)
                    { Value = (object?)dueDate ?? DBNull.Value });
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await using (var dCmd = new NpgsqlCommand(@"
UPDATE frl.frl_tagging_drop_titles
SET due_date_override = @dueDate, updated_by = @user, updated_at = now()
WHERE movie_id = ANY(@ids);", _connection))
            {
                dCmd.Parameters.AddWithValue("@ids", ids);
                dCmd.Parameters.Add(new NpgsqlParameter("@dueDate", NpgsqlTypes.NpgsqlDbType.Date)
                    { Value = (object?)dueDate ?? DBNull.Value });
                dCmd.Parameters.AddWithValue("@user", actingUser);
                await dCmd.ExecuteNonQueryAsync(ct);
            }

            return Ok(new { updated = ids.Length, dueDate = TaggingDropStore.Format(dueDate) });
        }

        /// <summary>
        /// Report how far the tagger has played their HD movie. The stored
        /// position only ever moves forward, and by no more than one report's
        /// worth of playback, so seeking ahead or reloading cannot complete the
        /// watch; reaching the end is what flips the movie to movie_watched.
        /// </summary>
        [HttpPut("assignments/{movieId:int}/watch")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> ReportWatchProgress(
            int movieId, [FromBody] WatchProgressRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });
            if (request.DurationSeconds <= 0)
                return BadRequest(new { error = "durationSeconds is required." });

            await EnsureReadyAsync(ct);

            var ownerFilter = await IsAdminAsync(actingUser, ct)
                ? "" : " AND lower(tagger) = lower(@actingUser)";

            var duration = (int)Math.Round(request.DurationSeconds);
            var reported = (int)Math.Max(0, Math.Round(request.PositionSeconds));

            var sql = $@"
UPDATE frl.frl_movie_tagger_assignments SET
    watch_duration_seconds = @duration,
    watch_position_seconds = GREATEST(
        watch_position_seconds,
        LEAST(@reported, watch_position_seconds + @maxAdvance)),
    status = CASE
        WHEN status IN ('movie_watched', 'key_images_extracted', 'title_details_done', 'locations_done', 'ai_tags_read', 'primary_tags_done', 'tags_confirmed', 'ready_to_drop') THEN status
        WHEN GREATEST(
                 watch_position_seconds,
                 LEAST(@reported, watch_position_seconds + @maxAdvance)) >= @duration - @tolerance
            THEN 'movie_watched'
        ELSE status
    END,
    watched_at = CASE
        WHEN watched_at IS NOT NULL THEN watched_at
        WHEN GREATEST(
                 watch_position_seconds,
                 LEAST(@reported, watch_position_seconds + @maxAdvance)) >= @duration - @tolerance
            THEN now()
        ELSE NULL
    END,
    updated_at = now()
WHERE movie_id = @movieId{ownerFilter}
RETURNING watch_position_seconds, watch_duration_seconds, status;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@duration", duration);
            cmd.Parameters.AddWithValue("@reported", reported);
            cmd.Parameters.AddWithValue("@maxAdvance", MaxAdvanceSecondsPerReport);
            cmd.Parameters.AddWithValue("@tolerance", WatchedToleranceSeconds);
            cmd.Parameters.AddWithValue("@actingUser", actingUser);

            await using var reader = await cmd.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
                return StatusCode(403, new { error = "Not your assignment, or it no longer exists." });

            return Ok(new
            {
                movieId,
                watchPositionSeconds = reader.GetInt32(0),
                watchDurationSeconds = reader.IsDBNull(1) ? (int?)null : reader.GetInt32(1),
                status = reader.GetString(2)
            });
        }

        /// <summary>
        /// The movie's kept frames, earliest first — the ones a tagger picked
        /// while watching plus the proposals they kept. Proposals still waiting
        /// on a decision are read from key-image-proposals instead.
        /// </summary>
        [HttpGet("key-images")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetKeyImages(
            [FromQuery] int movieId, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            const string sql = @"
SELECT id, movie_id, position_seconds, thumbnail, captured_by, created_at,
       frame_number, source, score, image_key, look_score, story_score,
       " + KeyImageCrop.Columns + @"
FROM frl.frl_movie_key_images
WHERE movie_id = @movieId AND decision = 'kept'
ORDER BY position_seconds;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);

            var images = new List<object>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var imageKey = reader.IsDBNull(9) ? null : reader.GetString(9);
                var (crop, cropSource, croppedKey, cropCheck) = KeyImageCrop.Json(reader, 12);
                images.Add(new
                {
                    crop,
                    cropSource,
                    cropCheck,
                    croppedUrl = croppedKey == null ? null : _storage.CreateDownloadUrl(croppedKey, false),
                    id = reader.GetInt64(0),
                    movieId = reader.GetInt32(1),
                    positionSeconds = (double)reader.GetDecimal(2),
                    thumbnail = reader.IsDBNull(3) ? null : reader.GetString(3),
                    capturedBy = reader.IsDBNull(4) ? null : reader.GetString(4),
                    createdAt = reader.GetDateTime(5),
                    frameNumber = reader.IsDBNull(6) ? (int?)null : reader.GetInt32(6),
                    source = reader.GetString(7),
                    score = reader.IsDBNull(8) ? (double?)null : (double)reader.GetDecimal(8),
                    imageKey,
                    imageUrl = imageKey == null ? null : _storage.CreateDownloadUrl(imageKey, false),
                    lookScore = reader.IsDBNull(10) ? (double?)null : (double)reader.GetDecimal(10),
                    storyScore = reader.IsDBNull(11) ? (double?)null : (double)reader.GetDecimal(11)
                });
            }

            return Ok(new { images });
        }

        /// <summary>
        /// Keep a frame the tagger picked. The timestamp is what will be cut
        /// from the master later; the thumbnail is only the preview, so picking
        /// the same frame twice just refreshes it.
        /// </summary>
        [HttpPost("key-images")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> AddKeyImage(
            [FromBody] KeyImageRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });
            if (request.PositionSeconds < 0)
                return BadRequest(new { error = "positionSeconds must not be negative." });
            if (request.Thumbnail != null && request.Thumbnail.Length > MaxThumbnailCharacters)
                return BadRequest(new { error = "thumbnail is too large." });

            await EnsureReadyAsync(ct);
            if (!await CanCaptureAsync(request.MovieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            const string sql = @"
INSERT INTO frl.frl_movie_key_images
    (movie_id, position_seconds, frame_number, thumbnail, captured_by)
VALUES (@movieId, @position, @frame, @thumbnail, @actingUser)
ON CONFLICT (movie_id, position_seconds, COALESCE(story_from, '')) DO UPDATE
    SET thumbnail = COALESCE(EXCLUDED.thumbnail, frl.frl_movie_key_images.thumbnail),
        frame_number = COALESCE(EXCLUDED.frame_number, frl.frl_movie_key_images.frame_number),
        captured_by = EXCLUDED.captured_by,
        source = 'tagger',
        decision = 'kept'
RETURNING id, created_at;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", request.MovieId);
            cmd.Parameters.AddWithValue("@position", Math.Round((decimal)request.PositionSeconds, 3));
            cmd.Parameters.AddWithValue("@frame", (object?)request.FrameNumber ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@thumbnail", (object?)request.Thumbnail ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@actingUser", actingUser);

            long capturedId;
            DateTime capturedAt;
            await using (var reader = await cmd.ExecuteReaderAsync(ct))
            {
                await reader.ReadAsync(ct);
                capturedId = reader.GetInt64(0);
                capturedAt = reader.GetDateTime(1);
            }

            await MarkKeyImagesExtractedAsync(request.MovieId, ct);

            // The frame's picture is cut off the proxy by KeyImageStillWorker
            // within seconds rather than here: the cut runs on Modal and takes
            // as long as the rest of this request put together, which is the
            // whole of the wait on the tagger's click. Until it lands the
            // browser shows the preview it captured itself.
            return Ok(new
            {
                id = capturedId,
                movieId = request.MovieId,
                positionSeconds = request.PositionSeconds,
                frameNumber = request.FrameNumber,
                capturedBy = actingUser,
                createdAt = capturedAt,
                imageUrl = (string?)null
            });
        }

        /// <summary>
        /// How the background cutting of picked frames' pictures is getting on,
        /// which the table alone cannot say.
        /// </summary>
        [HttpGet("key-images/still-queue")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> KeyImageStillQueue(CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var waiting = await KeyImageStillService.PendingAsync(_connection, 100, ct);
            return Ok(new
            {
                enabled = KeyImageStillWorker.Progress.Enabled,
                waiting = waiting.Count,
                waitingIds = waiting.Select(f => f.Id),
                passes = KeyImageStillWorker.Progress.Passes,
                cuts = KeyImageStillWorker.Progress.Cuts,
                lastPassAt = KeyImageStillWorker.Progress.LastPassAt,
                lastCutAt = KeyImageStillWorker.Progress.LastCutAt,
                lastError = KeyImageStillWorker.Progress.LastError
            });
        }

        /// <summary>
        /// The kept frame's own picture in R2. A proposal already has one, cut
        /// from the movie's proxy by the analysis; a frame picked while watching
        /// has only the browser's preview, so its picture is cut here and
        /// remembered on the row from then on. It comes off the proxy, which is
        /// what the tagger judges terms on and is all a movie without a master
        /// has; the master's own frame is for publishing a still, later.
        /// </summary>
        [HttpPost("key-images/{id:long}/still")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status404NotFound)]
        public async Task<IActionResult> CutKeyImageStill(
            long id, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            int movieId;
            int? frameNumber;
            double positionSeconds;
            string? imageKey;

            const string lookupSql = @"
SELECT movie_id, frame_number, position_seconds, image_key
FROM frl.frl_movie_key_images
WHERE id = @id;";
            await using (var lookup = new NpgsqlCommand(lookupSql, _connection))
            {
                lookup.Parameters.AddWithValue("@id", id);
                await using var row = await lookup.ExecuteReaderAsync(ct);
                if (!await row.ReadAsync(ct))
                    return NotFound(new { error = "No such key image." });

                movieId = row.GetInt32(0);
                frameNumber = row.IsDBNull(1) ? null : row.GetInt32(1);
                positionSeconds = (double)row.GetDecimal(2);
                imageKey = row.IsDBNull(3) ? null : row.GetString(3);
            }

            if (imageKey != null && imageKey.Contains(StillsFolder))
                return Ok(new
                {
                    imageKey,
                    imageUrl = _storage.CreateDownloadUrl(imageKey, false),
                    cut = false
                });

            string? pictureKey;
            try
            {
                pictureKey = await _stills.CutAsync(
                    id, movieId, frameNumber, positionSeconds, ct);
            }
            catch (InvalidOperationException ex)
            {
                return StatusCode(502, new { error = ex.Message });
            }

            if (pictureKey == null)
                return BadRequest(new { error = "That movie has no video to cut from." });

            return Ok(new
            {
                imageKey = pictureKey,
                imageUrl = _storage.CreateDownloadUrl(pictureKey, false),
                cut = true
            });
        }

        /// <summary>Drop a frame the tagger picked by mistake.</summary>
        /// <summary>
        /// Set one crop on several key images at once. The uncropped stills are
        /// left as they are; each gets a cut copy that its terms are read from,
        /// so frames whose terms are not confirmed yet are read again.
        /// </summary>
        [HttpPut("key-images/crop")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> CropKeyImages(
            [FromBody] KeyImageCropRequest request, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var ids = (request.Ids ?? Array.Empty<long>()).Distinct().ToArray();
            if (ids.Length == 0 || ids.Length > 500)
                return BadRequest(new { error = "Give between 1 and 500 ids." });
            var crop = request.Crop == null
                ? null
                : new CropBox(request.Crop.X, request.Crop.Y, request.Crop.W, request.Crop.H);
            if (crop != null && !crop.IsValid)
                return BadRequest(new { error = "The crop must lie inside the frame." });
            if (crop is { IsFull: true })
                crop = null;

            var rows = new List<(long Id, int MovieId, string? ImageKey)>();
            const string sql = @"
SELECT id, movie_id, image_key FROM frl.frl_movie_key_images WHERE id = ANY(@ids);";
            await using (var cmd = new NpgsqlCommand(sql, _connection))
            {
                cmd.Parameters.AddWithValue("@ids", ids);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    rows.Add((reader.GetInt64(0), reader.GetInt32(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2)));
            }

            var actingUser = (request.ActingUser ?? "").Trim();
            foreach (var movieId in rows.Select(row => row.MovieId).Distinct())
                if (!await CanCaptureAsync(movieId, actingUser, ct))
                    return StatusCode(403, new { error = "That movie is not allocated to you." });

            var cropped = new Dictionary<string, string>();
            var keys = rows.Where(row => row.ImageKey != null)
                .Select(row => row.ImageKey!).Distinct().ToList();
            if (crop != null && keys.Count > 0)
            {
                var result = await _analysis.CropAsync(keys, crop, ct);
                if (!result.IsSuccess)
                    return StatusCode(502, new { error = "The crop could not be cut.", detail = result.Body });
                using var document = JsonDocument.Parse(result.Body);
                if (document.RootElement.TryGetProperty("cropped", out var map))
                    foreach (var entry in map.EnumerateObject())
                        if (entry.Value.GetString() is { Length: > 0 } value)
                            cropped[entry.Name] = value;
            }

            var images = new List<object>();
            foreach (var row in rows)
            {
                // A row with no still yet keeps the crop, and has it cut when its still is.
                var croppedKey = row.ImageKey != null && cropped.TryGetValue(row.ImageKey, out var cut)
                    ? cut : null;
                await KeyImageCrop.SaveAsync(
                    _connection, row.Id, crop, "tagger", croppedKey,
                    actingUser.Length == 0 ? null : actingUser, ct);
                images.Add(new
                {
                    id = row.Id,
                    crop = crop == null ? null : new { x = crop.X, y = crop.Y, w = crop.W, h = crop.H },
                    cropSource = "tagger",
                    croppedUrl = croppedKey == null ? null : _storage.CreateDownloadUrl(croppedKey, false)
                });
            }

            const string requeue = @"
UPDATE frl.frl_movie_key_images
SET tag_status = 'pending', tag_error = NULL
WHERE id = ANY(@ids) AND image_key IS NOT NULL
  AND tags_confirmed_at IS NULL;";
            await using (var cmd = new NpgsqlCommand(requeue, _connection))
            {
                cmd.Parameters.AddWithValue("@ids", rows.Select(row => row.Id).ToArray());
                await cmd.ExecuteNonQueryAsync(ct);
            }

            return Ok(new { images });
        }

        [HttpDelete("key-images/{id:long}")]
        [ProducesResponseType(StatusCodes.Status204NoContent)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> DeleteKeyImage(
            long id, [FromQuery] string? actingUser = null, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            const string movieSql =
                "SELECT movie_id FROM frl.frl_movie_key_images WHERE id = @id;";
            await using (var lookup = new NpgsqlCommand(movieSql, _connection))
            {
                lookup.Parameters.AddWithValue("@id", id);
                if (await lookup.ExecuteScalarAsync(ct) is not int movieId)
                    return NoContent();
                if (!await CanCaptureAsync(movieId, (actingUser ?? "").Trim(), ct))
                    return StatusCode(403, new { error = "That movie is not allocated to you." });
            }

            const string sql = "DELETE FROM frl.frl_movie_key_images WHERE id = @id;";
            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@id", id);
            await cmd.ExecuteNonQueryAsync(ct);
            return NoContent();
        }

        /// <summary>
        /// Start the analysis that proposes key frames for a watched movie. It
        /// reads the movie's SF proxy, not the master, and takes minutes, so
        /// this only hands back a job to poll.
        /// </summary>
        [HttpPost("key-image-analysis")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> StartKeyImageAnalysis(
            [FromBody] AnalysisRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });

            await EnsureReadyAsync(ct);
            if (!await CanCaptureAsync(request.MovieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            // A movie is analysed by itself once its SF proxy appears, so the
            // button often has nothing to do: say so rather than paying for the
            // same run twice over.
            var preparation = await MoviePreparationStore.GetAsync(_connection, request.MovieId, ct);
            if (!request.Force &&
                preparation?.AnalysisStatus == MoviePreparationStore.Waiting)
            {
                return Conflict(new
                {
                    error = "The SF proxy is still being made; the key images are " +
                            "extracted by themselves once it is.",
                    stage = preparation.AnalysisStage,
                    progress = preparation.AnalysisProgress,
                    startedAt = preparation.StartedAt,
                    automatic = true
                });
            }

            if (!request.Force &&
                preparation?.AnalysisStatus == MoviePreparationStore.Running &&
                preparation.AnalysisJobId is { Length: > 0 })
            {
                return Conflict(new
                {
                    error = "This movie is already being analysed in the background.",
                    jobId = preparation.AnalysisJobId,
                    stage = preparation.AnalysisStage,
                    progress = preparation.AnalysisProgress,
                    startedAt = preparation.StartedAt,
                    automatic = true
                });
            }

            var variants = await _storage.GetMovieVariantsAsync(new[] { request.MovieId }, ct);
            var sourceKey = variants.FirstOrDefault()?.SlimKey;
            if (string.IsNullOrWhiteSpace(sourceKey))
                return BadRequest(new { error = "That movie has no SF proxy to analyse yet." });

            var description = (request.Description ?? "").Trim();
            if (description.Length == 0)
                description = (await MovieDescriptionAsync(request.MovieId, ct)).Description ?? "";

            var storyFrom = (request.StoryFrom ?? "").Trim().ToLowerInvariant();
            if (!_walkthroughOn)
                storyFrom = "description";
            if (storyFrom is not ("" or "walkthrough" or "description"))
                return BadRequest(new
                {
                    error = "storyFrom must be walkthrough or description."
                });

            // The plot is what a run is judged against unless it is asked for
            // the walkthrough by name.
            var ratios = await KeyImageCrop.RatiosAsync(_connection, request.MovieId, ct);
            var result = await _analysis.StartAsync(
                sourceKey, request.MovieId, description,
                storyFrom.Length == 0 ? "description" : storyFrom, ratios, ct);
            if (result.IsSuccess && JobId(result.Body) is { } jobId)
                await MoviePreparationStore.RecordAnalysisAsync(
                    _connection, request.MovieId, sourceKey, jobId, ct);
            return Content(result.Body, "application/json", System.Text.Encoding.UTF8);
        }

        /// <summary>
        /// What has been done to this movie without anybody asking: the
        /// walkthrough, the reading of it that rates which moments are worth a
        /// still, and the key image analysis, all off the back of its SF proxy
        /// appearing. This is what the tagging page shows as the
        /// movie's preparation status, and what tells the Analyse button a run
        /// is already going.
        /// </summary>
        [HttpGet("preparation")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetPreparation(
            [FromQuery] int movieId = 0,
            [FromQuery] string? movieIds = null,
            CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            if (!string.IsNullOrWhiteSpace(movieIds))
            {
                var ids = movieIds.Split(',', StringSplitOptions.RemoveEmptyEntries)
                    .Select(part => int.TryParse(part.Trim(), out var id) ? id : 0)
                    .Where(id => id > 0);
                var rows = await MoviePreparationStore.ListAsync(_connection, ids, ct);
                return Ok(new { movies = rows.Select(Preparation) });
            }

            var row = await MoviePreparationStore.GetAsync(_connection, movieId, ct);
            return row == null
                ? Ok(new { movieId, prepared = false })
                : Ok(Preparation(row));
        }

        private static string? JobId(string body)
        {
            try
            {
                using var document = JsonDocument.Parse(body);
                return document.RootElement.TryGetProperty("jobId", out var id) &&
                       id.ValueKind == JsonValueKind.String &&
                       id.GetString() is { Length: > 0 } value
                    ? value
                    : null;
            }
            catch (JsonException)
            {
                return null;
            }
        }

        private static object Preparation(MoviePreparationRow row) => new
        {
            movieId = row.MovieId,
            prepared = true,
            sourceKey = row.SourceKey,
            running = row.Running,
            startedAt = row.StartedAt,
            updatedAt = row.UpdatedAt,
            walkthrough = new
            {
                jobId = row.WalkthroughJobId,
                status = row.WalkthroughStatus,
                stage = row.WalkthroughStage,
                progress = row.WalkthroughProgress,
                shots = row.WalkthroughShots,
                error = row.WalkthroughError
            },
            story = new
            {
                jobId = row.StoryJobId,
                status = row.StoryStatus,
                stage = row.StoryStage,
                progress = row.StoryProgress,
                shotsRated = row.StoryRated,
                error = row.StoryError
            },
            analysis = new
            {
                jobId = row.AnalysisJobId,
                status = row.AnalysisStatus,
                stage = row.AnalysisStage,
                progress = row.AnalysisProgress,
                proposals = row.AnalysisProposals,
                error = row.AnalysisError
            }
        };

        /// <summary>
        /// The film described shot by shot: a timestamped account of what is on
        /// screen, cut from the SF proxy. Read back out of R2, so it survives
        /// the job that made it.
        /// </summary>
        [HttpGet("walkthrough")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status404NotFound)]
        public async Task<IActionResult> GetWalkthrough(
            [FromQuery] int movieId, CancellationToken ct = default)
        {
            var variants = await _storage.GetMovieVariantsAsync(new[] { movieId }, ct);
            var sourceKey = variants.FirstOrDefault()?.SlimKey;
            if (string.IsNullOrWhiteSpace(sourceKey))
                return NotFound(new { error = "That movie has no SF proxy." });

            var result = await _walkthrough.GetStoredAsync(sourceKey, ct);
            return Relay(result);
        }

        /// <summary>
        /// Describe the movie shot by shot now. Movies get this by themselves
        /// once their SF proxy appears, so this is for the ones whose proxy was
        /// made before that, and for a re-run.
        /// </summary>
        [HttpPost("walkthrough")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status409Conflict)]
        public async Task<IActionResult> StartWalkthrough(
            [FromBody] WalkthroughRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });

            if (!_walkthroughOn)
                return Conflict(new
                {
                    error = "Describing a movie shot by shot is switched off."
                });

            await EnsureReadyAsync(ct);
            if (!await CanCaptureAsync(request.MovieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            var existing = await MoviePreparationStore.GetAsync(_connection, request.MovieId, ct);
            if (existing?.WalkthroughStatus == MoviePreparationStore.Running &&
                existing.WalkthroughJobId is { Length: > 0 })
            {
                return Conflict(new
                {
                    error = "This movie is already being described in the background.",
                    jobId = existing.WalkthroughJobId,
                    stage = existing.WalkthroughStage,
                    progress = existing.WalkthroughProgress,
                    automatic = true
                });
            }

            var variants = await _storage.GetMovieVariantsAsync(new[] { request.MovieId }, ct);
            var sourceKey = variants.FirstOrDefault()?.SlimKey;
            if (string.IsNullOrWhiteSpace(sourceKey))
                return BadRequest(new { error = "That movie has no SF proxy to describe yet." });

            var result = await _walkthrough.StartAsync(sourceKey, request.MovieId, ct);
            if (!result.IsSuccess)
                return Relay(result);

            using var document = JsonDocument.Parse(result.Body);
            var jobId = document.RootElement.TryGetProperty("jobId", out var id)
                ? id.GetString() : null;
            if (jobId is { Length: > 0 })
            {
                // Recorded so the worker follows this run too and stores where it
                // got to, rather than the page having to.
                await MoviePreparationStore.TryClaimAsync(
                    _connection, request.MovieId, sourceKey, ct);
                await MoviePreparationStore.SetJobAsync(
                    _connection, request.MovieId, "walkthrough", jobId,
                    MoviePreparationStore.Running, null, ct);
            }

            return Relay(result);
        }

        private ContentResult Relay(TranscodeResult result) => new()
        {
            StatusCode = (int)result.Status,
            Content = result.Body,
            ContentType = "application/json"
        };

        /// <summary>
        /// What the analysis will be told the film is, unless the tagger edits
        /// it: frames are scored partly on how well they match this.
        /// </summary>
        [HttpGet("key-image-analysis/description")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetKeyImageDescription(
            [FromQuery] int movieId, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);
            var (description, source) = await MovieDescriptionAsync(movieId, ct);
            return Ok(new
            {
                description = description ?? "",
                proseColumn = source == MovieDescriptions.WikipediaSource ? null : source,
                proseSource = source,
                proseColumnsAvailable = await DescriptionColumnsAsync(ct)
            });
        }

        /// <summary>
        /// How an analysis job is getting on. Once it finishes, its proposals
        /// are pulled back and stored against the movie as undecided frames,
        /// which is what the tagger's grid then reads.
        /// </summary>
        [HttpGet("key-image-analysis/{jobId}")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetKeyImageAnalysis(
            string jobId, [FromQuery] int movieId, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var stored = movieId > 0 ? await CountProposalsAsync(movieId, ct) : 0;
            // Re-analysing a movie that already has proposals has to pull the
            // new run's frames too, so this follows the job rather than
            // whether the movie has any proposals at all.
            var wantProposals = movieId > 0 && !StoredJobs.ContainsKey(jobId);

            var result = await _analysis.GetJobAsync(jobId, wantProposals, ct);
            if (!result.IsSuccess)
                return StatusCode((int)result.Status, result.Body);

            using var document = JsonDocument.Parse(result.Body);
            var job = document.RootElement;
            var status = job.TryGetProperty("status", out var value) ? value.GetString() : null;

            if (wantProposals && status == "completed" &&
                job.TryGetProperty("proposals", out var proposals) &&
                proposals.ValueKind == JsonValueKind.Array)
            {
                stored = await StoreProposalsAsync(
                    movieId, proposals, StoryFrom(job), ct);
                StoredJobs[jobId] = stored;
            }

            return Ok(new
            {
                jobId = job.TryGetProperty("jobId", out var id) ? id.GetString() : jobId,
                status,
                stage = job.TryGetProperty("stage", out var stage) ? stage.GetString() : null,
                progress = job.TryGetProperty("progress", out var done) ? done.GetDouble() : 0,
                error = job.TryGetProperty("error", out var error) ? error.GetString() : null,
                proposed = stored
            });
        }

        /// <summary>
        /// Proposals still waiting on the tagger. Each carries the master frame
        /// number the still will eventually be cut at.
        ///
        /// A blend picks which frames a page holds — 0 weighs how the frame
        /// looks, 1 how much it matches the film's description, between the two
        /// — but the page still arrives in the order the frames appear in the
        /// film, since that is how a tagger reads a movie. byScore = true gives
        /// the page best-first instead.
        ///
        /// fromSeconds/toSeconds narrow the page to one stretch of the film, so
        /// a shot found in the walkthrough can show the frames proposed out of
        /// it; total then counts that stretch rather than the whole movie.
        ///
        /// storyFrom narrows the page to the run that judged the story half
        /// that way, which is how the walkthrough's frames and the plot's are
        /// compared; runs always reports what each way of judging has waiting,
        /// so the page knows which comparisons it can offer.
        ///
        /// decision reads the frames already judged instead of the undecided
        /// ones, so a tagger can look back over what they kept or threw away
        /// and change their mind; decisions counts all three either way.
        /// </summary>
        [HttpGet("key-image-proposals")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetKeyImageProposals(
            [FromQuery] int movieId,
            [FromQuery] int limit = 120,
            [FromQuery] int offset = 0,
            [FromQuery] double? blend = null,
            [FromQuery] bool byScore = false,
            [FromQuery] double? fromSeconds = null,
            [FromQuery] double? toSeconds = null,
            [FromQuery] string? storyFrom = null,
            [FromQuery] string? decision = null,
            [FromQuery] bool cropCheck = false,
            CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var run = (storyFrom ?? "").Trim().ToLowerInvariant();
            if (run is not ("" or "walkthrough" or "description"))
                return BadRequest(new
                {
                    error = "storyFrom must be walkthrough or description."
                });

            var wanted = (decision ?? "").Trim().ToLowerInvariant();
            if (wanted.Length == 0) wanted = "proposed";
            if (wanted is not ("proposed" or "kept" or "discarded"))
                return BadRequest(new
                {
                    error = "decision must be proposed, kept or discarded."
                });

            const string columns = @"id, position_seconds, frame_number, score, image_key,
       created_at, look_score, story_score, source, story_from, " + KeyImageCrop.Columns;

            var window =
                (fromSeconds.HasValue ? " AND position_seconds >= @fromSeconds" : "") +
                (toSeconds.HasValue ? " AND position_seconds <= @toSeconds" : "") +
                (run.Length == 0 ? "" : " AND story_from = @storyFrom") +
                (cropCheck ? " AND crop_check" : "");

            var page = @"
SELECT " + columns + @"
FROM frl.frl_movie_key_images
WHERE movie_id = @movieId AND decision = @decision" + window + @"
ORDER BY " + (blend.HasValue
                ? @"(1 - @blend) * COALESCE(look_score, 0) +
                    @blend * COALESCE(story_score, 0) DESC, position_seconds"
                : byScore
                    ? "score DESC, position_seconds"
                    : "position_seconds") + @"
LIMIT @limit OFFSET @offset";

            var sql = blend.HasValue && !byScore
                ? "SELECT * FROM (" + page + ") ranked ORDER BY position_seconds;"
                : page + ";";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@decision", wanted);
            if (blend.HasValue)
                cmd.Parameters.AddWithValue("@blend", (decimal)Math.Clamp(blend.Value, 0, 1));
            if (fromSeconds.HasValue)
                cmd.Parameters.AddWithValue("@fromSeconds", (decimal)fromSeconds.Value);
            if (toSeconds.HasValue)
                cmd.Parameters.AddWithValue("@toSeconds", (decimal)toSeconds.Value);
            if (run.Length > 0)
                cmd.Parameters.AddWithValue("@storyFrom", run);
            cmd.Parameters.AddWithValue("@limit", Math.Clamp(limit, 1, MaxProposalPageSize));
            cmd.Parameters.AddWithValue("@offset", Math.Max(0, offset));

            var proposals = new List<object>();
            await using (var reader = await cmd.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    var imageKey = reader.IsDBNull(4) ? null : reader.GetString(4);
                    var (crop, cropSource, croppedKey, check) = KeyImageCrop.Json(reader, 10);
                    proposals.Add(new
                    {
                        crop,
                        cropSource,
                        cropCheck = check,
                        croppedUrl = croppedKey == null ? null : _storage.CreateDownloadUrl(croppedKey, false),
                        id = reader.GetInt64(0),
                        movieId,
                        positionSeconds = (double)reader.GetDecimal(1),
                        frameNumber = reader.IsDBNull(2) ? (int?)null : reader.GetInt32(2),
                        score = reader.IsDBNull(3) ? (double?)null : (double)reader.GetDecimal(3),
                        imageKey,
                        imageUrl = imageKey == null ? null : _storage.CreateDownloadUrl(imageKey, false),
                        createdAt = reader.GetDateTime(5),
                        lookScore = reader.IsDBNull(6) ? (double?)null : (double)reader.GetDecimal(6),
                        storyScore = reader.IsDBNull(7) ? (double?)null : (double)reader.GetDecimal(7),
                        source = reader.IsDBNull(8) ? null : reader.GetString(8),
                        storyFrom = reader.IsDBNull(9) ? null : reader.GetString(9)
                    });
                }
            }

            var runs = await RunsAsync(movieId, wanted, ct);
            var total = cropCheck
                ? await CountDecidedAsync(movieId, wanted, fromSeconds, toSeconds, ct,
                    cropCheck: true, storyFrom: run.Length > 0 ? run : null)
                : run.Length > 0
                    ? runs.TryGetValue(run, out var counted) ? counted : 0
                    : await CountDecidedAsync(movieId, wanted, fromSeconds, toSeconds, ct);

            return Ok(new
            {
                proposals,
                total,
                storyFrom = run.Length == 0 ? null : run,
                runs,
                decision = wanted,
                decisions = await DecisionCountsAsync(movieId, ct)
            });
        }

        /// <summary>
        /// How many of the movie's frames sit at each decision, so the page can
        /// label its undecided, kept and discarded tabs without reading each.
        /// </summary>
        private async Task<Dictionary<string, int>> DecisionCountsAsync(
            int movieId, CancellationToken ct)
        {
            const string sql = @"
SELECT decision, count(*)
FROM frl.frl_movie_key_images
WHERE movie_id = @movieId
GROUP BY 1;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);

            var counts = new Dictionary<string, int>
            {
                ["proposed"] = 0,
                ["kept"] = 0,
                ["discarded"] = 0
            };
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                counts[reader.GetString(0)] = (int)reader.GetInt64(1);
            return counts;
        }

        /// <summary>
        /// The frames at one decision, optionally over a stretch of the film.
        /// </summary>
        private async Task<int> CountDecidedAsync(
            int movieId,
            string decision,
            double? fromSeconds,
            double? toSeconds,
            CancellationToken ct,
            bool cropCheck = false,
            string? storyFrom = null)
        {
            var sql = @"
SELECT count(*) FROM frl.frl_movie_key_images
WHERE movie_id = @movieId AND decision = @decision" +
                (fromSeconds.HasValue ? " AND position_seconds >= @fromSeconds" : "") +
                (toSeconds.HasValue ? " AND position_seconds <= @toSeconds" : "") +
                (storyFrom != null ? " AND story_from = @storyFrom" : "") +
                (cropCheck ? " AND crop_check" : "") + ";";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@decision", decision);
            if (storyFrom != null)
                cmd.Parameters.AddWithValue("@storyFrom", storyFrom);
            if (fromSeconds.HasValue)
                cmd.Parameters.AddWithValue("@fromSeconds", (decimal)fromSeconds.Value);
            if (toSeconds.HasValue)
                cmd.Parameters.AddWithValue("@toSeconds", (decimal)toSeconds.Value);
            return (int)(long)(await cmd.ExecuteScalarAsync(ct) ?? 0L);
        }

        /// <summary>
        /// What each way of judging the story half holds on this movie at the
        /// decision being read, so the page can offer one run against the
        /// other. Frames from before a run recorded how it judged are counted
        /// as "unknown".
        /// </summary>
        private async Task<Dictionary<string, int>> RunsAsync(
            int movieId, string decision, CancellationToken ct)
        {
            const string sql = @"
SELECT COALESCE(story_from, 'unknown'), count(*)
FROM frl.frl_movie_key_images
WHERE movie_id = @movieId AND decision = @decision AND source = 'ai'
GROUP BY 1;";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@decision", decision);

            var runs = new Dictionary<string, int>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                runs[reader.GetString(0)] = (int)reader.GetInt64(1);
            return runs;
        }

        /// <summary>
        /// Keep or discard a selection of proposals, or put them back undecided.
        /// Discarding leaves the row behind so the same frame is not proposed
        /// again; keeping turns it into one of the movie's key images.
        /// </summary>
        [HttpPost("key-images/decide")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> DecideKeyImages(
            [FromBody] DecisionRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });

            var decision = (request.Decision ?? "").Trim().ToLowerInvariant();
            if (decision is not ("kept" or "discarded" or "proposed"))
                return BadRequest(new { error = "decision must be kept, discarded or proposed." });

            var ids = (request.Ids ?? Array.Empty<long>()).Distinct().ToArray();
            if (ids.Length == 0)
                return BadRequest(new { error = "ids is required." });

            await EnsureReadyAsync(ct);

            const string movieSql =
                "SELECT DISTINCT movie_id FROM frl.frl_movie_key_images WHERE id = ANY(@ids);";
            var movieIds = new List<int>();
            await using (var lookup = new NpgsqlCommand(movieSql, _connection))
            {
                lookup.Parameters.AddWithValue("@ids", ids);
                await using var reader = await lookup.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    movieIds.Add(reader.GetInt32(0));
            }

            foreach (var movieId in movieIds)
                if (!await CanCaptureAsync(movieId, actingUser, ct))
                    return StatusCode(403, new { error = "That movie is not allocated to you." });

            const string sql = @"
UPDATE frl.frl_movie_key_images
SET decision = @decision,
    decided_by = CASE WHEN @decision = 'proposed' THEN NULL ELSE @actingUser END,
    decided_at = CASE WHEN @decision = 'proposed' THEN NULL ELSE now() END
WHERE id = ANY(@ids);";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@ids", ids);
            cmd.Parameters.AddWithValue("@decision", decision);
            cmd.Parameters.AddWithValue("@actingUser", actingUser);
            var affected = await cmd.ExecuteNonQueryAsync(ct);

            // A frame that has just become one of the movie's key images is
            // queued to have its technical terms read, so they are there when
            // the tagger opens it.
            if (decision == "kept")
                foreach (var movieId in movieIds)
                {
                    await KeyImageTagStore.QueueAsync(_connection, movieId, ids, false, ct);
                    await MarkKeyImagesExtractedAsync(movieId, ct);
                }

            var remaining = new Dictionary<int, int>();
            foreach (var movieId in movieIds)
                remaining[movieId] = await CountProposalsAsync(movieId, ct);

            return Ok(new { decision, decided = affected, remaining });
        }

        /// <summary>
        /// Put a movie's key images back to how they were before anyone judged
        /// them: every proposal undecided again, the terms read off them gone,
        /// and the movie back at the watched stage. The frames picked by hand
        /// go, being the tagger's own additions rather than proposals. What a
        /// tagger changed is kept, since that is training material and not a
        /// decision about this movie.
        /// </summary>
        [HttpPost("key-images/reset")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> ResetKeyImages(
            [FromBody] ResetKeyImagesRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });
            if (request.MovieId <= 0)
                return BadRequest(new { error = "movieId is required." });

            await EnsureReadyAsync(ct);

            if (!await CanCaptureAsync(request.MovieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            const string sql = @"
DELETE FROM frl.frl_movie_key_image_tags
WHERE key_image_id IN (
    SELECT id FROM frl.frl_movie_key_images WHERE movie_id = @movieId);

DELETE FROM frl.frl_movie_key_images
WHERE movie_id = @movieId AND COALESCE(source, 'tagger') <> 'ai';

UPDATE frl.frl_movie_key_images
SET decision = 'proposed',
    decided_by = NULL,
    decided_at = NULL,
    tag_status = NULL,
    tag_model_version = NULL,
    tag_error = NULL,
    tagged_at = NULL,
    tags_confirmed_by = NULL,
    tags_confirmed_at = NULL
WHERE movie_id = @movieId;

UPDATE frl.frl_movie_tagger_assignments
SET status = 'movie_watched',
    key_images_at = NULL,
    ai_tags_at = NULL,
    tags_confirmed_at = NULL,
    updated_at = now()
WHERE movie_id = @movieId
  AND status IN ('key_images_extracted', 'ai_tags_read', 'tags_confirmed');";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", request.MovieId);
            await cmd.ExecuteNonQueryAsync(ct);

            return Ok(new
            {
                movieId = request.MovieId,
                proposals = await CountProposalsAsync(request.MovieId, ct)
            });
        }

        /// <summary>
        /// The categories of technical term an image carries and the legal values
        /// of each, as the image tagger itself defines them. This is what the
        /// tagging page offers a tagger who disagrees with the model.
        /// </summary>
        [HttpGet("key-image-tags/taxonomy")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetImageTagTaxonomy(CancellationToken ct = default)
        {
            var result = await _imageTags.GetTaxonomyAsync(ct);
            return Content(result.Body, "application/json", System.Text.Encoding.UTF8);
        }

        /// <summary>
        /// How far each movie has got with the AI tags stage: how many of its
        /// kept frames have been read, are waiting, or could not be read. This
        /// is what the tagging list shows for the stage, without pulling every
        /// frame's terms back for every movie.
        /// </summary>
        [HttpGet("key-image-tags/progress")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetKeyImageTagProgress(
            [FromQuery] string? movieIds = null,
            [FromQuery] int movieId = 0,
            CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var ids = (movieIds ?? "")
                .Split(',', StringSplitOptions.RemoveEmptyEntries)
                .Select(part => int.TryParse(part.Trim(), out var id) ? id : 0)
                .Where(id => id > 0)
                .ToList();
            if (movieId > 0)
                ids.Add(movieId);

            var rows = await KeyImageTagStore.ProgressAsync(_connection, ids, ct);
            return Ok(new
            {
                movies = rows.Select(row => new
                {
                    movieId = row.MovieId,
                    kept = row.Kept,
                    waiting = row.Waiting,
                    tagged = row.Tagged,
                    failed = row.Failed,
                    confirmed = row.Confirmed
                })
            });
        }

        /// <summary>
        /// Every kept frame of a movie with its technical terms: what the image
        /// tagger read off the frame, the alternatives it ranked below, and what
        /// the tagger settled on where they have looked.
        /// </summary>
        [HttpGet("key-image-tags")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetKeyImageTags(
            [FromQuery] int movieId, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            await KeyImageTagStore.RequeueStaleAsync(
                _connection, movieId, StaleReadAfter, ct);
            var states = await KeyImageTagStore.ReadMovieAsync(_connection, movieId, ct);
            var images = states.Select(image => new
            {
                id = image.Id,
                movieId = image.MovieId,
                positionSeconds = image.PositionSeconds,
                imageKey = image.ImageKey,
                imageUrl = image.ImageKey == null
                    ? null
                    : _storage.CreateDownloadUrl(image.ImageKey, false),
                status = image.Status,
                modelVersion = image.ModelVersion,
                error = image.Error,
                taggedAt = image.TaggedAt,
                confirmedBy = image.ConfirmedBy,
                confirmedAt = image.ConfirmedAt,
                tags = image.Tags.Select(tag => new
                {
                    category = tag.Category,
                    aiValue = tag.AiValue,
                    aiConfidence = tag.AiConfidence,
                    options = JsonSerializer.Deserialize<JsonElement>(tag.Options ?? "[]"),
                    value = tag.Value,
                    decidedBy = tag.DecidedBy,
                    decidedAt = tag.DecidedAt
                })
            });

            return Ok(new
            {
                movieId,
                images,
                waiting = states.Count(image =>
                    image.Status is KeyImageTagStore.Pending or KeyImageTagStore.Running),
                // Split out so the page can say a frame is being read this
                // moment rather than only that it is somewhere in the queue.
                running = states.Count(image => image.Status == KeyImageTagStore.Running),
                tagged = states.Count(image => image.Status == KeyImageTagStore.Tagged),
                failed = states.Count(image => image.Status == KeyImageTagStore.Error),
                confirmed = states.Count(image => image.ConfirmedAt != null)
            });
        }

        /// <summary>
        /// Have the movie's kept frames read by the image tagger. Frames are
        /// queued and read a batch at a time in the background, since a batch is
        /// minutes of work; the page polls key-image-tags for the terms. A frame
        /// kept from now on is queued as it is kept, so this is for the frames
        /// kept before, and for reading one again.
        /// </summary>
        [HttpPost("key-image-tags")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> QueueKeyImageTags(
            [FromBody] TagRunRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });

            await EnsureReadyAsync(ct);
            if (!await CanCaptureAsync(request.MovieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            var queued = await KeyImageTagStore.QueueAsync(
                _connection, request.MovieId, request.Ids, request.Force, ct);

            return Ok(new { movieId = request.MovieId, queued });
        }

        /// <summary>
        /// Read a helping of the movie's kept frames now, and say what came of
        /// it. The background worker does this by itself, but a tagger who has
        /// just kept their frames wants them read while they watch, and wants to
        /// be told when the image tagger refuses rather than seeing a count that
        /// never moves. Frames the last run claimed and never finished are put
        /// back first.
        /// </summary>
        [HttpPost("key-image-tags/run")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> RunKeyImageTags(
            [FromBody] TagRunRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });
            if (request.MovieId <= 0)
                return BadRequest(new { error = "movieId is required." });

            await EnsureReadyAsync(ct);
            if (!await CanCaptureAsync(request.MovieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            await KeyImageTagStore.RequeueStaleAsync(
                _connection, request.MovieId, StaleReadAfter, ct);
            var queued = await KeyImageTagStore.QueueAsync(
                _connection, request.MovieId, request.Ids, request.Force, ct);

            // One helping per request: a batch is a minute or two of the image
            // tagger's time, and a request that outlived the page's patience
            // would leave its frames claimed.
            var batches = Math.Clamp(request.Batches ?? 2, 1, 8);
            var claims = await KeyImageTagStore.ClaimAsync(
                _connection, _imageTags.BatchLimit * batches, ct, request.MovieId);

            var tagged = 0;
            if (claims.Count > 0)
                tagged = await KeyImageTagWorker.TagBatchesAsync(
                    _connection, _storage, _imageTags, claims, _logger, ct);

            // A movie whose frames were kept before the stage existed is still
            // sitting at watched, and the reading stage only moves a movie on
            // from key images, so it is caught up here rather than stranded.
            await MarkKeyImagesExtractedAsync(request.MovieId, ct);
            await KeyImageTagStore.AdvanceReadMoviesAsync(_connection, ct);

            var progress = (await KeyImageTagStore.ProgressAsync(
                _connection, new[] { request.MovieId }, ct)).FirstOrDefault();

            return Ok(new
            {
                movieId = request.MovieId,
                queued,
                sent = claims.Count,
                tagged,
                kept = progress?.Kept ?? 0,
                waiting = progress?.Waiting ?? 0,
                read = progress?.Tagged ?? 0,
                failed = progress?.Failed ?? 0
            });
        }

        /// <summary>
        /// A frame claimed this long ago and still unread belongs to a pass that
        /// stopped, so it is put back rather than left as being read. A run
        /// holds its claims for the life of one request, which the host cuts off
        /// well inside this, so nothing live is taken off a pass that is working.
        /// </summary>
        private static readonly TimeSpan StaleReadAfter = TimeSpan.FromMinutes(5);

        /// <summary>
        /// Move a watched movie on to the key images stage, now that it has key
        /// images. A movie further along is left where it is.
        /// </summary>
        private async Task MarkKeyImagesExtractedAsync(int movieId, CancellationToken ct)
        {
            const string sql = @"
UPDATE frl.frl_movie_tagger_assignments
SET status = 'key_images_extracted',
    key_images_at = COALESCE(key_images_at, now()),
    updated_at = now()
WHERE movie_id = @movieId
  AND status = 'movie_watched'
  AND EXISTS (
      SELECT 1 FROM frl.frl_movie_key_images
      WHERE movie_id = @movieId AND decision = 'kept');";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        /// <summary>
        /// What the tagger settled on for one image's terms. Their choice is kept
        /// beside the model's own, not over it, so a term a person changed can
        /// always be told from a term nobody questioned — which is what the model
        /// is retrained on.
        /// </summary>
        [HttpPut("key-images/{id:long}/tags")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        [ProducesResponseType(StatusCodes.Status404NotFound)]
        public async Task<IActionResult> SaveKeyImageTags(
            long id, [FromBody] TagDecisionRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });
            if (request.Tags is not { Count: > 0 })
                return BadRequest(new { error = "tags is required." });

            await EnsureReadyAsync(ct);

            if (await KeyImageTagStore.MovieOfAsync(_connection, id, ct) is not int movieId)
                return NotFound(new { error = "No such key image." });
            if (!await CanCaptureAsync(movieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            var legal = await LegalTagValuesAsync(ct);
            var chosen = new Dictionary<string, string>();

            foreach (var (category, value) in request.Tags)
            {
                var name = (category ?? "").Trim();
                if (legal.Count > 0 && !legal.ContainsKey(name))
                    return BadRequest(new { error = $"{name} is not a category the tagger reads." });

                var chosenValue = (value ?? "").Trim();
                if (legal.TryGetValue(name, out var values) && chosenValue.Length > 0)
                {
                    var illegal = chosenValue
                        .Split('+', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
                        .FirstOrDefault(term => !values.Contains(term));
                    if (illegal != null)
                        return BadRequest(new
                        {
                            error = $"{illegal} is not a value {name} can take."
                        });
                }

                chosen[name] = chosenValue;
            }

            var taxonomy = await _imageTags.GetTaxonomyAsync(ct);
            if (taxonomy.IsSuccess)
            {
                var broken = TagRules.Errors(taxonomy.Body, chosen);
                if (broken.Count > 0)
                    return BadRequest(new { error = string.Join(" ", broken) });
            }

            await KeyImageTagStore.SaveDecisionsAsync(_connection, id, chosen, actingUser, ct);
            return Ok(new { id, saved = chosen.Count, decidedBy = actingUser });
        }

        /// <summary>
        /// Tick an image off as reviewed, so a tagger can tell the frames they
        /// have been through from the ones they have not. Sending confirmed as
        /// false takes the tick back.
        /// </summary>
        [HttpPut("key-images/{id:long}/tags/confirm")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        [ProducesResponseType(StatusCodes.Status404NotFound)]
        public async Task<IActionResult> ConfirmKeyImageTags(
            long id, [FromBody] TagConfirmRequest request, CancellationToken ct = default)
        {
            var actingUser = (request.ActingUser ?? "").Trim();
            if (string.IsNullOrWhiteSpace(actingUser))
                return BadRequest(new { error = "actingUser is required." });

            await EnsureReadyAsync(ct);

            if (await KeyImageTagStore.MovieOfAsync(_connection, id, ct) is not int movieId)
                return NotFound(new { error = "No such key image." });
            if (!await CanCaptureAsync(movieId, actingUser, ct))
                return StatusCode(403, new { error = "That movie is not allocated to you." });

            await KeyImageTagStore.ConfirmAsync(
                _connection, id, request.Confirmed, actingUser, ct);

            // The tick was the movie's last, or it took back the tick that was:
            // either way the movie's stage follows it, so a movie nobody has
            // left anything to do on reads differently in the list.
            var stage = await KeyImageTagStore.SettleConfirmedStageAsync(
                _connection, movieId, ct);

            return Ok(new
            {
                id,
                confirmed = request.Confirmed,
                confirmedBy = request.Confirmed ? actingUser : null,
                stage
            });
        }

        /// <summary>
        /// The terms taggers read differently from the model: one row per term,
        /// with what the model said and how sure it was beside what the person
        /// settled on. This is the batch the model is retrained from, so by
        /// default it returns only the corrections no batch has taken yet.
        /// </summary>
        [HttpGet("key-image-tags/changes")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetKeyImageTagChanges(
            [FromQuery] int movieId = 0,
            [FromQuery] bool pendingOnly = true,
            [FromQuery] int limit = 1000,
            CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var rows = await KeyImageTagStore.ChangesAsync(
                _connection, movieId, pendingOnly, Math.Clamp(limit, 1, 10000), ct);

            return Ok(new
            {
                changes = rows.Select(row => new
                {
                    id = row.Id,
                    keyImageId = row.KeyImageId,
                    movieId = row.MovieId,
                    imageKey = row.ImageKey,
                    imageUrl = row.ImageKey == null
                        ? null
                        : _storage.CreateDownloadUrl(row.ImageKey, false),
                    category = row.Category,
                    aiValue = row.AiValue,
                    aiConfidence = row.AiConfidence,
                    modelVersion = row.ModelVersion,
                    previousValue = row.PreviousValue,
                    value = row.Value,
                    changedBy = row.ChangedBy,
                    changedAt = row.ChangedAt,
                    exportedAt = row.ExportedAt
                })
            });
        }

        /// <summary>
        /// Mark corrections as taken by a retraining batch, so the next batch
        /// starts after them.
        /// </summary>
        [HttpPost("key-image-tags/changes/exported")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> MarkKeyImageTagChangesExported(
            [FromBody] TagChangeExportRequest request, CancellationToken ct = default)
        {
            if (request.Ids is not { Length: > 0 })
                return BadRequest(new { error = "ids is required." });

            await EnsureReadyAsync(ct);
            var marked = await KeyImageTagStore.MarkChangesExportedAsync(
                _connection, request.Ids, ct);
            return Ok(new { marked });
        }

        /// <summary>
        /// The batch the weekly retraining learns from: every category of every
        /// frame a tagger has stood by and no batch has taken, with a link to
        /// the picture. Frames are only stamped as taken when the job says it
        /// has them, so a run that dies loses nothing.
        /// </summary>
        [HttpGet("key-image-tags/training-decisions")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetTrainingDecisions(
            [FromQuery] int limit = 2000, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var rows = await KeyImageTagStore.TrainingDecisionsAsync(
                _connection, Math.Clamp(limit, 1, 20000), ct);

            return Ok(new
            {
                frameIds = rows.Select(row => row.KeyImageId).Distinct(),
                corrections = rows.Count(row => row.Corrected),
                decisions = rows.Select(row => new
                {
                    imageId = row.KeyImageId,
                    movieId = row.MovieId,
                    imageUrl = _storage.CreateDownloadUrl(row.ImageKey, false),
                    category = row.Category,
                    chosenValue = row.Value,
                    corrected = row.Corrected
                })
            });
        }

        /// <summary>
        /// Mark frames as taken by a retraining batch.
        /// </summary>
        [HttpPost("key-image-tags/training-decisions/exported")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> MarkTrainingDecisionsExported(
            [FromBody] TagChangeExportRequest request, CancellationToken ct = default)
        {
            if (request.Ids is not { Length: > 0 })
                return BadRequest(new { error = "ids is required." });

            await EnsureReadyAsync(ct);
            var marked = await KeyImageTagStore.MarkFramesExportedAsync(
                _connection, request.Ids, ct);
            return Ok(new { marked });
        }

        /// <summary>
        /// The tagging work as numbers over a date range: day by day, by tagger,
        /// and by technical category, for the admin dashboard's charts. The
        /// range is inclusive of both days; it defaults to the last 30.
        /// </summary>
        [HttpGet("stats")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetStats(
            [FromQuery] string? from = null,
            [FromQuery] string? to = null,
            [FromQuery] string? tagger = null,
            CancellationToken ct = default)
        {
            var (first, last, end) = StatsRange(from, to);

            await EnsureReadyAsync(ct);

            var totals = await TaggingStatsStore.TotalsAsync(_connection, first, end, tagger, ct);
            var days = await TaggingStatsStore.DaysAsync(_connection, first, end, tagger, ct);
            var taggers = await TaggingStatsStore.TaggersAsync(_connection, first, end, ct);
            var categories = await TaggingStatsStore.CategoriesAsync(_connection, first, end, tagger, ct);
            var stages = await TaggingStatsStore.StagesAsync(_connection, tagger, ct);

            if (!string.IsNullOrWhiteSpace(tagger))
                taggers = taggers
                    .Where(t => string.Equals(t.Tagger, tagger.Trim(), StringComparison.OrdinalIgnoreCase))
                    .ToList();

            return Ok(new
            {
                from = first.ToString("yyyy-MM-dd"),
                to = last.ToString("yyyy-MM-dd"),
                tagger = string.IsNullOrWhiteSpace(tagger) ? null : tagger.Trim(),
                totals = new
                {
                    movies = totals.Movies,
                    moviesFinished = totals.MoviesFinished,
                    proposed = totals.Proposed,
                    kept = totals.Kept,
                    discarded = totals.Discarded,
                    read = totals.Read,
                    confirmed = totals.Confirmed,
                    corrections = totals.Corrections,
                    taggers = totals.Taggers
                },
                days = days.Select(d => new
                {
                    day = d.Day.ToString("yyyy-MM-dd"),
                    kept = d.Kept,
                    discarded = d.Discarded,
                    read = d.Read,
                    confirmed = d.Confirmed,
                    corrections = d.Corrections,
                    moviesFinished = d.MoviesFinished
                }),
                taggers = taggers.Select(t => new
                {
                    tagger = t.Tagger,
                    moviesAllocated = t.MoviesAllocated,
                    moviesFinished = t.MoviesFinished,
                    kept = t.Kept,
                    discarded = t.Discarded,
                    confirmed = t.Confirmed,
                    corrections = t.Corrections,
                    lastActive = t.LastActive
                }),
                categories = categories.Select(c => new
                {
                    category = c.Category,
                    confirmed = c.Confirmed,
                    corrections = c.Corrections
                }),
                stages = stages.Select(s => new { stage = s.Stage, movies = s.Movies })
            });
        }

        /// <summary>
        /// The movies behind a figure on the dashboard: everything allocated,
        /// or narrowed to a stage, a tagger, or the movies finished or worked
        /// on inside the period. Capped at 200, newest activity first.
        /// </summary>
        [HttpGet("stats/movies")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetStatsMovies(
            [FromQuery] string? from = null,
            [FromQuery] string? to = null,
            [FromQuery] string? tagger = null,
            [FromQuery] string? stage = null,
            [FromQuery] string? metric = null,
            CancellationToken ct = default)
        {
            var normalizedStage = NormalizeStatus(stage);
            if (!string.IsNullOrWhiteSpace(stage) && normalizedStage == null)
                return BadRequest(new { error = "stage must be one of: " + string.Join(", ", Statuses) });

            var (first, last, end) = StatsRange(from, to);

            await EnsureReadyAsync(ct);

            var movies = await TaggingStatsStore.MoviesAsync(
                _connection, first, end, tagger, normalizedStage, metric, PosterBaseUrl, ct);

            return Ok(new
            {
                from = first.ToString("yyyy-MM-dd"),
                to = last.ToString("yyyy-MM-dd"),
                movies = movies.Select(m => new
                {
                    movieId = m.MovieId,
                    title = m.Title,
                    year = m.Year,
                    poster = m.Poster,
                    tagger = m.Tagger,
                    status = m.Status,
                    assignedAt = m.AssignedAt,
                    finishedAt = m.FinishedAt,
                    kept = m.Kept,
                    discarded = m.Discarded,
                    confirmed = m.Confirmed,
                    corrections = m.Corrections,
                    lastActive = m.LastActive
                })
            });
        }

        /// <summary>
        /// What a category's corrections were term by term: the model's answer,
        /// the tagger's, and how often that swap was made.
        /// </summary>
        [HttpGet("stats/terms")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetStatsTerms(
            [FromQuery] string? from = null,
            [FromQuery] string? to = null,
            [FromQuery] string? category = null,
            [FromQuery] string? tagger = null,
            CancellationToken ct = default)
        {
            var (first, last, end) = StatsRange(from, to);

            await EnsureReadyAsync(ct);

            var terms = await TaggingStatsStore.TermsAsync(
                _connection, first, end, category, tagger, ct);

            return Ok(new
            {
                from = first.ToString("yyyy-MM-dd"),
                to = last.ToString("yyyy-MM-dd"),
                category = string.IsNullOrWhiteSpace(category) ? null : category.Trim(),
                terms = terms.Select(t => new
                {
                    category = t.Category,
                    from = t.From,
                    to = t.To,
                    corrections = t.Corrections
                })
            });
        }

        /// <summary>
        /// The days a range covers: inclusive of both ends for the caller, with
        /// an exclusive end for the SQL, and never longer than a couple of years.
        /// </summary>
        static (DateTime First, DateTime Last, DateTime End) StatsRange(string? from, string? to)
        {
            var today = DateTime.UtcNow.Date;
            if (!DateTime.TryParse(to, out var last)) last = today;
            if (!DateTime.TryParse(from, out var first)) first = last.AddDays(-29);
            first = first.Date;
            last = last.Date;
            if (last < first) (first, last) = (last, first);
            if ((last - first).TotalDays > 730) first = last.AddDays(-730);
            return (first, last, last.AddDays(1));
        }

        /// <summary>What each week's retraining did, newest first.</summary>
        [HttpGet("training-runs")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetTrainingRuns(
            [FromQuery] int limit = 20, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var rows = await TrainingRunStore.ListAsync(
                _connection, Math.Clamp(limit, 1, 200), ct);

            return Ok(new
            {
                runs = rows.Select(row => new
                {
                    id = row.Id,
                    status = row.Status,
                    modelVersion = row.ModelVersion,
                    frames = row.Frames,
                    decisions = row.Decisions,
                    corrections = row.Corrections,
                    promoted = row.Promoted,
                    note = row.Note,
                    report = row.Report is { Length: > 0 } text
                        ? JsonDocument.Parse(text).RootElement
                        : (JsonElement?)null,
                    startedAt = row.StartedAt,
                    finishedAt = row.FinishedAt
                })
            });
        }

        /// <summary>Open a retraining run, for the weekly job to report into.</summary>
        [HttpPost("training-runs")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> StartTrainingRun(
            [FromBody] TrainingRunStartRequest request, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            var id = await TrainingRunStore.StartAsync(
                _connection,
                Math.Max(0, request.Frames),
                Math.Max(0, request.Decisions),
                Math.Max(0, request.Corrections),
                ct);
            return Ok(new { id });
        }

        /// <summary>Close a retraining run with what it found.</summary>
        [HttpPut("training-runs/{id:long}")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        [ProducesResponseType(StatusCodes.Status404NotFound)]
        public async Task<IActionResult> FinishTrainingRun(
            long id, [FromBody] TrainingRunFinishRequest request,
            CancellationToken ct = default)
        {
            var status = (request.Status ?? "").Trim().ToLowerInvariant();
            if (Array.IndexOf(TrainingRunStatuses, status) < 0)
                return BadRequest(new
                {
                    error = "status must be one of: " + string.Join(", ", TrainingRunStatuses)
                });

            await EnsureReadyAsync(ct);

            var updated = await TrainingRunStore.FinishAsync(
                _connection, id, status, request.ModelVersion, request.Promoted,
                request.Note,
                request.Report?.GetRawText(),
                ct);
            return updated ? Ok(new { id, status }) : NotFound(new { error = "No such run." });
        }

        /// <summary>
        /// The values each category may take, from the image tagger's taxonomy.
        /// Empty when the tagger cannot be reached, in which case a tagger's
        /// choice is taken on trust rather than refused.
        /// </summary>
        private async Task<Dictionary<string, HashSet<string>>> LegalTagValuesAsync(
            CancellationToken ct)
        {
            var legal = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);

            var result = await _imageTags.GetTaxonomyAsync(ct);
            if (!result.IsSuccess)
                return legal;

            try
            {
                using var document = JsonDocument.Parse(result.Body);
                if (!document.RootElement.TryGetProperty("categories", out var categories) ||
                    categories.ValueKind != JsonValueKind.Object)
                    return legal;

                foreach (var category in categories.EnumerateObject())
                {
                    var values = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                    if (category.Value.TryGetProperty("values", out var allowed) &&
                        allowed.ValueKind == JsonValueKind.Array)
                    {
                        foreach (var value in allowed.EnumerateArray())
                            if (value.GetString() is { Length: > 0 } text)
                                values.Add(text);
                    }

                    legal[category.Name] = values;
                }
            }
            catch (JsonException)
            {
                return new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
            }

            return legal;
        }

        private Task<int> CountProposalsAsync(int movieId, CancellationToken ct) =>
            KeyImageProposalStore.CountAsync(_connection, movieId, ct);

        private Task<int> StoreProposalsAsync(
            int movieId, JsonElement proposals, string? storyFrom, CancellationToken ct) =>
            KeyImageProposalStore.StoreAsync(
                _connection, movieId, proposals, storyFrom, ct);

        /// <summary>
        /// How the run judged the story half: reading the movie's walkthrough,
        /// or matching frames against its plot summary.
        /// </summary>
        private static string? StoryFrom(JsonElement job) =>
            job.TryGetProperty("storyFrom", out var from) ? from.GetString() : null;

        private Task<string[]> DescriptionColumnsAsync(CancellationToken ct) =>
            MovieDescriptions.ColumnsAsync(_connection, ct);

        private Task<(string? Description, string? Source)> MovieDescriptionAsync(
            int movieId, CancellationToken ct) =>
            MovieDescriptions.ForAsync(_connection, _synopsis, movieId, ct);

        /// <summary>Remove an allocation, putting the movie back in the pool.</summary>
        [HttpDelete("assignments/{movieId:int}")]
        [ProducesResponseType(StatusCodes.Status204NoContent)]
        [ProducesResponseType(StatusCodes.Status403Forbidden)]
        public async Task<IActionResult> Unassign(
            int movieId, [FromQuery] string? actingUser = null, CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);
            if (!await IsAdminAsync(actingUser, ct))
                return StatusCode(403, new { error = "Only an admin can unallocate movies." });

            const string sql = "DELETE FROM frl.frl_movie_tagger_assignments WHERE movie_id = @movieId;";
            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            await cmd.ExecuteNonQueryAsync(ct);
            return NoContent();
        }

        /// <summary>
        /// Per-tagger counts by status, for the admin's progress table and a
        /// tagger's own profile cards.
        /// </summary>
        [HttpGet("summary")]
        [ProducesResponseType(StatusCodes.Status200OK)]
        public async Task<IActionResult> GetSummary(CancellationToken ct = default)
        {
            await EnsureReadyAsync(ct);

            const string sql = @"
SELECT u.name,
       COUNT(a.movie_id) FILTER (WHERE a.status = 'tagger_allocated') AS allocated,
       COUNT(a.movie_id) FILTER (WHERE a.status = 'movie_watched') AS watched,
       COUNT(a.movie_id) FILTER (WHERE a.status = 'key_images_extracted') AS key_images,
       COUNT(a.movie_id) FILTER (WHERE a.status = 'ai_tags_read') AS ai_tags,
       COUNT(a.movie_id) FILTER (WHERE a.status = 'tags_confirmed') AS confirmed
FROM frl.frl_camera_movement_users u
LEFT JOIN frl.frl_movie_tagger_assignments a ON lower(a.tagger) = lower(u.name)
GROUP BY u.name
ORDER BY lower(u.name);";

            await using var cmd = new NpgsqlCommand(sql, _connection);
            var rows = new List<object>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add(new
                {
                    tagger = reader.GetString(0),
                    allocated = (int)reader.GetInt64(1),
                    watched = (int)reader.GetInt64(2),
                    keyImages = (int)reader.GetInt64(3),
                    aiTags = (int)reader.GetInt64(4),
                    confirmed = (int)reader.GetInt64(5)
                });
            }

            return Ok(new { taggers = rows });
        }

        private static string? NormalizeStatus(string? status)
        {
            if (string.IsNullOrWhiteSpace(status)) return null;
            var value = status.Trim().ToLowerInvariant().Replace(' ', '_');
            return Array.IndexOf(Statuses, value) >= 0 ? value : null;
        }

        private async Task EnsureReadyAsync(CancellationToken ct)
        {
            if (_connection.State != ConnectionState.Open)
                await _connection.OpenAsync(ct);

            // Mirrors migrations/030 so a slot that hasn't had migrations run
            // still works, matching how the camera movement tables are handled.
            const string sql = @"
CREATE TABLE IF NOT EXISTS frl.frl_movie_tagger_assignments (
    movie_id     INTEGER      PRIMARY KEY,
    tagger       VARCHAR(120) NOT NULL,
    status       VARCHAR(24)  NOT NULL DEFAULT 'tagger_allocated',
    note         TEXT,
    assigned_by  VARCHAR(120),
    assigned_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_fmta_tagger
    ON frl.frl_movie_tagger_assignments (lower(tagger));
ALTER TABLE frl.frl_movie_tagger_assignments
    ADD COLUMN IF NOT EXISTS watch_position_seconds INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS watch_duration_seconds INTEGER,
    ADD COLUMN IF NOT EXISTS watched_at             TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS key_images_at          TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS ai_tags_at             TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS tags_confirmed_at      TIMESTAMPTZ;
UPDATE frl.frl_movie_tagger_assignments
SET status = 'movie_watched', watched_at = COALESCE(watched_at, updated_at)
WHERE status = 'done';
UPDATE frl.frl_movie_tagger_assignments
SET status = 'tagger_allocated'
WHERE status IN ('not_started', 'in_progress');
CREATE TABLE IF NOT EXISTS frl.frl_movie_key_images (
    id               BIGSERIAL     PRIMARY KEY,
    movie_id         INTEGER       NOT NULL,
    position_seconds NUMERIC(10,3) NOT NULL,
    thumbnail        TEXT,
    captured_by      VARCHAR(120),
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);
-- Superseded by ux_fmki_movie_position_story below, which allows a second of
-- film to be proposed by both ways of judging the story.
DROP INDEX IF EXISTS frl.ux_fmki_movie_position;
ALTER TABLE frl.frl_movie_key_images
    ADD COLUMN IF NOT EXISTS frame_number INTEGER,
    ADD COLUMN IF NOT EXISTS source       VARCHAR(16)  NOT NULL DEFAULT 'tagger',
    ADD COLUMN IF NOT EXISTS decision     VARCHAR(16)  NOT NULL DEFAULT 'kept',
    ADD COLUMN IF NOT EXISTS score        NUMERIC(6,3),
    ADD COLUMN IF NOT EXISTS look_score   NUMERIC(6,3),
    ADD COLUMN IF NOT EXISTS story_score  NUMERIC(6,3),
    ADD COLUMN IF NOT EXISTS story_from   VARCHAR(16),
    ADD COLUMN IF NOT EXISTS image_key    TEXT,
    ADD COLUMN IF NOT EXISTS decided_by   VARCHAR(120),
    ADD COLUMN IF NOT EXISTS decided_at   TIMESTAMPTZ;
-- One row per second of film per way of judging it, so a movie can hold the
-- walkthrough's run and the plot's at once and the two be compared.
CREATE UNIQUE INDEX IF NOT EXISTS ux_fmki_movie_position_story
    ON frl.frl_movie_key_images (movie_id, position_seconds, COALESCE(story_from, ''));
CREATE INDEX IF NOT EXISTS idx_fmki_movie_decision
    ON frl.frl_movie_key_images (movie_id, decision);"
                + MoviePreparationStore.Schema + KeyImageTagStore.Schema
                + TrainingRunStore.Schema + KeyImageCrop.Schema
                + TaggingDropStore.Schema + TaggingQcNoteStore.Schema
                + TaggingWorkflowStore.Schema;
            await SchemaOnce.EnsureAsync(_connection, sql, ct);
        }

        /// <summary>Admins, and the tagger the movie is allocated to, may pick frames.</summary>
        private async Task<bool> CanCaptureAsync(int movieId, string actingUser, CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(actingUser)) return false;
            if (await IsAdminAsync(actingUser, ct)) return true;

            const string sql = @"
SELECT 1 FROM frl.frl_movie_tagger_assignments
WHERE movie_id = @movieId AND lower(tagger) = lower(@actingUser) LIMIT 1;";
            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@movieId", movieId);
            cmd.Parameters.AddWithValue("@actingUser", actingUser);
            return await cmd.ExecuteScalarAsync(ct) != null;
        }

        private async Task<bool> IsAdminAsync(string? name, CancellationToken ct)
        {
            if (string.IsNullOrWhiteSpace(name)) return false;
            const string sql =
                "SELECT is_admin FROM frl.frl_camera_movement_users WHERE lower(name) = lower(@name) LIMIT 1;";
            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@name", name.Trim());
            return await cmd.ExecuteScalarAsync(ct) is bool isAdmin && isAdmin;
        }

        private async Task<bool> UserExistsAsync(string name, CancellationToken ct)
        {
            const string sql =
                "SELECT 1 FROM frl.frl_camera_movement_users WHERE lower(name) = lower(@name) LIMIT 1;";
            await using var cmd = new NpgsqlCommand(sql, _connection);
            cmd.Parameters.AddWithValue("@name", name);
            return await cmd.ExecuteScalarAsync(ct) != null;
        }
    }
}
