"""Modal app that finds where each still really is in its movie and recuts its
9s clip around it, for clips cut from a wrong frame (e.g. a detection batch
matched against a different cut of the film).

1. Every clip in clips_9s/<movie_id>/<randid>.mp4 is matched against its still.
   A clip is flagged when the best-matching frame is away from the 4.5s centre
   (or the clip is missing), or when it scores under MATCH_MIN and SIFT keypoint
   matching (which ignores grading) doesn't find the still at the centre either.
2. The whole film is pulled from the movie server (:8888 /extract-clip) in 30s
   windows and every frame is matched against every flagged still at once.
3. Each still found in the film gets a new 9s clip centred on its frame (or as
   near as the film's start allows), which must have the still there before it
   is used. With recut_all every still is searched for and recut, not only the
   flagged ones. A flagged still the pixel match can't find is looked for with
   SIFT at its best pixel-match candidates and history times. A clip that already matched keeps its clip if its still can't
   be found or the recut fails. With apply the old
   clip and its 3 previews are copied to clips_9s_backup_<date>/<movie_id>/,
   the new clip is uploaded and the old previews are deleted.

Scene boundaries, previews and any database writes are left to the caller
(AdminPanelAPI ClipRelocateWorker).

POST /  (label clip-relocate-start) spawns a job and returns its call_id.
GET  /?call_id=&job_tag= (label clip-relocate-result) returns its progress or result.
"""

import modal

app = modal.App("clip-relocate")

image = (
    modal.Image.debian_slim(python_version="3.11")
    .apt_install("ffmpeg")
    .pip_install("boto3", "fastapi[standard]", "numpy", "opencv-python-headless", "requests")
)

progress = modal.Dict.from_name("clip-relocate-progress", create_if_missing=True)

MOVIE_SERVER = "http://18.246.149.7:8888"
# Whole films, basic auth from the `movie-server` secret (MOVIE_USERNAME / MOVIE_PASSWORD).
MOVIE_FILE_URL = "http://18.246.149.7:8889/movie/{movie_id}.mp4"
FILM_BUCKET = "movies"
FILM_DECODE_PROCS = 8
clip_image = image.pip_install("torch", "open_clip_torch", "pillow")
# CLIP finds a graded still's scene when the pixel match can't: its best moments (sampled at
# CLIP_RATE fps) are added to SIFT's candidates, and a still SIFT still can't confirm is reported
# with its CLIP best time for review when that scores at least CLIP_REVIEW_MIN.
CLIP_RATE = 2
CLIP_REVIEW_MIN = 0.7
# A SIFT find must also look like the still to CLIP (best within 1s of it): SIFT alone can match a
# still to a film leader or title card. Films shorter than SIFT_FILM_MIN (stubs) get neither search.
CLIP_CONFIRM_MIN = 0.55
# A flagged still that neither the pixel match nor SIFT can place is recut at CLIP's best moment
# when it scores at least this. It may be a second or two off within the scene, so it is not verified.
CLIP_RECUT_MIN = 0.75
SIFT_FILM_MIN = 600
# Clips per recut_film machine; each machine downloads the film from R2 once.
RECUT_CHUNK = 80
# Crunch now answers stills with a login page, so :8889 (movie-server login) is tried first.
STILL_URLS = ["http://18.246.149.7:8889/file/small_{rid}.{ext}",
              "https://crunch.shotdeck.com/assets/images/stills/smthumb/small_{rid}.{ext}"]
# The thumbnail keeps the uploaded file's extension, which isn't always .jpg.
STILL_EXTS = ["jpg", "png", "JPG", "jpeg"]
# crunch refuses requests without a browser user agent.
STILL_HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/120"}
SOURCE_PREFIX = "clips_9s"
PREVIEW_SUFFIXES = ["_short", "_short_960", "_short_1920"]
BUCKET_NAME = "clips"

CLIP_SECONDS = 9.0
CLIP_CENTRE = 4.5
WINDOW_SECONDS = 30
# A frame at least this similar to the still is the still.
MATCH_MIN = 0.9
# How much a film frame must beat a weak_match clip's own best score to replace it.
WEAK_MATCH_GAIN = 0.05
# The best frame may be this far from the centre before a clip is flagged...
CENTRE_TOLERANCE = 0.5
# ...unless the centre frame scores within this of it (static shots).
CENTRE_SLACK = 0.02
# A weaker match counts when it lands this close to where the movie's drift line
# (fitted from its confident matches) puts the still: stills graded differently
# from the film's copy can score well under MATCH_MIN at the right frame.
DRIFT_MATCH_MIN = 0.6
DRIFT_TOLERANCE = 2.0
DRIFT_MIN_POINTS = 8
# A history "Frame #" is a frame number for some stills and milliseconds for others, even
# within one movie, so a line is also fitted (or, with too few matches, assumed) per unit.
# A match on one of those lines must score within this of the still's best in the film.
UNIT_MATCH_SLACK = 0.1
# The :8888 box re-encodes each window; at 8 at once its ffmpeg runs get OOM-killed.
MOVIE_SERVER_PARALLEL = 4
# An encode with black borders (letterbox/windowbox) the still lacks scores 0.6-0.9 at the right
# frame, so each image is also compared with its borders cropped, and the better score counts.
# A row/column is border when nearly all of it is below this level.
BORDER_LEVEL = 24
FEATURE_SIZE = 96 * 40
# Stills from a different grade score 0.4-0.8 on the pixel feature even at the right frame, but
# SIFT keypoints (on CLAHE greyscale) still line up: right frames give 20-500 RANSAC inliers,
# wrong ones mostly under 12, but a featureless frame (sky, water) can reach 25. A clip whose
# centre frame reaches SIFT_MIN_INLIERS is kept; a frame found in the film needs SIFT_FOUND_MIN.
SIFT_MIN_INLIERS = 30
SIFT_FOUND_MIN = 40
SIFT_WIDTH = 480
SIFT_FEATURES = 1500
# Per still, how many of its best 30s windows (pixel match) SIFT checks, and how far around each.
SIFT_CANDIDATES = 12
SIFT_SPAN = 1.0
# Stills per sift_search machine (each downloads the film).
SIFT_CHUNK = 40

with image.imports():
    import json
    import os
    import subprocess
    import tempfile
    import time

    import boto3
    import cv2
    import numpy as np
    import requests
    from botocore.client import Config
    from boto3.s3.transfer import TransferConfig

    def connect_r2():
        return boto3.client(
            "s3",
            endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
            aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
            config=Config(signature_version="s3v4", max_pool_connections=50),
        )

    def key_exists(r2, key):
        try:
            r2.head_object(Bucket=BUCKET_NAME, Key=key)
            return True
        except r2.exceptions.ClientError:
            return False

    def content_box(grey):
        """(y0, y1, x0, x1) inside the black borders of a greyscale image, or None if it has none."""
        rows = np.where(np.percentile(grey, 98, axis=1) > BORDER_LEVEL)[0]
        cols = np.where(np.percentile(grey, 98, axis=0) > BORDER_LEVEL)[0]
        if not len(rows) or not len(cols):
            return None
        y0, y1, x0, x1 = int(rows[0]), int(rows[-1]) + 1, int(cols[0]), int(cols[-1]) + 1
        h, w = grey.shape
        if (y1 - y0) * (x1 - x0) < 0.4 * h * w or (y1 - y0 > 0.98 * h and x1 - x0 > 0.98 * w):
            return None
        return y0, y1, x0, x1

    def plain_feature(img):
        g = cv2.cvtColor(cv2.resize(img, (96, 40), interpolation=cv2.INTER_AREA), cv2.COLOR_BGR2GRAY)
        g = g.astype(np.float32).ravel()
        g -= g.mean()
        n = np.linalg.norm(g)
        return g / n if n else g

    def feature(img):
        """The image's feature, then the same with its black borders cropped (FEATURE_SIZE each)."""
        small = cv2.cvtColor(cv2.resize(img, (192, 108), interpolation=cv2.INTER_AREA), cv2.COLOR_BGR2GRAY)
        box = content_box(small)
        plain = plain_feature(img)
        if not box:
            return np.concatenate([plain, plain])
        h, w = img.shape[:2]
        y0, y1, x0, x1 = box
        return np.concatenate([plain, plain_feature(img[y0 * h // 108:y1 * h // 108, x0 * w // 192:x1 * w // 192])])

    def match(a, b):
        """Similarity of features a (last axis) and b (first axis): the better of uncropped and cropped."""
        return np.maximum(a[..., :FEATURE_SIZE] @ b[:FEATURE_SIZE], a[..., FEATURE_SIZE:] @ b[FEATURE_SIZE:])

    def still_feature(rid):
        img = still_image(rid)
        return feature(img) if img is not None else None

    def still_image(rid):
        auth = (os.environ["MOVIE_USERNAME"], os.environ["MOVIE_PASSWORD"]) if os.environ.get("MOVIE_USERNAME") else None
        for url in STILL_URLS:
            for ext in STILL_EXTS:
                for attempt in range(3):
                    try:
                        r = requests.get(url.format(rid=rid, ext=ext), headers=STILL_HEADERS, timeout=60,
                                         auth=auth if ":8889" in url else None)
                        if r.status_code == 200:
                            img = cv2.imdecode(np.frombuffer(r.content, np.uint8), cv2.IMREAD_COLOR)
                            if img is not None:
                                return img
                            break
                        elif r.status_code in (401, 403, 404):
                            break
                    except requests.RequestException:
                        pass
                    time.sleep(2 * (attempt + 1))
        return None

    def video_features(path):
        cap = cv2.VideoCapture(path)
        fps = cap.get(cv2.CAP_PROP_FPS) or 24000 / 1001
        frames = []
        while True:
            ok, f = cap.read()
            if not ok:
                break
            frames.append(feature(f))
        cap.release()
        return (np.stack(frames) if frames else None), fps

    def best_in_clip(still, path, expected=CLIP_CENTRE):
        """Best-matching time in a clip, its score, and the score at the expected time."""
        F, fps = video_features(path)
        if F is None:
            return None
        sc = match(F, still)
        i = int(np.argmax(sc))
        c = min(len(sc) - 1, int(round(expected * fps)))
        return dict(best_t=i / fps, best=float(sc[i]), centre=float(sc[max(0, c - 1):c + 2].max()),
                    expected_t=expected)

    def sift_prep(img):
        g = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY) if img.ndim == 3 else img
        box = content_box(cv2.resize(g, (192, 108), interpolation=cv2.INTER_AREA))
        if box:
            h, w = g.shape
            y0, y1, x0, x1 = box
            g = g[y0 * h // 108:y1 * h // 108, x0 * w // 192:x1 * w // 192]
        g = cv2.resize(g, (SIFT_WIDTH, max(8, round(g.shape[0] * SIFT_WIDTH / g.shape[1]))),
                       interpolation=cv2.INTER_AREA)
        return cv2.createCLAHE(2.0, (8, 8)).apply(g)

    def sift_keys(img):
        return cv2.SIFT_create(SIFT_FEATURES).detectAndCompute(sift_prep(img), None)

    def sift_inliers(keys, img):
        """RANSAC homography inliers between the still's keypoints and a frame's."""
        kp, des = keys
        if des is None or len(kp) < 8:
            return 0
        kp2, des2 = cv2.SIFT_create(SIFT_FEATURES).detectAndCompute(sift_prep(img), None)
        if des2 is None or len(kp2) < 8:
            return 0
        good = [p[0] for p in cv2.BFMatcher().knnMatch(des, des2, k=2)
                if len(p) == 2 and p[0].distance < 0.75 * p[1].distance]
        if len(good) < 8:
            return 0
        _, mask = cv2.findHomography(np.float32([kp[g.queryIdx].pt for g in good]),
                                     np.float32([kp2[g.trainIdx].pt for g in good]), cv2.RANSAC, 5.0)
        return int(mask.sum()) if mask is not None else 0

    def sift_best(keys, path, t0, t1, step=2):
        """Most SIFT inliers (count, time) among every step-th frame of path in [t0, t1]."""
        cap = cv2.VideoCapture(path)
        cap.set(cv2.CAP_PROP_POS_MSEC, max(0.0, t0) * 1000)
        best, n = (0, None), 0
        while True:
            ok, f = cap.read()
            if not ok:
                break
            t = cap.get(cv2.CAP_PROP_POS_MSEC) / 1000
            if t > t1:
                break
            n += 1
            if t < t0 or n % step:
                continue
            k = sift_inliers(keys, f)
            if k > best[0]:
                best = (k, t)
        cap.release()
        return best

    def sift_at_centre(keys, path, expected=CLIP_CENTRE):
        """SIFT inliers near the expected time, and the clip's best, for a clip that scores weakly."""
        best, best_t = sift_best(keys, path, 0.0, CLIP_SECONDS + 1, step=3)
        centre, _ = sift_best(keys, path, expected - CENTRE_TOLERANCE, expected + CENTRE_TOLERANCE, step=1)
        return dict(sift_inliers=centre, sift_best=best, sift_best_t=best_t,
                    sift_ok=centre >= SIFT_MIN_INLIERS and centre >= 0.5 * best)

    def at_centre(m):
        return m is not None and (
            abs(m["best_t"] - m.get("expected_t", CLIP_CENTRE)) <= CENTRE_TOLERANCE
            or m["centre"] >= m["best"] - CENTRE_SLACK
        )

    def fetch_window(movie_id, centre, tag, path):
        url = f"{MOVIE_SERVER}/extract-clip"
        params = dict(file_id=f"RELOC_{tag}_{centre:.3f}", movie_id=movie_id, timestamp=f"{centre:.3f}")
        for attempt in range(4):
            try:
                with requests.get(url, params=params, timeout=600, stream=True) as r:
                    if r.status_code == 200:
                        with open(path, "wb") as fh:
                            for chunk in r.iter_content(1 << 20):
                                fh.write(chunk)
                        if os.path.getsize(path) > 0:
                            return True
            except requests.RequestException:
                pass
            time.sleep(10 * (attempt + 1))
        return False

    def download_film(movie_id, path):
        """From the R2 copy at movies/{id}/{id}.mp4 if there is one, else from :8889."""
        r2 = connect_r2()
        try:
            r2.download_file(FILM_BUCKET, f"{movie_id}/{movie_id}.mp4", path,
                             Config=TransferConfig(multipart_chunksize=64 << 20, max_concurrency=16))
            if os.path.getsize(path) > 0:
                return True
        except Exception:
            pass
        auth = (os.environ["MOVIE_USERNAME"], os.environ["MOVIE_PASSWORD"])
        for attempt in range(4):
            try:
                with requests.get(MOVIE_FILE_URL.format(movie_id=movie_id), auth=auth, stream=True, timeout=600) as r:
                    if r.status_code == 200:
                        with open(path, "wb") as fh:
                            for chunk in r.iter_content(8 << 20):
                                fh.write(chunk)
                        if os.path.getsize(path) > 0:
                            return True
            except requests.RequestException:
                pass
            time.sleep(30 * (attempt + 1))
        return False

    def score_film_span(path, S, first_window, last_window):
        """Best (score, time) per still in each WINDOW_SECONDS window of [first_window, last_window)."""
        cap = cv2.VideoCapture(path)
        cap.set(cv2.CAP_PROP_POS_MSEC, first_window * WINDOW_SECONDS * 1000)
        out = {}
        while True:
            ok, f = cap.read()
            if not ok:
                break
            t = cap.get(cv2.CAP_PROP_POS_MSEC) / 1000
            w = int(t // WINDOW_SECONDS)
            if w >= last_window:
                break
            if w < first_window:
                continue
            sc = match(S, feature(f))
            cur = out.get(w)
            if cur is None:
                out[w] = [sc.copy(), np.full(len(sc), t)]
            else:
                better = sc > cur[0]
                cur[0][better] = sc[better]
                cur[1][better] = t
        cap.release()
        return out

    def recut_from(movie_id, rid, img, src, found_t, apply, backup_prefix, min_score, out, src_offset=0.0):
        """Cut the 9s clip centred on found_t from src (which starts at src_offset), verify, upload.
        A min_score of -1 (a still found by SIFT) is verified with SIFT instead of the pixel match; -2 (CLIP) is not verified."""
        start = max(0.0, found_t - CLIP_CENTRE - src_offset)
        subprocess.run([
            "ffmpeg", "-y", "-v", "error", "-ss", f"{start:.3f}", "-i", src, "-t", f"{CLIP_SECONDS:g}",
            "-map", "0:v:0", "-map", "0:a:0?", "-c:v", "libx264", "-profile:v", "main", "-pix_fmt", "yuv420p",
            "-crf", "18", "-preset", "medium", "-c:a", "aac", "-b:a", "128k", "-movflags", "+faststart", out,
        ], check=True)
        # A still in the film's first 4.5s sits before the centre of its clip.
        expected = found_t - src_offset - start
        m = best_in_clip(feature(img), out, expected=expected)
        if m is not None and min_score <= -2:
            pass
        elif m is not None and min_score < 0:
            m.update(sift_at_centre(sift_keys(img), out, expected))
            if not m["sift_ok"]:
                return dict(rid=rid, status="failed", reason="verify_failed", **m)
        elif m is None or m["best"] < min_score or not at_centre(m):
            return dict(rid=rid, status="failed", reason="verify_failed", **(m or {}))
        if apply:
            r2 = connect_r2()
            for suffix in [""] + PREVIEW_SUFFIXES:
                key = f"{SOURCE_PREFIX}/{movie_id}/{rid}{suffix}.mp4"
                backup = f"{backup_prefix}/{movie_id}/{rid}{suffix}.mp4"
                # A preempted run is restarted from scratch; never replace the original backup with a recut.
                if key_exists(r2, key) and not key_exists(r2, backup):
                    r2.copy_object(Bucket=BUCKET_NAME, Key=backup,
                                   CopySource={"Bucket": BUCKET_NAME, "Key": key})
            r2.upload_file(out, BUCKET_NAME, f"{SOURCE_PREFIX}/{movie_id}/{rid}.mp4",
                           ExtraArgs={"ContentType": "video/mp4"})
            for suffix in PREVIEW_SUFFIXES:
                r2.delete_object(Bucket=BUCKET_NAME, Key=f"{SOURCE_PREFIX}/{movie_id}/{rid}{suffix}.mp4")
        return dict(rid=rid, status="uploaded" if apply else "verified", **m)

    def set_progress(job_tag, **kw):
        cur = progress.get(job_tag, {})
        cur.update(kw)
        cur["updated"] = time.time()
        progress[job_tag] = cur


def fit_drift(points):
    """Fit found_time = a * history_time + b to (history_time, found_time) pairs, ignoring
    stills from other bad batches. Returns (a, b, inliers) or None."""
    if len(points) < DRIFT_MIN_POINTS:
        return None
    h, f = np.array(points, dtype=float).T
    ok = h > 0
    ratio = np.median(f[ok] / h[ok]) if ok.any() else 1.0
    keep = np.abs(f - ratio * h) < max(30.0, 0.01 * h.max())
    for _ in range(5):
        if keep.sum() < DRIFT_MIN_POINTS:
            return None
        a, b = np.polyfit(h[keep], f[keep], 1)
        keep = np.abs(f - (a * h + b)) < 2 * DRIFT_TOLERANCE
    if keep.sum() < DRIFT_MIN_POINTS:
        return None
    return float(a), float(b), int(keep.sum())


def history_lines(hist, best, fps):
    """Lines mapping a history value to film time: [(divisor, a, b, slack)]. The movie-wide drift
    fit comes first (no slack); then, per unit (frames, ms), a fit from that unit's confident
    matches near found = history time, or that identity when too few fit."""
    confident = [(hist[r], best[r][1]) for r in best
                 if hist.get(r) is not None and best[r][1] is not None and best[r][0] >= MATCH_MIN]
    lines = []
    drift = fit_drift([(h / fps, f) for h, f in confident])
    if drift:
        lines.append((fps, drift[0], drift[1], None))
    for div in (fps, 1000.0):
        pts = [(h / div, f) for h, f in confident if h > 0 and 0.9 <= f / (h / div) <= 1.1]
        fit = fit_drift(pts)
        a, b = (fit[0], fit[1]) if fit else (1.0, 0.0)
        lines.append((div, a, b, UNIT_MATCH_SLACK))
    return lines


@app.function(image=image, secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("movie-server")], timeout=600, max_containers=100)
def check_clip(movie_id: int, rid: str) -> dict:
    img = still_image(rid)
    if img is None:
        return dict(rid=rid, status="no_still")
    still = feature(img)
    r2 = connect_r2()
    with tempfile.TemporaryDirectory() as d:
        path = f"{d}/{rid}.mp4"
        try:
            r2.download_file(BUCKET_NAME, f"{SOURCE_PREFIX}/{movie_id}/{rid}.mp4", path)
        except Exception:
            return dict(rid=rid, status="flagged", reason="no_clip")
        m = best_in_clip(still, path)
        if m is not None and m["best"] < MATCH_MIN:
            m.update(sift_at_centre(sift_keys(img), path))
    if m is None:
        return dict(rid=rid, status="flagged", reason="unreadable_clip")
    if m["best"] < MATCH_MIN:
        if m["sift_ok"]:
            return dict(rid=rid, status="ok", reason=None, **m)
        return dict(rid=rid, status="flagged", reason="weak_match", **m)
    return dict(rid=rid, status="ok" if at_centre(m) else "flagged", reason=None if at_centre(m) else "off_centre", **m)


@app.function(image=image, timeout=1800, max_containers=MOVIE_SERVER_PARALLEL, retries=1)
def match_window(movie_id: int, centre: float, tag: str, stills: bytes, count: int) -> dict:
    S = np.frombuffer(stills, dtype=np.float16).astype(np.float32).reshape(count, -1)
    with tempfile.TemporaryDirectory() as d:
        path = f"{d}/w.mp4"
        if not fetch_window(movie_id, centre, tag, path):
            return dict(centre=centre, error="download_failed")
        F, fps = video_features(path)
    if F is None:
        return dict(centre=centre, error="unreadable_window")
    sc = match(S, F.T)
    idx = sc.argmax(axis=1)
    base = max(0.0, centre - WINDOW_SECONDS / 2)
    return dict(centre=centre, best=[(float(sc[j, i]), base + i / fps) for j, i in enumerate(idx)])


@app.function(image=image, secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("movie-server")], timeout=1800, max_containers=MOVIE_SERVER_PARALLEL)
def recut(movie_id: int, rid: str, found_t: float, tag: str, apply: bool, backup_prefix: str,
          min_score: float = MATCH_MIN) -> dict:
    still = still_image(rid)
    centre = max(WINDOW_SECONDS / 2, found_t)
    base = centre - WINDOW_SECONDS / 2
    with tempfile.TemporaryDirectory() as d:
        win = f"{d}/w.mp4"
        if not fetch_window(movie_id, centre, tag, win):
            return dict(rid=rid, status="failed", reason="download_failed")
        return recut_from(movie_id, rid, still, win, found_t, apply, backup_prefix, min_score,
                          f"{d}/{rid}.mp4", src_offset=base)


@app.function(image=image, secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("movie-server")],
              cpu=FILM_DECODE_PROCS,
              memory=16384, timeout=4 * 3600)
def search_film(movie_id: int, stills: bytes, count: int, duration: float, job_tag: str) -> list:
    """Downloads the whole film once (R2 copy, else :8889) and returns, per still, its best (score, time) in every window."""
    from concurrent.futures import ProcessPoolExecutor
    S = np.frombuffer(stills, dtype=np.float16).astype(np.float32).reshape(count, -1)
    with tempfile.TemporaryDirectory() as d:
        path = f"{d}/film.mp4"
        set_progress(job_tag, phase="downloading film")
        if not download_film(movie_id, path):
            raise RuntimeError(f"Could not download movie {movie_id} from R2 or :8889.")
        # The R2 copy can be a longer cut than the :8888 film the duration came from.
        probe = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", path],
                               capture_output=True, text=True, timeout=300)
        try:
            duration = max(duration, float(probe.stdout.strip()))
        except ValueError:
            pass
        n_windows = int(np.ceil(duration / WINDOW_SECONDS))
        set_progress(job_tag, phase="searching film", windows=n_windows, windows_done=0)
        step = int(np.ceil(n_windows / FILM_DECODE_PROCS))
        spans = [(a, min(n_windows, a + step)) for a in range(0, n_windows, step)]
        per_window = {}
        with ProcessPoolExecutor(len(spans)) as pool:
            futures = [pool.submit(score_film_span, path, S, a, b) for a, b in spans]
            for f in futures:
                per_window.update(f.result())
                set_progress(job_tag, windows_done=len(per_window))
    return [[(float(per_window[w][0][j]), float(per_window[w][1][j])) for w in sorted(per_window)]
            for j in range(count)]


def sift_search_one(path, rid, candidates):
    img = still_image(rid)
    if img is None:
        return rid, []
    keys = sift_keys(img)
    found = [sift_best(keys, path, c - SIFT_SPAN, c + SIFT_SPAN) for c in candidates]
    return rid, sorted((k for k in found if k[1] is not None), reverse=True)


@app.function(image=image, secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("movie-server")],
              cpu=FILM_DECODE_PROCS, memory=16384, timeout=4 * 3600)
def sift_search(movie_id: int, items: list, job_tag: str) -> dict:
    """items: [(rid, [candidate times])]. Returns {rid: [(inliers, time)]}, the best SIFT match near each candidate, best first."""
    from concurrent.futures import ProcessPoolExecutor
    with tempfile.TemporaryDirectory() as d:
        path = f"{d}/film.mp4"
        if not download_film(movie_id, path):
            raise RuntimeError(f"Could not download movie {movie_id} from R2 or :8889.")
        out = {}
        with ProcessPoolExecutor(FILM_DECODE_PROCS) as pool:
            for rid, matches in pool.map(sift_search_one, [path] * len(items), *zip(*items)):
                out[rid] = matches
                set_progress(job_tag, sift_checked=len(out))
    return out


@app.function(image=clip_image, gpu="A10G", cpu=8, memory=16384, timeout=2 * 3600,
              secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("movie-server")])
def clip_candidates(movie_id: int, rids: list) -> dict:
    """Per still: "top", [(time, CLIP score)] for its SIFT_CANDIDATES best distinct moments in the
    film, and "scores", its CLIP score at every sampled moment (float16, CLIP_RATE per second)."""
    import open_clip
    import torch
    from PIL import Image
    model, _, pre = open_clip.create_model_and_transforms("ViT-B-32", pretrained="laion2b_s34b_b79k")
    model = model.cuda().eval().half()

    def embed(imgs):
        x = torch.stack([pre(Image.fromarray(cv2.cvtColor(i, cv2.COLOR_BGR2RGB))) for i in imgs]).cuda().half()
        with torch.no_grad():
            return torch.nn.functional.normalize(model.encode_image(x).float(), dim=-1).cpu().numpy()

    stills = {rid: still_image(rid) for rid in rids}
    rids = [r for r in rids if stills[r] is not None]
    if not rids:
        return {}
    w, h = 320, 180
    frames = []
    with tempfile.TemporaryDirectory() as d:
        path = f"{d}/film.mp4"
        if not download_film(movie_id, path):
            raise RuntimeError(f"Could not download movie {movie_id} from R2 or :8889.")
        p = subprocess.Popen(["ffmpeg", "-v", "error", "-i", path, "-vf", f"fps={CLIP_RATE},scale={w}:{h}",
                              "-f", "rawvideo", "-pix_fmt", "bgr24", "-"], stdout=subprocess.PIPE)
        batch = []
        while True:
            b = p.stdout.read(w * h * 3)
            if len(b) < w * h * 3:
                break
            batch.append(np.frombuffer(b, np.uint8).reshape(h, w, 3))
            if len(batch) == 256:
                frames.append(embed(batch))
                batch = []
        if batch:
            frames.append(embed(batch))
        p.wait()
    if not frames:
        return {}
    scores = embed([stills[r] for r in rids]) @ np.concatenate(frames).T
    out = {}
    for j, rid in enumerate(rids):
        picks = []
        for i in np.argsort(-scores[j]):
            if all(abs(int(i) - c) > 2 * CLIP_RATE for c in picks):
                picks.append(int(i))
            if len(picks) == SIFT_CANDIDATES:
                break
        out[rid] = dict(top=[(c / CLIP_RATE, float(scores[j, c])) for c in picks],
                        scores=scores[j].astype(np.float16))
    return out


@app.function(image=image, secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("movie-server")], timeout=600)
def probe_film(movie_id: int) -> dict:
    """Duration and fps of the R2 copy at movies/{id}/{id}.mp4, read with ffprobe over a signed URL."""
    url = connect_r2().generate_presigned_url("get_object", Params={"Bucket": FILM_BUCKET, "Key": f"{movie_id}/{movie_id}.mp4"},
                                              ExpiresIn=3600)
    out = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
                          "stream=avg_frame_rate,r_frame_rate:format=duration", "-of", "json", url],
                         capture_output=True, text=True, timeout=300)
    if out.returncode != 0:
        raise RuntimeError(f"Movie {movie_id} isn't on :8888 and its R2 copy couldn't be probed: "
                           f"{out.stderr.replace(url, '<film url>')[:300]}")
    j = json.loads(out.stdout)
    st = j["streams"][0]
    rate = st.get("avg_frame_rate") if st.get("avg_frame_rate") not in (None, "0/0") else st["r_frame_rate"]
    num, den = (float(x) for x in rate.split("/"))
    return dict(duration=float(j["format"]["duration"]), fps=num / den)


@app.function(image=image, secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("movie-server")],
              cpu=FILM_DECODE_PROCS, memory=16384, timeout=4 * 3600)
def recut_film(movie_id: int, items: list, job_tag: str, apply: bool, backup_prefix: str) -> list:
    """items: [(rid, found_t, min_score)]. Recuts every clip from one download of the whole film."""
    from concurrent.futures import ThreadPoolExecutor
    with tempfile.TemporaryDirectory() as d:
        path = f"{d}/film.mp4"
        if not download_film(movie_id, path):
            raise RuntimeError(f"Could not download movie {movie_id} from R2 or :8889.")

        def one(item):
            rid, found_t, min_score = item
            try:
                return recut_from(movie_id, rid, still_image(rid), path, found_t, apply, backup_prefix,
                                  min_score, f"{d}/{rid}.mp4")
            except Exception as ex:
                return dict(rid=rid, status="failed", reason=f"recut_error: {ex}"[:300])

        results = []
        with ThreadPoolExecutor(FILM_DECODE_PROCS) as pool:
            for r in pool.map(one, items):
                results.append(r)
                set_progress(job_tag, recut=len(results))
    return results


# Preemption restarts the whole run from the start (an hour's film search), so keep it on one instance.
@app.function(image=image, secrets=[modal.Secret.from_name("movie-server")], timeout=24 * 3600, nonpreemptible=True)
def relocate_movie(movie_id: int, images: list, fps: float, apply: bool, job_tag: str,
                   recut_all: bool = False) -> dict:
    """images: [{"rid": str, "frame": int | None}]. Returns one entry per image."""
    set_progress(job_tag, phase="checking", images=len(images), checked=0)
    report = {}
    for n, r in enumerate(check_clip.map([movie_id] * len(images), [i["rid"] for i in images],
                                         order_outputs=False, return_exceptions=True)):
        if isinstance(r, Exception):
            continue
        report[r["rid"]] = r
        if n % 25 == 0:
            set_progress(job_tag, checked=n + 1)
    for i in images:
        e = report.setdefault(i["rid"], dict(rid=i["rid"], status="failed", reason="check_failed"))
        e["history_frame"] = i.get("frame")
    if images and all(e["status"] == "no_still" for e in report.values()):
        raise RuntimeError("No still could be downloaded for any image; is crunch reachable?")
    for e in report.values():
        e["flagged"] = e["status"] == "flagged"
    flagged = [rid for rid, e in report.items() if e["flagged"]]
    # With recut_all, clips that already match are recut too.
    targets = [rid for rid, e in report.items() if e["flagged"] or (recut_all and e["status"] == "ok")]
    report_meta = {}
    # With the :8889 login the film is downloaded whole; otherwise it's pulled through :8888 in windows.
    whole_film = bool(os.environ.get("MOVIE_USERNAME"))
    report_meta["source"] = "whole_film" if whole_film else "windows"
    set_progress(job_tag, checked=len(images), flagged=len(flagged), targets=len(targets))

    if targets:
        for attempt in range(4):
            try:
                info = requests.get(f"{MOVIE_SERVER}/video-info", params=dict(movie_id=movie_id), timeout=300).json()
                break
            except requests.RequestException:
                if attempt == 3:
                    raise
                time.sleep(60 * (attempt + 1))
        # Films uploaded straight to R2 aren't on :8888, so probe the R2 copy instead.
        if "duration" not in info:
            info = probe_film.remote(movie_id)
        duration = float(info["duration"])
        if not fps:
            fps = float(info["fps"])
            report_meta["fps_source"] = "film"
        feats = {rid: still_feature(rid) for rid in targets}
        rids = [rid for rid in targets if feats[rid] is not None]
        S = np.stack([feats[r] for r in rids]).astype(np.float16).tobytes()
        centres = [WINDOW_SECONDS / 2 + WINDOW_SECONDS * k for k in range(int(np.ceil(duration / WINDOW_SECONDS)))]
        best = {rid: (-1.0, None) for rid in rids}
        window_best = {rid: [] for rid in rids}
        failed_centres = []
        todo = [] if whole_film else centres
        if whole_film:
            for rid, wins in zip(rids, search_film.remote(movie_id, S, len(rids), duration, job_tag)):
                window_best[rid] = wins
                if wins:
                    best[rid] = max(wins)
        else:
            set_progress(job_tag, phase="searching film", windows=len(centres), windows_done=0)
        for round_no in range(3 if todo else 0):
            done_before = len(centres) - len(todo)
            failed_centres = []
            for n, (c, w) in enumerate(zip(todo, match_window.map([movie_id] * len(todo), todo, [f"{job_tag}r{round_no}"] * len(todo),
                                                                    [S] * len(todo), [len(rids)] * len(todo),
                                                                    order_outputs=True, return_exceptions=True))):
                if isinstance(w, Exception) or "error" in w:
                    failed_centres.append(c)
                else:
                    for rid, (s, t) in zip(rids, w["best"]):
                        window_best[rid].append((s, t))
                        if s > best[rid][0]:
                            best[rid] = (s, t)
                set_progress(job_tag, windows_done=done_before + n + 1 - len(failed_centres),
                             windows_failed=len(failed_centres), retry_round=round_no)
            if not failed_centres:
                break
            todo = failed_centres
        missing = len(failed_centres)
        report_meta["windows_failed"] = [round(c, 3) for c in failed_centres]

        hist_frame = {i["rid"]: i.get("frame") for i in images}
        lines = history_lines(hist_frame, {r: best[r] for r in rids}, fps)
        if lines[0][3] is None:
            report_meta["drift_fit"] = dict(a=round(lines[0][1], 6), b=round(lines[0][2], 3))
        report_meta["history_lines"] = [dict(divisor=round(d, 3), a=round(a, 6), b=round(b, 3), slack=sl)
                                        for d, a, b, sl in lines]
        found, min_scores, picked = [], {}, {}
        for rid in targets:
            e = report[rid]
            s, t = best.get(rid, (-1.0, None))
            min_scores[rid] = MATCH_MIN
            # A centred clip flagged only for a weak score is replaced only by a clearly better frame.
            weak = e.get("reason") == "weak_match"
            if weak:
                min_scores[rid] = max(MATCH_MIN, (e.get("best") or 0.0) + WEAK_MATCH_GAIN)
            if not weak and (t is None or s < MATCH_MIN) and hist_frame.get(rid) is not None:
                near = [(ws, wt) for d, a, b, slack in lines
                        for ws, wt in window_best.get(rid, [])
                        if abs(wt - (a * hist_frame[rid] / d + b)) <= DRIFT_TOLERANCE and ws >= DRIFT_MATCH_MIN
                        and (slack is None or ws >= s - slack)]
                if near:
                    s, t = max(near)
                    e["found_via"] = "drift_fit"
                    min_scores[rid] = DRIFT_MATCH_MIN
            picked[rid] = (s, t)

        # Flagged stills the pixel match can't place: try SIFT at their best windows and history times.
        sift_todo = []
        for rid in targets:
            s, t = picked[rid]
            if (whole_film and duration >= SIFT_FILM_MIN and report[rid]["flagged"] and rid in window_best
                    and (t is None or s < min_scores[rid])):
                cands = [wt for _, wt in sorted(window_best[rid], reverse=True)[:SIFT_CANDIDATES]]
                if hist_frame.get(rid) is not None:
                    cands += [a * hist_frame[rid] / d + b for d, a, b, _ in lines]
                sift_todo.append((rid, [c for c in cands if c is not None and 0 <= c <= duration + 60]))
        sift_found, clip_found = {}, {}
        if sift_todo:
            set_progress(job_tag, phase="clip search", sift_total=len(sift_todo), sift_checked=0)
            try:
                clip_found = clip_candidates.remote(movie_id, [rid for rid, _ in sift_todo])
            except Exception as ex:
                report_meta["clip_error"] = str(ex)[:300]
            sift_todo = [(rid, cands + [t for t, _ in clip_found[rid]["top"]]) for rid, cands in sift_todo
                         if rid in clip_found]
            set_progress(job_tag, phase="sift search")
            chunks = [sift_todo[i:i + SIFT_CHUNK] for i in range(0, len(sift_todo), SIFT_CHUNK)]
            for part in sift_search.map([movie_id] * len(chunks), chunks, [job_tag] * len(chunks)):
                sift_found.update(part)
            report_meta["sift_searched"] = len(sift_todo)

        for rid in targets:
            e = report[rid]
            s, t = picked[rid]
            k, kt, clip_at = 0, None, None
            for mk, mt in sift_found.get(rid, []):
                if mk < SIFT_FOUND_MIN or rid not in clip_found:
                    break
                sc = clip_found[rid]["scores"]
                i = int(round(mt * CLIP_RATE))
                c = float(sc[max(0, i - CLIP_RATE):i + CLIP_RATE + 1].max()) if 0 <= i < len(sc) + CLIP_RATE else None
                if c is not None and c > (e.get("sift_found_clip") or -1.0):
                    e["sift_found_clip"] = c
                if c is not None and c >= CLIP_CONFIRM_MIN:
                    k, kt, clip_at = mk, mt, c
                    break
            if (t is None or s < min_scores[rid]) and kt is not None:
                s, t = None, kt
                e["found_via"] = "sift"
                e["sift_found_inliers"] = k
                min_scores[rid] = -1.0
            top = clip_found[rid]["top"] if clip_found.get(rid) else []
            if (e["flagged"] and top and top[0][1] >= CLIP_RECUT_MIN
                    and (t is None or (min_scores[rid] >= 0 and s < min_scores[rid]))):
                s, t = None, top[0][0]
                e["found_via"] = "clip"
                e["clip_time"], e["clip_score"] = top[0]
                min_scores[rid] = -2.0
            e["found_score"] = s if t is not None else None
            if t is None or (min_scores[rid] >= 0 and s < min_scores[rid]):
                if clip_found.get(rid) and clip_found[rid]["top"]:
                    e["clip_time"], e["clip_score"] = clip_found[rid]["top"][0]
                    e["clip_review"] = e["clip_score"] >= CLIP_REVIEW_MIN
                if e["flagged"]:
                    e["status"] = "not_found"
                else:
                    e["reason"] = "kept: not found in film"
                continue
            e["found_time"] = round(t, 3)
            e["found_frame"] = int(round(t * fps))
            found.append(rid)

        set_progress(job_tag, phase="recutting" if apply else "verifying", recut=0, recut_total=len(found))
        backup_prefix = f"{SOURCE_PREFIX}_backup_{time.strftime('%Y%m%d')}"
        if whole_film:
            items = [(r, report[r]["found_time"], min_scores[r]) for r in found]
            chunks = [items[i:i + RECUT_CHUNK] for i in range(0, len(items), RECUT_CHUNK)]
            parts = recut_film.starmap([(movie_id, c, job_tag, apply, backup_prefix) for c in chunks],
                                       return_exceptions=True)
            recuts = []
            for c, part in zip(chunks, parts):
                if isinstance(part, Exception):
                    part = [dict(rid=rid, status="failed", reason=f"recut_error: {part}"[:300]) for rid, _, _ in c]
                recuts.extend(part)
        else:
            recuts = recut.map([movie_id] * len(found), found, [report[r]["found_time"] for r in found],
                               [job_tag] * len(found), [apply] * len(found), [backup_prefix] * len(found),
                               [min_scores[r] for r in found], order_outputs=False, return_exceptions=True)
        for n, r in enumerate(recuts):
            if isinstance(r, Exception):
                continue
            e = report[r["rid"]]
            e["recut_score"] = r.get("best")
            if r["status"] in ("uploaded", "verified"):
                e["status"] = "relocated"
            elif e["flagged"]:
                e.update(status="failed", reason=r.get("reason"))
            else:
                e["reason"] = f"kept: {r.get('reason')}"
            set_progress(job_tag, recut=n + 1)
        for rid in found:
            e = report[rid]
            if e["status"] == "flagged":
                e.update(status="failed", reason="recut_failed")
            elif e["status"] == "ok" and not e.get("reason"):
                e["reason"] = "kept: recut_failed"
        if apply:
            report_meta["backup_prefix"] = f"{backup_prefix}/{movie_id}/"

    set_progress(job_tag, phase="done")
    return dict(movie_id=movie_id, apply=apply, recut_all=recut_all, fps=fps, **report_meta,
                images=list(report.values()))


@app.function(image=image, timeout=300)
@modal.fastapi_endpoint(method="POST", label="clip-relocate-start", docs=True)
def start(body: dict):
    job_tag = str(body["job_tag"])
    progress[job_tag] = dict(phase="queued")
    call = relocate_movie.spawn(int(body["movie_id"]), body["images"], float(body.get("fps") or 0),
                                bool(body.get("apply", False)), job_tag, bool(body.get("recut_all", False)))
    return dict(call_id=call.object_id)


@app.function(image=image, timeout=300)
@modal.fastapi_endpoint(method="GET", label="clip-relocate-result", docs=True)
def result(call_id: str, job_tag: str = ""):
    call = modal.FunctionCall.from_id(call_id)
    try:
        return dict(status="done", result=call.get(timeout=0))
    except (TimeoutError, modal.exception.TimeoutError):
        return dict(status="running", progress=progress.get(job_tag, {}))
    except Exception as ex:
        return dict(status="failed", error=f"{type(ex).__name__}: {ex}"[:2000])
