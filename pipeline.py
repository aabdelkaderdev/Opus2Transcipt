#!/usr/bin/env python3
"""
pipeline.py - local, resumable opus -> YouTube auto-transcript -> clean .txt

Uses your existing helper scripts (opus2webm.sh, srt2txt.sh), the YouTube
Data API v3 (OAuth, no password handling) and a SQLite job queue so an
abrupt termination resumes where it left off.

  ./pipeline.py file.opus | folder/ [more paths...]   # enqueue + run
  ./pipeline.py --resume                              # just continue the queue
  ./pipeline.py --status                              # queue, quota, recent events
  ./pipeline.py --clear [--yes] [--keep-youtube-videos]  # drop all pending jobs

Output: <name>.srt and <name>.txt are written next to each source file.

Everything operational lives in ~/.opus2txt/ :
  queue.db                      job queue + `events` audit trail + `quota_log`
  token.json, client_secret.json
  *.webm                        temporary converted files
  logs/pipeline.log             full DEBUG log of everything (rotating, 10 x 10 MB)
  logs/errors.log               WARNING and above only (rotating)
  logs/jobs/<tag>.log           complete history of one job
  logs/commands/<tag>-<step>.log  raw stdout/stderr of ffmpeg / srt2txt runs
"""
import argparse
import hashlib
import importlib.metadata
import json
import logging
import os
import platform
import re
import shlex
import signal
import sqlite3
import subprocess
import sys
import time
import datetime as dt
from logging.handlers import RotatingFileHandler
from pathlib import Path
from zoneinfo import ZoneInfo

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload

SCOPES = [
    "https://www.googleapis.com/auth/youtube.upload",
    "https://www.googleapis.com/auth/youtube.force-ssl",
]
# State order = pipeline order. Later states are processed first so that
# finishing jobs are never starved by new uploads (quota is scarce).
STATES = ["NEW", "CONVERTED", "UPLOADED", "SRT_SAVED", "DONE"]
MAX_TRIES = 6
DAILY_QUOTA = 10_000
QUOTA_COST = {  # YouTube Data API v3 unit costs
    "channels.list": 1, "playlistItems.list": 1, "videos.insert": 1600,
    "captions.list": 50, "captions.download": 200, "videos.delete": 50,
}
PACIFIC = ZoneInfo("America/Los_Angeles")
FFMPEG_PROGRESS = re.compile(r"^\s*(frame|size)=")

LOG_FORMAT = "%(asctime)s.%(msecs)03d %(levelname)-8s %(name)s %(funcName)s:%(lineno)d | %(message)s"
log = logging.getLogger("pipeline")


class QuotaExceeded(Exception):
    pass


# --------------------------------------------------------------- logging ---
class JobFileHandler(logging.Handler):
    """Routes any record carrying a `job_tag` into logs/jobs/<tag>.log."""

    def __init__(self, directory: Path, fmt: logging.Formatter):
        super().__init__(logging.DEBUG)
        self.directory = directory
        self.setFormatter(fmt)

    def emit(self, record):
        tag = getattr(record, "job_tag", None)
        if not tag:
            return
        try:
            with open(self.directory / f"{tag}.log", "a", encoding="utf-8") as f:
                f.write(self.format(record) + "\n")
        except Exception:  # noqa: BLE001
            self.handleError(record)


class ConsoleFormatter(logging.Formatter):
    """Short console lines; tracebacks go to the log files only."""

    def format(self, record):
        saved = record.exc_info, record.exc_text
        record.exc_info = record.exc_text = None
        try:
            return super().format(record)
        finally:
            record.exc_info, record.exc_text = saved


class JobLog(logging.LoggerAdapter):
    """Logger that tags every message with the job and mirrors it to the job's own log."""

    def __init__(self, job):
        super().__init__(log, {"job_tag": job["tag"]})
        self.prefix = f"[{job['tag']} {Path(job['src']).name}] "

    def process(self, msg, kwargs):
        kwargs.setdefault("extra", {}).update(self.extra)
        return self.prefix + msg, kwargs


def setup_logging(work: Path, console_level: str) -> Path:
    logdir = work / "logs"
    for sub in ("jobs", "commands"):
        (logdir / sub).mkdir(parents=True, exist_ok=True)
    logdir.chmod(0o700)  # logs contain file names and video ids

    fmt = logging.Formatter(LOG_FORMAT, datefmt="%Y-%m-%d %H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)  # capture third-party libs too (urllib3, googleapiclient, ...)

    full = RotatingFileHandler(logdir / "pipeline.log", maxBytes=10 * 1024 * 1024,
                               backupCount=10, encoding="utf-8")
    full.setLevel(logging.DEBUG)
    full.setFormatter(fmt)
    errors = RotatingFileHandler(logdir / "errors.log", maxBytes=5 * 1024 * 1024,
                                 backupCount=5, encoding="utf-8")
    errors.setLevel(logging.WARNING)
    errors.setFormatter(fmt)
    root.addHandler(full)
    root.addHandler(errors)
    root.addHandler(JobFileHandler(logdir / "jobs", fmt))

    console = logging.StreamHandler()
    console.setLevel(getattr(logging, console_level.upper()))
    console.setFormatter(ConsoleFormatter("%(asctime)s %(message)s", "%H:%M:%S"))
    log.addHandler(console)  # console shows only our own logger, files get everything

    logging.getLogger("googleapiclient.discovery_cache").setLevel(logging.ERROR)  # noisy, useless

    def excepthook(t, v, tb):
        log.critical("Uncaught exception", exc_info=(t, v, tb))
        sys.__excepthook__(t, v, tb)
    sys.excepthook = excepthook
    return logdir


def tool_version(cmd):
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        return (out.stdout or out.stderr).splitlines()[0]
    except Exception as e:  # noqa: BLE001
        return f"UNAVAILABLE ({e})"


def log_session_start(a, ctx):
    log.info("=" * 70)
    log.info("SESSION START pid=%d", os.getpid())
    log.debug("argv: %s", sys.argv)
    log.debug("cwd: %s", os.getcwd())
    log.debug("python: %s | platform: %s", sys.version.replace("\n", " "), platform.platform())
    for pkg in ("google-api-python-client", "google-auth", "google-auth-oauthlib"):
        try:
            log.debug("package %s==%s", pkg, importlib.metadata.version(pkg))
        except importlib.metadata.PackageNotFoundError:
            log.warning("package %s not found", pkg)
    log.debug("ffmpeg: %s", tool_version(["ffmpeg", "-version"]))
    bash_v = tool_version(["bash", "--version"])
    log.debug("bash: %s", bash_v)
    if re.search(r"version [0-3]\.", bash_v):
        log.warning("bash < 4 detected: srt2txt.sh uses ${f,,} and will fail. Install a newer bash.")
    log.debug("options: work=%s scripts=%s poll=%ss max_wait=%.1fh keep_video=%s",
              a.work_dir, a.scripts_dir, a.poll, a.max_wait_hours, a.keep_video)
    for s in ("opus2webm.sh", "srt2txt.sh"):
        p = a.scripts_dir / s
        if not p.exists():
            log.error("helper script missing: %s", p)
        elif not os.access(p, os.X_OK):
            log.warning("helper script not executable (run chmod +x): %s", p)
    log.info("Logs: %s", ctx.logdir)


def log_queue(db, label):
    rows = db.execute("SELECT state, COUNT(*) n FROM jobs GROUP BY state").fetchall()
    log.info("Queue (%s): %s", label, ", ".join(f"{r['state']}={r['n']}" for r in rows) or "empty")


# ----------------------------------------------------------------- queue ---
def open_db(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript("""
    CREATE TABLE IF NOT EXISTS jobs (
        id INTEGER PRIMARY KEY,
        src TEXT UNIQUE NOT NULL,
        tag TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'NEW',
        video_id TEXT,
        tries INTEGER NOT NULL DEFAULT 0,
        not_before REAL NOT NULL DEFAULT 0,
        uploaded_at REAL,
        error TEXT
    );
    CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY,
        ts TEXT NOT NULL,
        job_id INTEGER,
        event TEXT NOT NULL,
        detail TEXT
    );
    CREATE TABLE IF NOT EXISTS quota_log (
        day TEXT PRIMARY KEY,
        units INTEGER NOT NULL DEFAULT 0
    );
    """)
    db.commit()
    return db


def event(db, job_id, name, detail=""):
    db.execute("INSERT INTO events(ts, job_id, event, detail) VALUES (?,?,?,?)",
               (dt.datetime.now().isoformat(timespec="seconds"), job_id, name, detail))
    db.commit()


def enqueue(db, inputs):
    files = []
    for p in map(Path, inputs):
        if p.is_dir():
            found = [f for f in sorted(p.rglob("*")) if f.suffix.lower() == ".opus"]
            log.info("Folder %s: found %d .opus file(s)", p, len(found))
            files += found
        elif p.is_file():
            files.append(p)
        else:
            log.warning("Input not found, ignoring: %s", p)
    added = 0
    for f in files:
        f = f.resolve()
        st = f.stat()
        tag = hashlib.sha1(f"{f}{st.st_size}{int(st.st_mtime)}".encode()).hexdigest()[:10]
        cur = db.execute("INSERT OR IGNORE INTO jobs(src, tag) VALUES (?, ?)", (str(f), tag))
        if cur.rowcount:
            added += 1
            JobLog({"tag": tag, "src": str(f)}).info("Enqueued %s (%d bytes, tag=%s)", f, st.st_size, tag)
            event(db, cur.lastrowid, "enqueued", str(f))
        else:
            log.debug("Already in queue, skipping: %s", f)
    db.commit()
    log.info("Enqueued %d new file(s), %d already known.", added, len(files) - added)


def set_state(db, job, state, **extra):
    cols = {"state": state, "tries": 0, "error": None, "not_before": 0, **extra}
    sets = ", ".join(f"{k}=?" for k in cols)
    db.execute(f"UPDATE jobs SET {sets} WHERE id=?", (*cols.values(), job["id"]))
    db.commit()
    event(db, job["id"], "state", f"{job['state']} -> {state}")
    JobLog(job).info("State %s -> %s %s", job["state"], state,
                     {k: v for k, v in extra.items() if k != "uploaded_at"} or "")


def defer(db, job, seconds, reason):
    db.execute("UPDATE jobs SET not_before=?, error=? WHERE id=?",
               (time.time() + seconds, reason, job["id"]))
    db.commit()
    event(db, job["id"], "deferred", f"{reason} (retry in {seconds}s)")
    JobLog(job).info("Deferred %ds: %s", seconds, reason)


# --------------------------------------------------------------- context ---
class Ctx:
    def __init__(self, a, db, logdir):
        self.db = db
        self.work = a.work_dir
        self.logdir = logdir
        self.scripts = a.scripts_dir
        self.poll = a.poll
        self.max_wait = a.max_wait_hours * 3600
        self.keep_video = a.keep_video
        self._yt = None

    # -- YouTube auth --
    def yt(self):
        if self._yt is None:
            token_file = self.work / "token.json"
            secret_file = self.work / "client_secret.json"
            creds = None
            if token_file.exists():
                creds = Credentials.from_authorized_user_file(token_file, SCOPES)
                log.debug("Loaded OAuth token from %s (valid=%s expired=%s)",
                          token_file, creds.valid, creds.expired)
            if not creds or not creds.valid:
                if creds and creds.expired and creds.refresh_token:
                    log.info("Refreshing OAuth token")
                    creds.refresh(Request())
                else:
                    if not secret_file.exists():
                        log.critical("Missing %s (OAuth Desktop client JSON)", secret_file)
                        sys.exit(f"Missing {secret_file} (OAuth Desktop client JSON).")
                    log.info("Starting interactive OAuth login in browser")
                    creds = InstalledAppFlow.from_client_secrets_file(
                        secret_file, SCOPES).run_local_server(port=0)
                token_file.write_text(creds.to_json())
                token_file.chmod(0o600)
                log.info("OAuth token saved to %s", token_file)
            self._yt = build("youtube", "v3", credentials=creds, cache_discovery=False)
        return self._yt

    # -- quota accounting --
    def add_quota(self, op, jl=log):
        cost = QUOTA_COST.get(op, 0)
        day = dt.datetime.now(PACIFIC).date().isoformat()
        self.db.execute("""INSERT INTO quota_log(day, units) VALUES (?, ?)
                           ON CONFLICT(day) DO UPDATE SET units = units + excluded.units""", (day, cost))
        self.db.commit()
        used = self.db.execute("SELECT units FROM quota_log WHERE day=?", (day,)).fetchone()[0]
        jl.debug("Quota: %s cost %d -> estimated %d/%d used for %s (Pacific day)",
                 op, cost, used, DAILY_QUOTA, day)
        if used >= DAILY_QUOTA * 0.9:
            jl.warning("Estimated quota at %d/%d - close to the daily limit", used, DAILY_QUOTA)

    # -- API call wrapper --
    def call(self, request, op, jl=log):
        jl.debug("API >>> %s: %s %s", op, request.method, request.uri)
        t0 = time.time()
        try:
            r = request.execute()
        except HttpError as e:
            body = e.content.decode("utf-8", "replace")[:2000] if e.content else ""
            jl.error("API <<< %s FAILED after %.2fs: HTTP %s %s | %s",
                     op, time.time() - t0, e.resp.status, e.reason, body)
            if e.resp.status == 403 and b"quotaExceeded" in (e.content or b""):
                raise QuotaExceeded() from e
            raise
        summary = f"{len(r)} bytes" if isinstance(r, (bytes, str)) else json.dumps(r)[:1500]
        jl.debug("API <<< %s ok in %.2fs: %s", op, time.time() - t0, summary)
        self.add_quota(op, jl)
        return r

    # -- subprocess wrapper: full output to commands/<tag>-<step>.log --
    def run_cmd(self, cmd, jl, job, step):
        cmd = [str(c) for c in cmd]
        cmdlog = self.logdir / "commands" / f"{job['tag']}-{step}.log"
        pretty = " ".join(shlex.quote(c) for c in cmd)
        jl.info("Running %s: %s", step, pretty)
        t0 = time.time()
        with open(cmdlog, "w", encoding="utf-8") as f:
            f.write(f"$ {pretty}\n")
            with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, errors="replace", bufsize=1) as p:
                for line in p.stdout:
                    line = line.rstrip()
                    f.write(line + "\n")
                    if line and not FFMPEG_PROGRESS.match(line):
                        jl.debug("  %s| %s", step, line)
                rc = p.wait()
            f.write(f"\n[exit code {rc}]\n")
        jl.info("%s exited rc=%d in %.1fs (raw output: %s)", step, rc, time.time() - t0, cmdlog)
        if rc:
            raise subprocess.CalledProcessError(rc, cmd)


# ----------------------------------------------------------------- steps ---
def find_existing_upload(ctx, jl, tag):
    """Idempotency: did a previous (crashed) run already upload this job?"""
    yt = ctx.yt()
    ch = ctx.call(yt.channels().list(part="contentDetails", mine=True), "channels.list", jl)
    uploads = ch["items"][0]["contentDetails"]["relatedPlaylists"]["uploads"]
    page, scanned = None, 0
    while True:
        r = ctx.call(yt.playlistItems().list(part="snippet", playlistId=uploads,
                                             maxResults=50, pageToken=page), "playlistItems.list", jl)
        for it in r.get("items", []):
            scanned += 1
            if f"opus2txt {tag}" in it["snippet"]["title"]:
                vid = it["snippet"]["resourceId"]["videoId"]
                jl.info("Found existing upload from an earlier run: %s", vid)
                return vid
        page = r.get("nextPageToken")
        if not page:
            jl.debug("No existing upload for tag %s (scanned %d uploads)", tag, scanned)
            return None


def step_convert(ctx, job, jl):
    src = Path(job["src"])
    if not src.exists():
        raise FileNotFoundError(f"source file vanished: {src}")
    out = ctx.work / f"{job['tag']}.webm"
    if out.exists():
        jl.info("Converted file already present (%d bytes), skipping ffmpeg", out.stat().st_size)
    else:
        jl.info("Converting %s (%d bytes)", src.name, src.stat().st_size)
        tmp = ctx.work / f"{job['tag']}.tmp.webm"
        ctx.run_cmd([ctx.scripts / "opus2webm.sh", src, tmp], jl, job, "convert")
        tmp.rename(out)  # atomic: a half-written file never looks finished
        jl.info("Conversion produced %s (%d bytes)", out.name, out.stat().st_size)
    set_state(ctx.db, job, "CONVERTED")


def step_upload(ctx, job, jl):
    webm = ctx.work / f"{job['tag']}.webm"
    if not webm.exists():
        jl.warning("Converted file missing (%s); sending job back to NEW", webm)
        return set_state(ctx.db, job, "NEW")
    yt = ctx.yt()
    vid = find_existing_upload(ctx, jl, job["tag"])
    if not vid:
        size = webm.stat().st_size
        jl.info("Uploading %s (%d bytes) as private video", webm.name, size)
        body = {
            "snippet": {"title": f"opus2txt {job['tag']}", "categoryId": "22",
                        "description": "Temporary upload for auto-transcription."},
            "status": {"privacyStatus": "private", "selfDeclaredMadeForKids": False},
        }
        req = yt.videos().insert(part="snippet,status", body=body,
                                 media_body=MediaFileUpload(str(webm), chunksize=8 * 1024 * 1024,
                                                            resumable=True))
        resp, last_pct, t0 = None, -10, time.time()
        while resp is None:
            try:
                status, resp = req.next_chunk(num_retries=5)
            except HttpError as e:
                body_txt = e.content.decode("utf-8", "replace")[:2000] if e.content else ""
                jl.error("Upload chunk failed: HTTP %s %s | %s", e.resp.status, e.reason, body_txt)
                if e.resp.status == 403 and b"quotaExceeded" in (e.content or b""):
                    raise QuotaExceeded() from e
                raise
            if status:
                pct = int(status.progress() * 100)
                jl.debug("Upload chunk done: %d%% (%.1fs elapsed)", pct, time.time() - t0)
                if pct >= last_pct + 10:
                    jl.info("Upload %d%%", pct)
                    last_pct = pct
        vid = resp["id"]
        jl.info("Upload finished in %.1fs -> video id %s", time.time() - t0, vid)
        jl.debug("Upload response: %s", json.dumps(resp)[:1500])
        ctx.add_quota("videos.insert", jl)
    set_state(ctx.db, job, "UPLOADED", video_id=vid, uploaded_at=time.time())
    jl.info("Waiting for YouTube to generate captions for %s", vid)


def step_fetch_captions(ctx, job, jl):
    yt = ctx.yt()
    waited = time.time() - (job["uploaded_at"] or time.time())
    r = ctx.call(yt.captions().list(part="snippet", videoId=job["video_id"]), "captions.list", jl)
    tracks = r.get("items", [])
    for c in tracks:
        s = c["snippet"]
        jl.debug("Caption track id=%s kind=%s lang=%s status=%s",
                 c["id"], s.get("trackKind"), s.get("language"), s.get("status"))
    asr = [c for c in tracks if c["snippet"].get("trackKind", "").lower() == "asr"]
    if not asr:
        if waited > ctx.max_wait:
            raise RuntimeError(f"No auto-captions after {waited / 3600:.1f}h (limit "
                               f"{ctx.max_wait / 3600:.1f}h)")
        return defer(ctx.db, job, ctx.poll,
                     f"no ASR caption track yet (waited {waited / 60:.0f} min, {len(tracks)} other track(s))")
    jl.info("ASR track available after %.0f min (lang=%s)", waited / 60,
            asr[0]["snippet"].get("language"))
    srt = ctx.call(yt.captions().download(id=asr[0]["id"], tfmt="srt"), "captions.download", jl)
    if isinstance(srt, str):
        srt = srt.encode()
    dest = Path(job["src"]).with_suffix(".srt")
    dest.write_bytes(srt)
    jl.info("Saved %s (%d bytes, %d lines)", dest, len(srt), srt.count(b"\n"))
    set_state(ctx.db, job, "SRT_SAVED")


def step_to_txt(ctx, job, jl):
    srt = Path(job["src"]).with_suffix(".srt")
    ctx.run_cmd([ctx.scripts / "srt2txt.sh", srt], jl, job, "srt2txt")
    txt = srt.with_suffix(".txt")
    if not txt.exists() or txt.stat().st_size == 0:
        raise RuntimeError(f"srt2txt produced no output: {txt}")
    jl.info("Transcript written: %s (%d bytes, %d lines)", txt, txt.stat().st_size,
            sum(1 for _ in open(txt, "rb")))
    if ctx.keep_video:
        jl.info("--keep-video set: leaving %s on YouTube", job["video_id"])
    else:
        try:
            ctx.call(ctx.yt().videos().delete(id=job["video_id"]), "videos.delete", jl)
            jl.info("Deleted YouTube video %s", job["video_id"])
        except HttpError as e:
            if e.resp.status != 404:
                raise
            jl.info("YouTube video already gone (404)")
        webm = ctx.work / f"{job['tag']}.webm"
        if webm.exists():
            webm.unlink()
            jl.debug("Removed temp file %s", webm)
    set_state(ctx.db, job, "DONE")
    jl.info("JOB COMPLETE")


STEPS = {"NEW": step_convert, "CONVERTED": step_upload,
         "UPLOADED": step_fetch_captions, "SRT_SAVED": step_to_txt}


# ------------------------------------------------------------------ loop ---
def next_quota_reset() -> float:
    now = dt.datetime.now(PACIFIC)
    reset = (now + dt.timedelta(days=1)).replace(hour=0, minute=5, second=0, microsecond=0)
    return reset.timestamp()


def run(ctx):
    db = ctx.db
    while True:
        now = time.time()
        pending = db.execute("SELECT * FROM jobs WHERE state NOT IN ('DONE','FAILED')").fetchall()
        if not pending:
            log_queue(db, "final")
            log.info("Queue empty. All done.")
            return
        ready = [j for j in pending if j["not_before"] <= now]
        if not ready:
            wake = min(j["not_before"] for j in pending)
            log.debug("Idle: %d job(s) waiting, next ready in %.0fs", len(pending), wake - now)
            time.sleep(max(1, min(wake - now, 60)))
            continue
        ready.sort(key=lambda j: -STATES.index(j["state"]))  # finish old work first
        job = ready[0]
        jl = JobLog(job)
        jl.info("Step [%s] starting (attempt %d, %d job(s) ready / %d pending)",
                job["state"], job["tries"] + 1, len(ready), len(pending))
        t0 = time.time()
        try:
            STEPS[job["state"]](ctx, job, jl)
            jl.debug("Step [%s] finished in %.1fs", job["state"], time.time() - t0)
        except QuotaExceeded:
            until = next_quota_reset()
            jl.warning("YouTube quota exhausted. All API-dependent jobs sleep until %s.",
                       dt.datetime.fromtimestamp(until).strftime("%Y-%m-%d %H:%M"))
            event(db, job["id"], "quota_exceeded", f"sleeping until {until}")
            db.execute("UPDATE jobs SET not_before=? WHERE state IN ('CONVERTED','UPLOADED','SRT_SAVED')",
                       (until,))
            db.commit()
        except Exception as e:  # noqa: BLE001 - retry with backoff, then park as FAILED
            tries = job["tries"] + 1
            jl.exception("Step [%s] failed after %.1fs (attempt %d/%d): %s",
                         job["state"], time.time() - t0, tries, MAX_TRIES, e)
            if tries >= MAX_TRIES:
                db.execute("UPDATE jobs SET state='FAILED', tries=?, error=? WHERE id=?",
                           (tries, str(e), job["id"]))
                event(db, job["id"], "failed", f"{job['state']}: {e}")
                jl.error("JOB FAILED permanently; fix the cause and reset it in queue.db to retry")
            else:
                delay = min(3600, 60 * 2 ** tries)
                db.execute("UPDATE jobs SET tries=?, error=?, not_before=? WHERE id=?",
                           (tries, str(e), time.time() + delay, job["id"]))
                event(db, job["id"], "retry", f"{job['state']}: {e} (in {delay}s)")
                jl.warning("Will retry in %ds", delay)
            db.commit()


def clear_queue(ctx, a):
    """Remove every unfinished job, its temp files and (optionally) its YouTube upload."""
    db = ctx.db
    jobs = db.execute("SELECT * FROM jobs WHERE state NOT IN ('DONE','FAILED')").fetchall()
    if not jobs:
        print("Nothing to clear: no pending jobs.")
        return
    with_video = [j for j in jobs if j["video_id"]]
    print(f"About to remove {len(jobs)} pending job(s) from the queue.")
    if with_video and not a.keep_youtube_videos:
        print(f"  - delete {len(with_video)} private YouTube upload(s) "
              f"(~{QUOTA_COST['videos.delete'] * len(with_video)} quota units)")
    elif with_video:
        print(f"  - leave {len(with_video)} upload(s) on YouTube (--keep-youtube-videos)")
    print("  - remove their temporary .webm files")
    print("  (DONE and FAILED records, .srt/.txt outputs and logs are kept)")
    if not a.yes:
        if not sys.stdin.isatty():
            sys.exit("Refusing to clear without confirmation; pass --yes.")
        if input("Proceed? [y/N] ").strip().lower() != "y":
            print("Aborted.")
            log.info("CLEAR aborted by user")
            return

    log.info("CLEAR: removing %d pending job(s) (%d with YouTube uploads, keep_youtube=%s)",
             len(jobs), len(with_video), a.keep_youtube_videos)
    quota_hit = False
    for job in jobs:
        jl = JobLog(job)
        vid = job["video_id"]
        if vid and a.keep_youtube_videos:
            jl.warning("Leaving YouTube video %s in place", vid)
        elif vid and quota_hit:
            jl.warning("Quota exhausted earlier; YouTube video %s was NOT deleted - remove it manually", vid)
        elif vid:
            try:
                ctx.call(ctx.yt().videos().delete(id=vid), "videos.delete", jl)
                jl.info("Deleted YouTube video %s", vid)
            except QuotaExceeded:
                quota_hit = True
                jl.warning("Quota exhausted; YouTube video %s was NOT deleted - remove it manually", vid)
            except HttpError as e:
                if e.resp.status == 404:
                    jl.info("YouTube video %s already gone (404)", vid)
                else:
                    jl.warning("Could not delete YouTube video %s (HTTP %s); remove it manually",
                               vid, e.resp.status)
        for name in (f"{job['tag']}.webm", f"{job['tag']}.tmp.webm"):
            f = ctx.work / name
            if f.exists():
                f.unlink()
                jl.debug("Removed temp file %s", f)
        db.execute("DELETE FROM jobs WHERE id=?", (job["id"],))
        db.commit()
        event(db, job["id"], "cleared", f"was {job['state']}: {job['src']}")
        jl.info("Removed from queue (was %s)", job["state"])
    log.info("CLEAR complete: %d job(s) removed", len(jobs))
    print(f"Cleared {len(jobs)} job(s)." + (" Some YouTube uploads could not be deleted; see logs." if quota_hit else ""))


def print_status(db, logdir):
    for r in db.execute("SELECT state, COUNT(*) n FROM jobs GROUP BY state"):
        print(f"{r['state']:10} {r['n']}")
    for r in db.execute("SELECT src, error FROM jobs WHERE state='FAILED'"):
        print("FAILED:", r["src"], "-", r["error"])
    day = dt.datetime.now(PACIFIC).date().isoformat()
    q = db.execute("SELECT units FROM quota_log WHERE day=?", (day,)).fetchone()
    print(f"Estimated quota today (Pacific {day}): {q[0] if q else 0}/{DAILY_QUOTA}")
    print("\nRecent events:")
    for r in db.execute("SELECT * FROM events ORDER BY id DESC LIMIT 15"):
        print(f"  {r['ts']}  job={r['job_id']}  {r['event']}: {r['detail']}")
    print(f"\nLogs: {logdir}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("inputs", nargs="*", help=".opus files or folders")
    ap.add_argument("--resume", action="store_true", help="continue the existing queue")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--clear", action="store_true",
                    help="remove all pending jobs, their temp files and YouTube uploads")
    ap.add_argument("--yes", action="store_true", help="skip the --clear confirmation prompt")
    ap.add_argument("--keep-youtube-videos", action="store_true",
                    help="with --clear: don't delete the uploaded videos (saves quota)")
    ap.add_argument("--work-dir", type=Path, default=Path.home() / ".opus2txt")
    ap.add_argument("--scripts-dir", type=Path, default=Path(__file__).resolve().parent)
    ap.add_argument("--poll", type=int, default=900, help="seconds between caption checks (each costs 50 quota)")
    ap.add_argument("--max-wait-hours", type=float, default=48)
    ap.add_argument("--keep-video", action="store_true", help="don't delete the YouTube upload afterwards")
    ap.add_argument("--console-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"],
                    help="verbosity on screen; log files are always DEBUG")
    a = ap.parse_args()

    a.work_dir.mkdir(parents=True, exist_ok=True)
    logdir = setup_logging(a.work_dir, a.console_level)
    db = open_db(a.work_dir / "queue.db")

    ctx = Ctx(a, db, logdir)
    if a.status:
        return print_status(db, logdir)
    if a.clear:
        return clear_queue(ctx, a)
    if not a.inputs and not a.resume:
        ap.error("give input paths, or use --resume / --status / --clear")

    log_session_start(a, ctx)

    def on_sigterm(signum, frame):
        log.warning("Received SIGTERM")
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, on_sigterm)

    t0 = time.time()
    try:
        if a.inputs:
            enqueue(db, a.inputs)
        log_queue(db, "at start")
        # A restart should re-check caption-polling jobs immediately instead of
        # waiting out the old poll timer. Quota sleeps and error backoffs are untouched.
        woken = db.execute("UPDATE jobs SET not_before=0 "
                           "WHERE state='UPLOADED' AND error LIKE 'no ASR%'").rowcount
        db.commit()
        if woken:
            log.info("Resuming: re-checking captions now for %d waiting job(s)", woken)
        run(ctx)
    except KeyboardInterrupt:
        log.warning("Interrupted. Queue is safe; run with --resume to continue.")
        log_queue(db, "at interrupt")
    finally:
        log.info("SESSION END after %.0fs", time.time() - t0)
        log.info("=" * 70)


if __name__ == "__main__":
    main()
