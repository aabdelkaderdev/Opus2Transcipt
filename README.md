# Opus2Transcript

Local, resumable **Opus audio -> YouTube auto-transcript -> clean `.txt`** pipeline.

`pipeline.py` wraps an Opus file in a WebM container, uploads it to YouTube, waits for the
auto-generated captions, downloads them, and converts the subtitles into plain text. It uses
your existing helper scripts (`opus2webm.sh`, `srt2txt.sh`), the YouTube Data API v3 (OAuth, no
password handling) and a SQLite job queue so an abrupt termination resumes where it left off.

## Requirements

- Python 3.10+ and the packages in `requirements.txt`
  (`google-api-python-client`, `google-auth`, `google-auth-oauthlib`)
- `ffmpeg` on `PATH`
- A Google OAuth client secret for the YouTube Data API (see `.opus2txt/`)

## Usage

```bash
./pipeline.py file.opus | folder/ [more paths...]   # enqueue + run
./pipeline.py --resume                              # just continue the queue
./pipeline.py --status                              # queue, quota, recent events
./pipeline.py --clear [--yes] [--keep-youtube-videos]  # drop all pending jobs
```

Output: `<name>.srt` and `<name>.txt` are written next to each source file.

### Install a global command

`alias-setup.md` installs an `opus2txt` wrapper in `~/.local/bin` that runs this project's
virtualenv, so you can call `opus2txt --status` from any directory.

## State

Everything operational lives in `~/.opus2txt/`:

```
queue.db                        job queue + events audit trail + quota_log
token.json, client_secret.json  OAuth credentials
*.webm                          temporary converted files
logs/pipeline.log               full DEBUG log (rotating)
logs/errors.log                 WARNING and above (rotating)
logs/jobs/<tag>.log             complete history of one job
logs/commands/<tag>-<step>.log  raw stdout/stderr of ffmpeg / srt2txt runs
```

## How it works

Jobs move through `NEW -> CONVERTED -> UPLOADED -> SRT_SAVED -> DONE`. Later states are
processed first so finishing jobs are never starved by new uploads (YouTube API quota is
scarce). Failed jobs retry up to `MAX_TRIES` with logging; the daily quota budget is tracked in
Pacific time.

## Helper scripts

- `opus2webm.sh` - wrap an Opus file in a WebM container with a solid black 1280x720 video
  track, ready for YouTube upload.
- `srt2txt.sh` - convert one or more `.srt` subtitle files into plain `.txt`.
