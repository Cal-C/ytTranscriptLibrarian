"""Local transcript library: SQLite storage + a background worker that pulls captions with yt-dlp."""
import json
import os
import random
import re
import shutil
import sqlite3
import threading
import time
from pathlib import Path

import yt_dlp

DATA_DIR = Path(os.environ.get('TL_DATA') or Path(os.environ.get('LOCALAPPDATA') or Path.home()) / 'TranscriptLibrarian')
DB_PATH = DATA_DIR / 'library.db'
CHUNK_SECONDS = 30
RATE_LIMITED = re.compile(r"confirm you.re not a bot|HTTP Error 429|Too Many Requests", re.I)


class _Silent:
    """yt-dlp would print ERROR lines to the console for things we handle (a channel with no Shorts tab)."""
    def debug(self, msg): pass
    info = warning = error = debug


# socket_timeout: hours-long podcasts have big caption files; the 20s default times out on a slow response
YDL_OPTS = {'quiet': True, 'no_warnings': True, 'noprogress': True, 'logger': _Silent(), 'socket_timeout': 60}

SCHEMA = """
CREATE TABLE IF NOT EXISTS channels(
    id TEXT PRIMARY KEY, name TEXT NOT NULL, url TEXT NOT NULL,
    added_at TEXT DEFAULT CURRENT_TIMESTAMP, last_synced TEXT,
    since TEXT, until TEXT,  -- YYYY-MM-DD range: videos outside it aren't fetched or searched; NULL = open
    avatar BLOB);
CREATE TABLE IF NOT EXISTS videos(
    id TEXT PRIMARY KEY, channel_id TEXT NOT NULL REFERENCES channels(id),
    title TEXT NOT NULL, duration INTEGER, upload_date TEXT,
    status TEXT NOT NULL DEFAULT 'pending',  -- pending | done | none (no captions) | error | skipped (outside since..until)
    caption_kind TEXT, error TEXT, words INTEGER, bytes INTEGER);
CREATE INDEX IF NOT EXISTS videos_channel ON videos(channel_id, upload_date);
CREATE TABLE IF NOT EXISTS chunks(id INTEGER PRIMARY KEY, video_id TEXT NOT NULL, start INTEGER NOT NULL, text TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS chunks_video ON chunks(video_id, start);
CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(text, content='chunks', content_rowid='id');
CREATE TRIGGER IF NOT EXISTS chunks_ai AFTER INSERT ON chunks BEGIN
    INSERT INTO chunks_fts(rowid, text) VALUES (new.id, new.text); END;
CREATE TRIGGER IF NOT EXISTS chunks_ad AFTER DELETE ON chunks BEGIN
    INSERT INTO chunks_fts(chunks_fts, rowid, text) VALUES ('delete', old.id, old.text); END;
"""
ADDED_COLUMNS = [('channels', 'since', 'TEXT'), ('channels', 'until', 'TEXT'), ('channels', 'avatar', 'BLOB'),
                 ('videos', 'words', 'INTEGER'), ('videos', 'bytes', 'INTEGER')]
TEXT_STATS = """UPDATE videos SET
    words = (SELECT COALESCE(SUM(length(text) - length(replace(text, ' ', '')) + 1), 0) FROM chunks WHERE video_id = videos.id),
    bytes = (SELECT COALESCE(SUM(length(CAST(text AS BLOB))), 0) FROM chunks WHERE video_id = videos.id)"""


def connect():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA foreign_keys=ON')
    return conn


def init():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with connect() as conn:
        conn.execute('PRAGMA journal_mode=WAL')  # lets pages read while the worker writes
        conn.executescript(SCHEMA)
        for table, col, kind in ADDED_COLUMNS:  # libraries made by older versions
            if col not in [r[1] for r in conn.execute(f'PRAGMA table_info({table})')]:
                conn.execute(f'ALTER TABLE {table} ADD COLUMN {col} {kind}')
        conn.execute(TEXT_STATS + " WHERE status = 'done' AND words IS NULL")


# ---------- parsing (pure, tested in test_library.py) ----------

def channel_base(url):
    """Turn whatever the user pasted into https://www.youtube.com/@handle (or /channel/ID etc.)."""
    url = url.strip()
    if url.startswith('@'):
        url = 'https://www.youtube.com/' + url
    m = re.match(r'(?:https?://)?(?:www\.|m\.)?youtube\.com/(@[^/?#\s]+|(?:channel|c|user)/[^/?#\s]+)', url)
    if not m:
        raise ValueError("That doesn't look like a YouTube channel link. Try something like https://www.youtube.com/@name")
    return 'https://www.youtube.com/' + m.group(1)


def caption_lines(json3):
    """(start_seconds, text) per caption event in YouTube's json3 format."""
    for ev in json3.get('events') or []:
        text = ''.join(s.get('utf8', '') for s in ev.get('segs') or []).replace('\n', ' ').strip()
        if text:
            yield ev.get('tStartMs', 0) // 1000, text


def chunk_lines(lines, size=CHUNK_SECONDS):
    """Group caption lines into ~size-second chunks: the unit we search, show and link to."""
    out = []
    for start, text in lines:
        if out and start < out[-1][0] + size:
            out[-1][1].append(text)
        else:
            out.append((start, [text]))
    return [(s, ' '.join(t)) for s, t in out]


def pick_track(info):
    """Prefer uploaded captions, then the auto captions in the video's own language, as json3."""
    subs, auto = info.get('subtitles') or {}, info.get('automatic_captions') or {}
    lang = info.get('language') or 'en'
    order = [('manual', subs, k) for k in (lang, 'en', 'en-US', 'en-GB')]
    order += [('auto', auto, k) for k in (f'{lang}-orig', 'en-orig', lang, 'en')]
    for kind, src, key in order:
        for fmt in src.get(key) or []:
            if fmt.get('ext') == 'json3':
                return kind, fmt
    return None, None


def fts_query(q):
    # Whole input as one phrase, last word as a prefix: "went horribly wr" finds "went horribly wrong".
    # shortcut: a phrase split across two 30s chunks is missed; search overlapping chunks if that bites.
    return '"' + q.replace('"', '""') + '"*'


# ---------- channels ----------

def parse_date(text):
    """'' -> None (open-ended), '2024-05-01' -> itself; anything else is an error for the user."""
    text = (text or '').strip()
    if text and not re.fullmatch(r'\d{4}-\d{2}-\d{2}', text):
        raise ValueError('Dates look like 2024-05-01.')
    return text or None


def fetch_avatar(ydl, info):
    """The channel's profile picture as image bytes, or None; it's decoration, so failures are ignored."""
    url = next((t['url'] for t in info.get('thumbnails') or [] if t.get('id') == 'avatar_uncropped'), None)
    try:
        return ydl.urlopen(re.sub(r'=s0$', '=s176', url)).read() if url else None  # 176px, not full size
    except Exception:
        return None


def check_range(since, until):
    if since and until and since > until:
        raise ValueError('The start date is after the end date.')
    return since, until


def add_channel(url, since=None, until=None):
    base = channel_base(url)
    with yt_dlp.YoutubeDL(YDL_OPTS | {'extract_flat': 'in_playlist', 'playlistend': 1}) as ydl:
        info = ydl.extract_info(base + '/videos', download=False)
        avatar = fetch_avatar(ydl, info)
    cid, name = info.get('channel_id') or info.get('id'), info.get('channel') or info.get('uploader') or base
    with connect() as conn:
        conn.execute('INSERT OR IGNORE INTO channels(id, name, url, since, until, avatar) VALUES (?,?,?,?,?,?)',
                     (cid, name, base, since, until, avatar))
    queue_sync(cid)
    return cid


def set_range(cid, since, until):
    with connect() as conn:
        conn.execute('UPDATE channels SET since=?, until=? WHERE id=?', (since, until, cid))
    queue_sync(cid)  # a wider range means more videos to fetch


def delete_channel(cid):
    with connect() as conn:
        conn.execute('DELETE FROM chunks WHERE video_id IN (SELECT id FROM videos WHERE channel_id=?)', (cid,))
        conn.execute('DELETE FROM videos WHERE channel_id=?', (cid,))
        conn.execute('DELETE FROM channels WHERE id=?', (cid,))


# ---------- background sync ----------

status = {'running': False, 'channel': '', 'phase': '', 'done': 0, 'total': 0, 'message': '', 'queued': 0}
_queue, _lock, _wake = [], threading.Lock(), threading.Event()


class RateLimited(Exception):
    pass


def queue_sync(cid=None):
    with connect() as conn:
        ids = [cid] if cid else [r['id'] for r in conn.execute('SELECT id FROM channels ORDER BY name')]
    with _lock:
        _queue.extend(i for i in ids if i not in _queue)
        status['queued'] = len(_queue)
    _wake.set()


def start_worker():
    threading.Thread(target=_worker, daemon=True, name='sync').start()


def _worker():
    while True:
        _wake.wait()
        with _lock:
            if not _queue:
                _wake.clear()
                continue
            cid = _queue.pop(0)
            status['queued'] = len(_queue)
        try:
            sync_channel(cid)
            status['message'] = ''
        except RateLimited:
            with _lock:
                _queue.clear()
                status['queued'] = 0
            status['message'] = 'YouTube is asking us to slow down. Sync paused; try again in an hour or so.'
        except Exception as e:  # keep the worker alive whatever one channel does
            status['message'] = f'Sync of {status["channel"]} stopped: {e}'
        finally:
            status.update(running=False, phase='', done=0, total=0)


def sync_channel(cid):
    conn = connect()
    ch = conn.execute('SELECT * FROM channels WHERE id=?', (cid,)).fetchone()
    if not ch:
        return
    status.update(running=True, channel=ch['name'], phase='Listing videos', done=0, total=0, message='')
    tabs = []  # each tab lists newest first, so a tab can stop at its first video older than `since`
    with yt_dlp.YoutubeDL(YDL_OPTS | {'extract_flat': 'in_playlist', 'ignoreerrors': False}) as ydl:
        for tab in ('videos', 'streams', 'shorts'):
            try:
                info = ydl.extract_info(f"{ch['url']}/{tab}", download=False)
            except yt_dlp.utils.DownloadError as e:
                if RATE_LIMITED.search(str(e)):
                    raise RateLimited() from e
                if tab != 'videos':
                    continue  # plenty of channels have no live or shorts tab
                raise
            tabs.append([e for e in info.get('entries') or [] if e and e.get('id')])
            if tab == 'videos' and (avatar := fetch_avatar(ydl, info)):  # pictures change; keep it current
                with conn:
                    conn.execute('UPDATE channels SET avatar=? WHERE id=?', (avatar, cid))
    with conn:
        conn.executemany('INSERT OR IGNORE INTO videos(id, channel_id, title, duration) VALUES (?,?,?,?)',
                         [(e['id'], cid, e.get('title') or e['id'], e.get('duration')) for t in tabs for e in t])
    state = dict(conn.execute('SELECT id, status FROM videos WHERE channel_id=?', (cid,)).fetchall())
    # errors are retried each sync (upcoming streams, transient failures); skipped ones in case `since` moved back
    with yt_dlp.YoutubeDL(YDL_OPTS) as ydl:
        todo = []
        for t in tabs:
            ids = [e['id'] for e in t]
            first = 0
            if ch['until']:  # videos newer than the end date sit at the top of the list: skip them unfetched
                status['phase'] = 'Finding the end date'
                first = first_on_or_before(ydl, conn, ids, ch['until'])
                with conn:
                    conn.executemany("UPDATE videos SET status='skipped' WHERE id=? AND status!='done'",
                                     [(v,) for v in ids[:first]])
            todo.append([v for v in ids[first:] if state.get(v) in ('pending', 'error', 'skipped')])
        status.update(phase='Fetching transcripts', total=sum(map(len, todo)))
        n = failures = 0
        for ids in todo:
            too_old = False
            for vid in ids:
                status['done'], n = n, n + 1
                if too_old:  # everything after the cutoff video in this tab is older still
                    with conn:
                        conn.execute("UPDATE videos SET status='skipped' WHERE id=?", (vid,))
                    continue
                try:
                    too_old = fetch_video(conn, ydl, vid, ch['since'], ch['until'])
                    failures = 0
                except Exception as e:  # one bad video (timeout, removed, members-only) mustn't stop the channel
                    if RATE_LIMITED.search(str(e)):
                        raise RateLimited() from e
                    failures += 1
                    if failures >= 5:  # five in a row is the connection, not the videos
                        raise RuntimeError(f'5 videos in a row failed; is the internet down? Last error: {e}') from e
                    with conn:
                        conn.execute("UPDATE videos SET status='error', error=? WHERE id=?", (str(e)[:500], vid))
                time.sleep(random.uniform(1.5, 4))  # be polite; bursts get the bot check
    with conn:
        conn.execute('UPDATE channels SET last_synced=CURRENT_TIMESTAMP WHERE id=?', (cid,))
    conn.close()


def upload_date(info):
    d = info.get('upload_date') or ''
    return f'{d[:4]}-{d[4:6]}-{d[6:]}' if d else None


def video_date(ydl, conn, vid):
    """A video's upload date, from the library if known, else one lookup (saved for next time)."""
    row = conn.execute('SELECT upload_date FROM videos WHERE id=?', (vid,)).fetchone()
    if row and row[0]:
        return row[0]
    try:
        info = ydl.extract_info(f'https://www.youtube.com/watch?v={vid}', download=False)
    except yt_dlp.utils.DownloadError as e:
        if RATE_LIMITED.search(str(e)):
            raise RateLimited() from e
        return None
    with conn:
        conn.execute('UPDATE videos SET title=?, duration=?, upload_date=? WHERE id=?',
                     (info.get('title') or vid, info.get('duration'), upload_date(info), vid))
    time.sleep(random.uniform(1, 2))
    return upload_date(info)


def first_on_or_before(ydl, conn, ids, until):
    """Index of the first video in a newest-first list uploaded on or before `until`, in ~log2(n) lookups."""
    lo, hi = 0, len(ids)
    while lo < hi:
        mid = (lo + hi) // 2
        d = video_date(ydl, conn, ids[mid])
        if d and d > until:
            lo = mid + 1
        else:
            hi = mid  # undated (private, upcoming) counts as in range: at worst a few extra fetches
    return lo


def fetch_video(conn, ydl, vid, since=None, until=None):
    """Save one video's transcript. Returns True if it predates `since` (the rest of the list is older still).
    Outside the range, only its date is saved."""
    info = ydl.extract_info(f'https://www.youtube.com/watch?v={vid}', download=False)
    date = upload_date(info)
    if date and ((since and date < since) or (until and date > until)):
        with conn:
            conn.execute("UPDATE videos SET title=?, duration=?, upload_date=?, status='skipped' WHERE id=?",
                         (info.get('title') or vid, info.get('duration'), date, vid))
        return bool(since and date < since)
    kind, track = pick_track(info)
    chunks = chunk_lines(caption_lines(json.loads(ydl.urlopen(track['url']).read()))) if track else []
    with conn:
        conn.execute('DELETE FROM chunks WHERE video_id=?', (vid,))
        conn.executemany('INSERT INTO chunks(video_id, start, text) VALUES (?,?,?)', [(vid, s, t) for s, t in chunks])
        conn.execute('UPDATE videos SET title=?, duration=?, upload_date=?, status=?, caption_kind=?, error=NULL WHERE id=?',
                     (info.get('title') or vid, info.get('duration'), date, 'done' if chunks else 'none', kind, vid))
        conn.execute(TEXT_STATS + ' WHERE id = ?', (vid,))
    return False


clip_status = {'state': 'idle', 'message': ''}  # idle | working | done | error


def start_clip(vid, start, end):
    """Cut start..end seconds of a video into the user's Downloads folder, in the background."""
    if clip_status['state'] == 'working':
        raise ValueError('A clip is already being saved.')
    if not shutil.which('ffmpeg'):
        raise ValueError('Clips need ffmpeg, which was not found. Install it and restart the app.')
    if not (0 <= start < end <= start + 3600):
        raise ValueError('Pick a start before the end, no longer than an hour.')
    clip_status.update(state='working', message='Saving clip...')
    threading.Thread(target=_clip, args=(vid, start, end), daemon=True).start()


def _clip(vid, start, end):
    out = Path.home() / 'Downloads'
    out.mkdir(exist_ok=True)
    opts = dict(YDL_OPTS, format='b[height<=720][ext=mp4]/bv*[height<=720][vcodec^=avc1]+ba[ext=m4a]/b[height<=720]', outtmpl=str(out / f'%(title).80B {int(start)}-{int(end)}.%(ext)s'), restrictfilenames=False,
                download_ranges=yt_dlp.utils.download_range_func(None, [(start, end)]))
    try:
        with yt_dlp.YoutubeDL(opts) as ydl:
            ydl.download([f'https://www.youtube.com/watch?v={vid}'])
        clip_status.update(state='done', message='Clip saved to your Downloads folder.')
    except Exception as e:
        clip_status.update(state='error', message=f'Clip failed: {str(e)[:200]}')
