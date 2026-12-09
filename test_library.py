"""Run: python test_library.py  (checks parsing and search against a throwaway database)."""
import os, sqlite3, tempfile
os.environ['TL_DATA'] = tempfile.mkdtemp()
import library

assert library.channel_base('@boogie2988') == 'https://www.youtube.com/@boogie2988'
assert library.channel_base(' https://m.youtube.com/@Kid/videos?x=1 ') == 'https://www.youtube.com/@Kid'
assert library.channel_base('youtube.com/channel/UC4_bwov') == 'https://www.youtube.com/channel/UC4_bwov'
for bad in ('', 'https://evil.com/@x', 'https://www.youtube.com/watch?v=abc'):
    try: library.channel_base(bad); raise AssertionError(bad)
    except ValueError: pass

j3 = {'events': [{'tStartMs': 3360, 'segs': [{'utf8': 'Hey'}, {'utf8': ' Francis.'}]},
                 {'tStartMs': 3789, 'aAppend': 1, 'segs': [{'utf8': '\n'}]},
                 {'tStartMs': 31000, 'segs': [{'utf8': 'went horribly wrong'}]}, {'tStartMs': 40000}]}
lines = list(library.caption_lines(j3))
assert lines == [(3, 'Hey Francis.'), (31, 'went horribly wrong')], lines
assert library.chunk_lines(lines + [(40, 'again')]) == [(3, 'Hey Francis. went horribly wrong'), (40, 'again')]

assert library.pick_track({'subtitles': {'en': [{'ext': 'vtt'}, {'ext': 'json3', 'url': 'm'}]}})[0] == 'manual'
assert library.pick_track({'automatic_captions': {'en-orig': [{'ext': 'json3', 'url': 'a'}]}})[0] == 'auto'
assert library.pick_track({}) == (None, None)

library.init()
with library.connect() as c:
    c.execute("INSERT INTO channels(id,name,url) VALUES ('C','n','u')")
    c.execute("INSERT INTO videos(id,channel_id,title) VALUES ('V','C','t')")
    c.executemany('INSERT INTO chunks(video_id,start,text) VALUES (?,?,?)', [('V', 0, 'it went HORRIBLY wrong'), ('V', 30, 'other')])
    find = lambda q: c.execute('SELECT rowid FROM chunks_fts WHERE chunks_fts MATCH ?', (library.fts_query(q),)).fetchall()
    assert len(find('horribly wr')) == 1 and len(find('wrong horribly')) == 0 and len(find('say "hi"')) == 0
    try: find('!!!')
    except sqlite3.OperationalError: pass  # app treats this as no results
library.delete_channel('C')
with library.connect() as c:
    assert c.execute("SELECT count(*) FROM chunks_fts WHERE chunks_fts MATCH 'other'").fetchone()[0] == 0
print('ok')

# since-date input
assert library.parse_date('') is None and library.parse_date(' 2024-05-01 ') == '2024-05-01'
for bad in (lambda: library.parse_date('May 1'), lambda: library.check_range('2024-02-01', '2024-01-01')):
    try: bad(); raise AssertionError('bad date accepted')
    except ValueError: pass

# end date: binary search finds the boundary in a newest-first list without fetching (dates already known)
dates = ['2024-06-%02d' % d for d in range(30, 0, -1)]
library.video_date = lambda ydl, conn, vid: vid  # ids are their own dates here
for until, want in (('2024-06-15', 15), ('2024-12-31', 0), ('2020-01-01', 30), ('2024-06-15x', 15)):
    assert library.first_on_or_before(None, None, dates, until) == want, until

# a library from the first version (no since/avatar/words/bytes columns) upgrades in place
library.DB_PATH = library.DATA_DIR / 'old.db'
with library.connect() as c:
    c.executescript("""CREATE TABLE channels(id TEXT PRIMARY KEY, name TEXT NOT NULL, url TEXT NOT NULL, added_at TEXT, last_synced TEXT);
        CREATE TABLE videos(id TEXT PRIMARY KEY, channel_id TEXT, title TEXT, duration INTEGER, upload_date TEXT,
                            status TEXT NOT NULL DEFAULT 'pending', caption_kind TEXT, error TEXT);
        CREATE TABLE chunks(id INTEGER PRIMARY KEY, video_id TEXT NOT NULL, start INTEGER NOT NULL, text TEXT NOT NULL);
        INSERT INTO videos(id, status) VALUES ('V', 'done'); INSERT INTO chunks(video_id, start, text) VALUES ('V', 0, 'three word line');""")
library.init()
with library.connect() as c:
    assert tuple(c.execute("SELECT words, bytes FROM videos").fetchone()) == (3, 15)
    assert 'since' in [r[1] for r in c.execute('PRAGMA table_info(channels)')]
print('ok: upgrade')

# sync: a network error on one video marks it and moves on; five in a row stops the sync
library.DB_PATH = library.DATA_DIR / 'sync.db'
library.init()
library.time.sleep = lambda s: None
class FakeYDL:
    def __init__(self, opts): pass
    def __enter__(self): return self
    def __exit__(self, *a): pass
    def extract_info(self, url, download=False):
        if url.endswith('/videos'): return {'entries': [{'id': f'v{i}', 'title': f'v{i}'} for i in range(8)]}
        raise library.yt_dlp.utils.DownloadError('no such tab')
library.yt_dlp.YoutubeDL = FakeYDL
def fake_fetch(conn, ydl, vid, since=None, until=None):
    if vid in BAD: raise TimeoutError('The read operation timed out')
    with conn: conn.execute("UPDATE videos SET status='done' WHERE id=?", (vid,))
    return False
library.fetch_video = fake_fetch
with library.connect() as c: c.execute("INSERT INTO channels(id, name, url) VALUES ('C', 'n', 'u')")
BAD = {'v2'}
library.sync_channel('C')
with library.connect() as c:
    got = dict(c.execute("SELECT id, status FROM videos").fetchall())
assert got['v2'] == 'error' and all(got[f'v{i}'] == 'done' for i in range(8) if i != 2), got
BAD = {f'v{i}' for i in range(8)}
with library.connect() as c: c.execute("UPDATE videos SET status='pending'")
try: library.sync_channel('C'); raise AssertionError('should have stopped')
except RuntimeError as e: assert 'in a row' in str(e)
print('ok: sync errors')
