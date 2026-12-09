"""Transcript Librarian: run this, and a browser tab opens on your local library."""
import json
import os
import socket
import sqlite3
import sys
import threading
import urllib.request
import webbrowser
from pathlib import Path

from flask import Flask, abort, flash, jsonify, redirect, render_template, request, url_for
from markupsafe import Markup, escape

import library

HERE = Path(getattr(sys, '_MEIPASS', Path(__file__).parent))  # PyInstaller unpacks templates here
app = Flask(__name__, template_folder=str(HERE / 'templates'))
app.secret_key = os.urandom(16)


def find_port():
    """(port, already_running): a running copy of this app, else the first free port."""
    for port in range(8765, 8785):
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/status', timeout=1) as r:
                if 'queued' in json.load(r):
                    return port, True
        except Exception:
            pass  # nothing there, or someone else's server
        with socket.socket() as s:
            if s.connect_ex(('127.0.0.1', port)) != 0:
                return port, False
    raise SystemExit('No free port between 8765 and 8784; close something and try again.')


@app.before_request
def local_only():
    # Any website you visit could otherwise POST here (delete channels) or DNS-rebind onto this port.
    port = request.server[1] if request.server else None
    LOCAL = (f'127.0.0.1:{port}', f'localhost:{port}')
    if request.host not in LOCAL:
        abort(403)
    origin = request.headers.get('Origin')
    if request.method == 'POST' and origin and origin.removeprefix('http://') not in LOCAL:
        abort(403)


@app.template_filter('hms')
def hms(seconds):
    if seconds is None:
        return ''
    h, rest = divmod(int(seconds), 3600)
    return f'{h}:{rest // 60:02}:{rest % 60:02}' if h else f'{rest // 60}:{rest % 60:02}'


@app.template_filter('marks')
def marks(text):
    """FTS highlight() output with \\x02/\\x03 markers -> escaped HTML with <mark>."""
    return Markup(str(escape(text)).replace('\x02', '<mark>').replace('\x03', '</mark>'))


def fts_rows(conn, sql, q, *params):
    try:
        return conn.execute(sql, (library.fts_query(q),) + params).fetchall()
    except sqlite3.OperationalError:  # input with no searchable words
        return []


# videos inside the channel's date range
IN_RANGE = '((ch.since IS NULL OR v.upload_date >= ch.since) AND (ch.until IS NULL OR v.upload_date <= ch.until))'


@app.template_filter('size')
def size(n):
    return f'{n / 1e9:.2f} GB' if n >= 1e9 else f'{n / 1e6:.1f} MB' if n >= 1e5 else f'{n / 1e3:.0f} KB'


@app.template_filter('date_range')
def date_range(ch):
    s, u = ch['since'], ch['until']
    return f'{s} to {u}' if s and u else f'Since {s}' if s else f'Until {u}' if u else 'All videos'


@app.route('/')
def index():
    with library.connect() as conn:
        channels = [dict(r) for r in conn.execute(f'''
            SELECT ch.id, ch.name, ch.url, ch.since, ch.until, ch.last_synced, ch.avatar IS NOT NULL AS has_avatar,
                   COALESCE(SUM(v.status != 'skipped' AND (v.upload_date IS NULL OR {IN_RANGE})), 0) AS videos,
                   COALESCE(SUM(v.status = 'done' AND {IN_RANGE}), 0) AS done,
                   COALESCE(SUM(v.status IN ('none', 'error')), 0) AS missing,
                   COALESCE(SUM(CASE WHEN v.status = 'done' AND {IN_RANGE} THEN v.duration END), 0) / 60 AS minutes,
                   COALESCE(SUM(CASE WHEN v.status = 'done' AND {IN_RANGE} THEN v.words END), 0) AS words,
                   COALESCE(SUM(v.bytes), 0) AS bytes
            FROM channels ch LEFT JOIN videos v ON v.channel_id = ch.id
            GROUP BY ch.id ORDER BY ch.name COLLATE NOCASE''')]
    # Share the real file size out by each channel's text, so the column adds up to what's on disk
    disk = sum(f.stat().st_size for f in library.DATA_DIR.glob('library.db*'))
    text = sum(c['bytes'] for c in channels) or 1
    for c in channels:
        c['storage'] = disk * c['bytes'] // text
    return render_template('index.html', channels=channels, disk=disk)


@app.get('/avatar/<cid>')
def avatar(cid):
    with library.connect() as conn:
        row = conn.execute('SELECT avatar FROM channels WHERE id = ?', (cid,)).fetchone()
    if not row or not row['avatar']:
        abort(404)
    img = row['avatar']
    kind = 'png' if img[1:4] == b'PNG' else 'webp' if img[8:12] == b'WEBP' else 'jpeg'
    return img, 200, {'Content-Type': f'image/{kind}', 'Cache-Control': 'max-age=3600'}


@app.post('/channels')
def add_channel():
    try:
        f = request.form
        library.add_channel(f.get('url', ''), *library.check_range(library.parse_date(f.get('since')), library.parse_date(f.get('until'))))
    except Exception as e:
        flash(str(e).removeprefix('ERROR: '))
    return redirect(url_for('index'))


@app.post('/channel/<cid>/range')
def set_range(cid):
    f = request.form
    try:
        since, until = (None, None) if f.get('clear') else (library.parse_date(f.get('since')), library.parse_date(f.get('until')))
        library.set_range(cid, *library.check_range(since, until))
    except ValueError as e:
        flash(str(e))
    return redirect(url_for('channel', cid=cid))


@app.post('/sync')
@app.post('/sync/<cid>')
def sync(cid=None):
    library.queue_sync(cid)
    return redirect(request.referrer or url_for('index'))


@app.post('/channel/<cid>/delete')
def delete_channel(cid):
    library.delete_channel(cid)
    return redirect(url_for('index'))


@app.get('/api/status')
def status():
    return jsonify(library.status)


@app.route('/channel/<cid>')
def channel(cid):
    with library.connect() as conn:
        ch = conn.execute('SELECT *, avatar IS NOT NULL AS has_avatar FROM channels WHERE id = ?', (cid,)).fetchone() or abort(404)
        rows = conn.execute('''SELECT * FROM videos WHERE channel_id = ?
                               ORDER BY upload_date IS NULL, upload_date DESC, rowid''', (cid,)).fetchall()
    since, until = ch['since'], ch['until']
    outside = lambda d: bool(d and ((since and d < since) or (until and d > until)))
    videos = [dict(v, old=v['status'] == 'skipped' or outside(v['upload_date'])) for v in rows]
    in_range = [v for v in videos if not v['old']]
    return render_template('channel.html', ch=ch, videos=videos, total=len(in_range),
                           done=sum(v['status'] == 'done' for v in in_range))


@app.route('/video/<vid>')
def video(vid):
    q = request.args.get('q', '').strip()
    with library.connect() as conn:
        v = conn.execute('''SELECT v.*, ch.name AS channel FROM videos v JOIN channels ch ON ch.id = v.channel_id
                            WHERE v.id = ?''', (vid,)).fetchone() or abort(404)
        chunks = conn.execute('SELECT start, text FROM chunks WHERE video_id = ? ORDER BY start', (vid,)).fetchall()
        hits = {r['start']: r['text'] for r in fts_rows(conn, '''
            SELECT c.start, highlight(chunks_fts, 0, char(2), char(3)) AS text
            FROM chunks_fts JOIN chunks c ON c.id = chunks_fts.rowid
            WHERE chunks_fts MATCH ? AND c.video_id = ?''', q, vid)} if q else {}
    return render_template('video.html', v=v, chunks=chunks, hits=hits, q=q, t=request.args.get('t', type=int) or 0)


@app.post('/video/<vid>/clip')
def clip(vid):
    try:
        library.start_clip(vid, request.form.get('start', type=float), request.form.get('end', type=float))
    except (ValueError, TypeError) as e:
        library.clip_status.update(state='error', message=str(e))
    return jsonify(library.clip_status)


@app.get('/api/clip')
def clip_state():
    return jsonify(library.clip_status)


@app.route('/search')
def search():
    q = request.args.get('q', '').strip()
    picked = request.args.getlist('channel')  # none ticked means every channel
    sort = request.args.get('sort', 'relevance')
    order = {'newest': 'v.upload_date DESC, c.start', 'oldest': 'v.upload_date, c.start'}.get(sort, 'rank')
    limit, groups, rows = 500, {}, []
    with library.connect() as conn:
        channels = conn.execute('SELECT id, name, avatar IS NOT NULL AS has_avatar FROM channels ORDER BY name COLLATE NOCASE').fetchall()
        if q:
            rows = fts_rows(conn, f'''
                SELECT c.video_id, c.start, highlight(chunks_fts, 0, char(2), char(3)) AS text,
                       v.title, v.upload_date, ch.name AS channel, bm25(chunks_fts) AS rank
                FROM chunks_fts JOIN chunks c ON c.id = chunks_fts.rowid
                JOIN videos v ON v.id = c.video_id JOIN channels ch ON ch.id = v.channel_id
                WHERE chunks_fts MATCH ? AND {IN_RANGE} {'AND ch.id IN (%s)' % ','.join('?' * len(picked)) if picked else ''}
                ORDER BY {order} LIMIT {limit}''', q, *picked)
    for r in rows:  # dicts keep insertion order, so videos stay in rank/date order
        groups.setdefault(r['video_id'], {'video': r, 'hits': []})['hits'].append(r)
    return render_template('search.html', q=q, picked=picked, sort=sort, channels=channels,
                           groups=list(groups.values()), hit_count=len(rows), capped=len(rows) == limit)


def main():
    port, running = find_port()
    url = f'http://127.0.0.1:{port}/'
    if running:  # second double-click: just show the copy that's already open
        webbrowser.open(url)
        return
    library.init()
    library.start_worker()
    print(f'\n  Transcript Librarian is running at {url}\n  Your library is saved in {library.DATA_DIR}\n'
          '  Close this window to quit.\n')
    threading.Timer(1, webbrowser.open, [url]).start()
    app.run(host='127.0.0.1', port=port)  # never 0.0.0.0: that would expose your library to the network


if __name__ == '__main__':
    main()
