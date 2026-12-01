import os
import re
import glob
import json
import hashlib
import time
import sqlite3
import asyncio
import threading
import traceback
from datetime import datetime, timezone
import urllib.parse

import httpx
from fastapi import FastAPI, Request, HTTPException, Response
from fastapi.responses import StreamingResponse, FileResponse
from starlette.background import BackgroundTask
from mutagen.mp3 import MP3
from mutagen.id3 import ID3, TIT2, TPE1, TPE2, TALB, TRCK, TDRC, APIC

app = FastAPI()

# --- DEBUG MIDDLEWARE ---
@app.middleware("http")
async def log_requests(request: Request, call_next):
    query_params = dict(request.query_params)
    print(f"\n[INSPECTOR] ➡️ {request.method} {request.url.path}")
    if query_params:
        print(f"[INSPECTOR] 🔍 Query Params: {json.dumps(query_params, indent=2)}")
    response = await call_next(request)
    print(f"[INSPECTOR] ⬅️ Status: {response.status_code} for {request.url.path}\n")
    return response

# --- CONFIGURATION ---
NAVIDROME_URL = os.getenv("NAVIDROME_URL", "http://navidrome:4533")
MUSIC_DIR = os.getenv("MUSIC_FOLDER", "/music")
ONE_API_TOKEN = os.getenv("ONE_API_TOKEN", "")
ONE_API_URL = "https://api.one-api.ir/deezer/v1"

# Lyrics come from LRCLIB (free, no key, synced lyrics). Change LRCLIB_URL for a mirror.
LRCLIB_URL = os.getenv("LRCLIB_URL", "https://lrclib.net").rstrip("/")
LYRICS_HEADERS = {"User-Agent": f"NavidromeMusicProxy/1.0 ({os.getenv('MB_CONTACT', 'self-hosted')})"}

# Search / metadata come from Deezer's own free API; One-API is only used for downloads.
# DEEZER_API can point at a relay if the server cannot reach api.deezer.com directly.
DEEZER_API = os.getenv("DEEZER_API", "https://api.deezer.com").rstrip("/")
DEEZER_RELAY_KEY = os.getenv("DEEZER_RELAY_KEY", "")
# Off by default: when on, every lookup costs One-API quota whenever Deezer is unreachable.
ONE_API_CATALOG_FALLBACK = os.getenv("ONE_API_CATALOG_FALLBACK", "0") == "1"
QUALITY = os.getenv("PREFERRED_QUALITY", "320")

ITUNES_URL = "https://itunes.apple.com"
ITUNES_HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"}

_transport = httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=1) if os.getenv("FORCE_IPV4") == "1" else None
http = httpx.AsyncClient(
    timeout=httpx.Timeout(60.0, connect=20.0),
    follow_redirects=True,
    transport=_transport,
)

locks: dict[str, asyncio.Lock] = {}
_bg_tasks: set = set()
_cache: dict[str, tuple] = {}

# --- PERSISTENT SQLITE CACHE SETUP ---
CACHE_DIR = os.getenv("CACHE_DIR", "/app/cache")   # matches ./proxy-cache:/app/cache in the compose file
try:
    os.makedirs(CACHE_DIR, exist_ok=True)
    _probe = os.path.join(CACHE_DIR, ".write-test")
    open(_probe, "w").close()
    os.remove(_probe)
except OSError:
    CACHE_DIR = "/tmp/proxy-cache"
    os.makedirs(CACHE_DIR, exist_ok=True)
    print(f"CACHE_DIR is not writable; using {CACHE_DIR}")

STALE_GRACE = 7 * 86400


class Store:
    def __init__(self, path: str):
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=10)
        self.lock = threading.Lock()
        try:
            self.db.execute("PRAGMA journal_mode=WAL")
        except sqlite3.DatabaseError:
            pass
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS kv (ns TEXT NOT NULL, k TEXT NOT NULL, v TEXT NOT NULL, "
                        "exp REAL NOT NULL, PRIMARY KEY (ns, k))")
        self.db.commit()
        self.pending: dict[tuple, tuple] = {}

    def get(self, ns: str, k: str):
        with self.lock:
            p = self.pending.get((ns, k))
            if p:
                return p
            row = self.db.execute("SELECT v, exp FROM kv WHERE ns=? AND k=?", (ns, k)).fetchone()
        return (json.loads(row[0]), row[1]) if row else None

    def put(self, ns: str, k: str, value, ttl: float):
        with self.lock:
            self.pending[(ns, k)] = (value, time.time() + ttl)

    def flush(self):
        with self.lock:
            items = list(self.pending.items())
        if not items:
            return
        rows = []
        for (ns, k), (v, exp) in items:
            try:
                rows.append((ns, k, json.dumps(v), exp))
            except (TypeError, ValueError) as e:     # one bad entry must not block every other write
                print(f"Dropping cache entry {ns}:{k} that cannot be stored: {e!r}")
        with self.lock:
            if rows:
                self.db.executemany("INSERT OR REPLACE INTO kv (ns, k, v, exp) VALUES (?,?,?,?)", rows)
                self.db.commit()
            for key, val in items:
                if self.pending.get(key) is val:
                    del self.pending[key]

    def items(self, ns: str) -> dict:
        """Every live entry of one namespace as {key: value}."""
        now = time.time()
        with self.lock:
            rows = self.db.execute("SELECT k, v FROM kv WHERE ns=? AND exp>?", (ns, now)).fetchall()
            out = {k: json.loads(v) for k, v in rows}
            for (n, k), (v, exp) in self.pending.items():
                if n == ns and exp > now:
                    out[k] = v
        return out

    def delete(self, ns: str, k: str):
        with self.lock:
            self.pending.pop((ns, k), None)
            self.db.execute("DELETE FROM kv WHERE ns=? AND k=?", (ns, k))
            self.db.commit()

    def purge(self):
        with self.lock:
            self.db.execute("DELETE FROM kv WHERE exp < ?", (time.time() - STALE_GRACE,))
            self.db.commit()
            n = self.db.execute("SELECT COUNT(*) FROM kv").fetchone()[0]
        print(f"Persistent cache ready at {CACHE_DIR}: {n} entries stored.")


store = Store(os.path.join(CACHE_DIR, "proxy_cache.sqlite"))


class PDict(dict):
    def __init__(self, ns: str, ttl: float = 30 * 86400):
        super().__init__()
        self.ns, self.ttl = ns, ttl

    def __setitem__(self, k, v):
        super().__setitem__(k, v)
        store.put(self.ns, k, v, self.ttl)

    def _load(self, k) -> bool:
        if dict.__contains__(self, k):
            return True
        hit = store.get(self.ns, k)
        if hit and hit[1] > time.time():
            dict.__setitem__(self, k, hit[0])
            return True
        return False

    def __missing__(self, k):
        if self._load(k):
            return dict.__getitem__(self, k)
        raise KeyError(k)

    def get(self, k, default=None):
        return dict.__getitem__(self, k) if self._load(k) else default

    def __contains__(self, k):
        return self._load(k)


COVER_DIR = os.path.join(CACHE_DIR, "covers")
os.makedirs(COVER_DIR, exist_ok=True)
COVER_CACHE_MB = int(os.getenv("COVER_CACHE_MB", "300"))


def _cover_base(url: str) -> str:
    return os.path.join(COVER_DIR, hashlib.sha1(url.encode()).hexdigest())


def read_cover(url: str):
    base = _cover_base(url)
    for ext, ct in (("jpg", "image/jpeg"), ("png", "image/png"), ("webp", "image/webp")):
        if os.path.exists(f"{base}.{ext}"):
            with open(f"{base}.{ext}", "rb") as fh:
                return fh.read(), ct
    return None


def write_cover(url: str, content: bytes, content_type: str):
    ext = "png" if "png" in content_type else "webp" if "webp" in content_type else "jpg"
    path = f"{_cover_base(url)}.{ext}"
    with open(path + ".tmp", "wb") as fh:
        fh.write(content)
    os.replace(path + ".tmp", path)


def refresh_covers():
    """One-time clean-up (REFRESH_COVERS=1): forget every stored cover URL and image file."""
    removed = 0
    for p in glob.glob(os.path.join(COVER_DIR, "*")):
        try:
            os.remove(p)
            removed += 1
        except OSError:
            pass
    with store.lock:
        cur = store.db.execute("DELETE FROM kv WHERE ns IN ('cover_urls', 'cover_blob')")
        store.db.commit()
    print(f"REFRESH_COVERS: removed {removed} cached images and {cur.rowcount} stored cover URLs. "
          f"Remove REFRESH_COVERS from the environment now, or this repeats on every start.")


def trim_covers():
    files = [(os.path.getmtime(p), os.path.getsize(p), p) for p in glob.glob(os.path.join(COVER_DIR, "*.*"))]
    total = sum(f[1] for f in files)
    for _, size, path in sorted(files):
        if total <= COVER_CACHE_MB * 1024 * 1024:
            break
        os.remove(path)
        total -= size


track_mapping = PDict("track_mapping")
cover_urls = PDict("cover_urls")
album_cache = PDict("album_cache")
playlist_cache = PDict("playlist_cache")

# ---------- HELPER: FULL ALBUM BUILDER WITH DEEZER TRACKS ----------
async def fetch_full_deezer_album_payload(collection_id: str, album_id: str):
    cached_payload = store.get("album", album_id)
    if cached_payload and cached_payload[1] > time.time():
        return cached_payload[0]

    results = await itunes_lookup(id=collection_id, entity="song")
    songs, album_name, album_artist, artwork_url = [], None, None, None
    
    for item in results:
        if item.get("wrapperType") == "collection":
            album_name = item.get("collectionName")
            album_artist = item.get("artistName")
            artwork_url = (item.get("artworkUrl100") or "").replace("100x100bb", "600x600bb") or None
        elif item.get("wrapperType") == "track":
            t_name = item.get("trackName")
            t_artist = item.get("artistName", album_artist or "Unknown")
            t_num = item.get("trackNumber", 1)
            t_dur = (item.get("trackTimeMillis") or 0) // 1000
            
            # Search Deezer for this track to get a real streamable deezer ID!
            deezer_track_id = None
            try:
                search_res = await dz_api(f"/search/track?q={urllib.parse.quote(f'{t_artist} {t_name}')}&limit=1")
                cands = search_res.get("result", {}).get("data", [])
                if cands:
                    dt = cands[0]
                    deezer_track_id = str(dt.get("id"))
                    songs.append(deezer_track_to_subsonic(dt))
            except Exception:
                pass
                
            if not artwork_url and item.get("artworkUrl100"):
                artwork_url = item["artworkUrl100"].replace("100x100bb", "600x600bb")

    songs.sort(key=lambda s: s.get("track", 0))

    if artwork_url:
        cover_urls[album_id] = artwork_url

    res_payload = {
        "id": album_id,
        "name": album_name or "Collection",
        "title": album_name or "Collection",
        "album": album_name or "Collection",
        "artist": album_artist or "Apple Music",
        "isDir": True,
        "coverArt": album_id,
        "songCount": len(songs),
        "duration": sum(s.get("duration", 0) for s in songs),
        "song": songs,
    }
    if songs:
        store.put("album", album_id, res_payload, 7 * 86400)
    return res_payload

async def cached_call(key: str, ttl: float, fetch):
    now = time.monotonic()
    hit = _cache.get(key)
    if hit and hit[0] > now:
        return hit[1]
    
    stored = store.get("api", key)
    if stored and stored[1] > time.time():
        _cache[key] = (now + min(900, stored[1] - time.time()), stored[0])
        return stored[0]
        
    try:
        d = await fetch()
    except HTTPException:
        if stored:
            return stored[0]
        raise
        
    store.put("api", key, d, ttl)
    if len(_cache) > 1500:
        _cache.clear()
    _cache[key] = (now + min(900, ttl), d)
    return d


async def _flush_loop():
    while True:
        await asyncio.sleep(3)
        try:
            await asyncio.to_thread(store.flush)
        except Exception as e:
            print(f"Cache flush failed: {e!r}")


@app.on_event("startup")
async def _startup():
    await asyncio.to_thread(store.purge)
    if os.getenv("REFRESH_COVERS") == "1":
        await asyncio.to_thread(refresh_covers)
    await asyncio.to_thread(trim_covers)
    asyncio.create_task(_flush_loop())
    if os.getenv("BACKFILL_COVERS") == "1":
        asyncio.create_task(backfill_covers())


@app.on_event("shutdown")
async def _shutdown():
    await asyncio.to_thread(store.flush)
    await http.aclose()


# ---------- ONE-API (DEEZER) ----------

async def _one_api_fetch(path: str, retries: int = 3):
    last = None
    for attempt in range(retries):
        try:
            r = await http.get(f"{ONE_API_URL}{path}", headers={"one-api-token": ONE_API_TOKEN})
            r.raise_for_status()
            return r.json()
        except (httpx.TransportError, httpx.HTTPStatusError) as e:
            last = e
            await asyncio.sleep(1.5 * (attempt + 1))
    raise HTTPException(502, f"One-API unreachable: {last!r}")


async def api_get(path: str, retries: int = 3):
    """One-API. Used for download links only (see dz_api for search and metadata)."""
    if "/download/" in path:            # signed links expire; "quality not found" answers should be re-checked
        return await _one_api_fetch(path, retries)
    return await cached_call(f"oneapi:{path}", 86400, lambda: _one_api_fetch(path, retries))


_deezer_down_until = 0.0


async def dz_api(path: str):
    """Search and metadata from api.deezer.com. Answers look like One-API's ({"result": ...}) so the rest of
    the code is unchanged. Cached on disk; if Deezer is unreachable an older cached answer is used."""
    async def fetch():
        global _deezer_down_until
        if time.monotonic() >= _deezer_down_until:
            for attempt in range(2):
                try:
                    r = await http.get(
                        f"{DEEZER_API}{path}",
                        headers={"x-relay-key": DEEZER_RELAY_KEY} if DEEZER_RELAY_KEY else None,
                        timeout=httpx.Timeout(10.0, connect=4.0),
                    )
                    r.raise_for_status()
                    d = r.json()
                except (httpx.TransportError, httpx.HTTPStatusError, ValueError) as e:
                    code = e.response.status_code if isinstance(e, httpx.HTTPStatusError) else 0
                    if 400 <= code < 500 and code != 429:         # a missing item, not an outage
                        raise HTTPException(404, f"Deezer answered {code} for {path}")
                    print(f"Deezer API unreachable ({e!r}); not trying it again for 2 minutes")
                    _deezer_down_until = time.monotonic() + 120
                    break
                err = d.get("error") if isinstance(d, dict) else None
                if not err:
                    return {"result": d}
                if err.get("code") == 4 and attempt == 0:     # rate limit (about 50 requests / 5 s): wait, retry once
                    await asyncio.sleep(1.5)
                    continue
                if err.get("code") == 800:                    # no such artist / album / track
                    raise HTTPException(404, "Not found on Deezer")
                print(f"Deezer API error on {path}: {err}")
                _deezer_down_until = time.monotonic() + 10
                break
        if ONE_API_CATALOG_FALLBACK:
            return await _one_api_fetch(path)
        raise HTTPException(502, "Deezer API unavailable (One-API is only used for downloads)")

    return await cached_call(f"dz:{path}", 86400, fetch)


def deezer_track_to_subsonic(t: dict) -> dict:
    t_id = f"deezer-{t.get('id')}"
    artist = t.get('artist', {}).get('name', 'Unknown Artist')
    title = t.get('title', 'Unknown Title')
    album_info = t.get('album', {})
    album = album_info.get('title', 'Deezer Album')
    album_id = f"deezer-album-{album_info.get('id', '0')}"

    track_mapping[t_id] = {
        "artist": artist, 
        "title": title, 
        "album": album,
        "albumId": album_id,
        "duration": t.get('duration', 0), 
        "track": t.get('track_position', 1),
        "deezer_id": str(t.get('id'))
    }
    
    artwork = album_info.get('cover_big') or album_info.get('cover_medium') or album_info.get('cover_xl') or ''
    if artwork:
        cover_urls[t_id] = artwork
        cover_urls[album_id] = artwork

    return {
        "id": t_id,
        "title": title,
        "artist": artist,
        "album": album,
        "albumId": album_id,
        "duration": t.get('duration', 0),
        "track": t.get('track_position', 1),
        "isDir": False,
        "type": "music",
        "suffix": "mp3",
        "contentType": "audio/mpeg",
        "coverArt": album_id
    }


# ---------- ITUNES HELPERS (FOR PLAYLISTS/ALBUMS) ----------

async def itunes_lookup(ttl: int = 86400, **params):
    key = "lookup:" + "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    async def fetch():
        r = await http.get(f"{ITUNES_URL}/lookup", params=params, headers=ITUNES_HEADERS)
        r.raise_for_status()
        return r.json().get("results", [])
    return await cached_call(key, ttl, fetch)


async def itunes_search(kind: str, query: str, limit: int = 10):
    cache_key = f"itunes_search:{kind}:{query.lower().strip()}:{limit}"
    async def fetch():
        entity_map = {"album": "album", "playlist": "album", "artist": "allArtist"}
        entity = entity_map.get(kind, "album")
        r = await http.get(
            f"{ITUNES_URL}/search",
            params={"term": query, "entity": entity, "limit": limit},
            headers=ITUNES_HEADERS,
        )
        r.raise_for_status()
        return r.json().get("results", [])
    return await cached_call(cache_key, 86400, fetch)


def itunes_album_to_subsonic(t: dict) -> dict:
    album_id = f"itunes-album-{t.get('collectionId')}"
    artist = t.get('artistName', 'Unknown Artist')
    album = t.get('collectionName', 'iTunes Album')
    album_cache[album_id] = {"id": album_id, "name": album, "artist": artist, "collectionId": t.get('collectionId')}

    artwork = t.get('artworkUrl100', '').replace('100x100bb', '600x600bb')
    if artwork:
        cover_urls[album_id] = artwork

    return {
        "id": album_id,
        "name": album,
        "title": album,
        "album": album,
        "artist": artist,
        "isDir": True,
        "coverArt": album_id,
        "songCount": t.get('trackCount', 0),
    }


def itunes_playlist_to_subsonic(p: dict) -> dict:
    pid = f"itunes-playlist-{p.get('collectionId') or p.get('artistId')}"
    title = f"[Playlist] {p.get('collectionName') or p.get('artistName', 'iTunes Playlist')}"
    artist = p.get('artistName', 'Apple Music')
    playlist_cache[pid] = {"id": pid, "name": title, "collectionId": p.get('collectionId')}
    
    artwork = (p.get('artworkUrl100') or '').replace('100x100bb', '600x600bb')
    if artwork:
        cover_urls[pid] = artwork

    return {
        "id": pid,
        "name": title,
        "title": title,
        "album": title,
        "artist": artist,
        "isDir": True,
        "coverArt": pid,
        "songCount": p.get('songCount', p.get('trackCount', 0)),
    }


def deezer_album_to_subsonic(a: dict) -> dict:
    album_id = f"deezer-album-{a.get('id')}"
    artist = (a.get("artist") or {}).get("name", "Unknown Artist")
    title = a.get("title", "Album")
    cover = a.get("cover_big") or a.get("cover_medium") or a.get("cover_xl")
    if cover:
        cover_urls[album_id] = cover
    out = {"id": album_id, "name": title, "title": title, "album": title, "artist": artist,
           "isDir": True, "songCount": a.get("nb_tracks", 0)}
    if cover:
        out["coverArt"] = album_id
    return out


def deezer_playlist_to_subsonic(p: dict) -> dict:
    pid = f"deezer-playlist-{p.get('id')}"
    title = f"[Playlist] {p.get('title', 'Playlist')}"
    cover = p.get("picture_big") or p.get("picture_medium") or p.get("picture_xl")
    if cover:
        cover_urls[pid] = cover
    out = {"id": pid, "name": title, "title": title, "album": title,
           "artist": (p.get("creator") or p.get("user") or {}).get("name") or "Deezer",
           "isDir": True, "songCount": p.get("nb_tracks", 0)}
    if cover:
        out["coverArt"] = pid
    return out


def norm(x) -> str:
    return "".join(c for c in (x or "").lower() if c.isalnum())


def tkey(title) -> str:
    return norm(re.sub(r"[\(\[].*?[\)\]]", "", title or "")) or norm(title)


def similar_name(a: str, b: str) -> bool:
    return a == b or (len(a) > 6 and len(b) > 6 and (a in b or b in a))


def _count(params: dict, name: str, default: int = 20) -> int:
    try:
        return max(10, min(int(params.get(name, default)), 50))
    except ValueError:
        return default


def subsonic_ok(**payload):
    body = {"subsonic-response": {"status": "ok", "version": "1.16.1", **payload}}
    return Response(content=json.dumps(body), media_type="application/json")


# ---------- DOWNLOAD ENGINE ----------

def find_local(deezer_id: str):
    pattern = os.path.join(glob.escape(MUSIC_DIR), "*", "*" + glob.escape(f"[{deezer_id}].mp3"))
    hits = glob.glob(pattern)
    return hits[0] if hits else None


async def fetch_file(url: str, dest: str, attempts: int = 6):
    tmp = dest + ".part"
    for attempt in range(attempts):
        pos = os.path.getsize(tmp) if os.path.exists(tmp) else 0
        headers = {"Range": f"bytes={pos}-"} if pos else {}
        expected_total = None
        try:
            async with http.stream("GET", url, headers=headers, timeout=httpx.Timeout(120.0, connect=30.0)) as r:
                if r.status_code == 416:
                    os.replace(tmp, dest)
                    return
                if r.status_code not in (200, 206):
                    raise httpx.HTTPStatusError("bad status", request=r.request, response=r)
                cl = r.headers.get("content-length", "")
                if cl.isdigit():
                    expected_total = int(cl) + (pos if r.status_code == 206 else 0)
                mode = "ab" if (pos and r.status_code == 206) else "wb"
                with open(tmp, mode) as f:
                    # aiter_raw writes every piece as it arrives. aiter_bytes() re-chunks into 64 KB blocks, so
                    # when the connection drops, everything still buffered is lost and resume cannot work.
                    async for chunk in r.aiter_raw():
                        f.write(chunk)
            os.replace(tmp, dest)
            return
        except (httpx.TransportError, httpx.HTTPStatusError, asyncio.TimeoutError) as e:
            size = os.path.getsize(tmp) if os.path.exists(tmp) else 0
            # Some hosts always close the connection 1-2 bytes early. A file that is only a few bytes
            # short still plays, so accept it instead of retrying forever.
            if expected_total and size and 0 <= expected_total - size <= 1024:
                print(f"Download is {expected_total - size} byte(s) short of {expected_total}; accepting it")
                os.replace(tmp, dest)
                return
            print(f"Download interrupted (attempt {attempt + 1}/{attempts}): {e!r}")
            await asyncio.sleep(3 * (attempt + 1))
    raise HTTPException(502, "Download from Deezer failed after retries")


async def trigger_scan(auth_params: dict):
    try:
        await http.get(f"{NAVIDROME_URL}/rest/startScan", params=auth_params)
    except Exception as e:
        print(f"Scan trigger failed: {e!r}")


async def ensure_local(song_id: str, auth_params: dict) -> str:
    meta = track_mapping.get(song_id)
    if not meta:                                   # e.g. a play queue saved before a restart
        raw_id = song_id.replace("deezer-", "")
        if not raw_id.isdigit():
            raise HTTPException(404, f"Track mapping missing for: {song_id}")
        info = (await dz_api(f"/track/{raw_id}")).get("result") or {}
        if not info.get("id"):
            raise HTTPException(404, f"Track {raw_id} not found")
        deezer_track_to_subsonic(info)
        meta = track_mapping.get(song_id)

    deezer_id = meta.get("deezer_id") or song_id.replace("deezer-", "")
    if not deezer_id.isdigit():
        raise HTTPException(400, f"Invalid Deezer ID format: {song_id}")

    existing = find_local(deezer_id)
    if existing:
        return existing

    lock = locks.setdefault(deezer_id, asyncio.Lock())
    async with lock:
        existing = find_local(deezer_id)
        if existing:
            return existing

        qualities_to_try = list(dict.fromkeys([QUALITY if QUALITY != "FLAC" else "320", "320", "128"]))
        url = None
        for q in qualities_to_try:
            try:
                dl = await api_get(f"/track/{deezer_id}/download/{q}")
                url = (dl.get("result") or {}).get("url")
                if url:
                    print(f"Track {deezer_id}: downloading at quality {q}" + ("" if q == QUALITY else f" ({QUALITY} not available)"))
                    break
            except HTTPException:
                continue

        if not url:
            raise HTTPException(502, f"Could not find download stream for track ID {deezer_id}")

        artist, title = meta["artist"], meta["title"]
        safe_artist = "".join(x for x in artist if x.isalnum() or x in " -_") or "Unknown"
        safe_title = "".join(x for x in title if x.isalnum() or x in " -_") or "Track"
        folder = os.path.join(MUSIC_DIR, safe_artist)
        os.makedirs(folder, exist_ok=True)
        dest = os.path.join(folder, f"{safe_title} [{deezer_id}].mp3")

        print(f"Downloading {artist} - {title}")
        await fetch_file(url, dest)

        cover = None                                   # Navidrome can only show covers that are inside the file
        try:
            curl = await resolve_cover_url(song_id)
            if curl:
                cover = await fetch_cover_bytes(curl)
        except Exception as e:
            print(f"No cover to embed for {song_id}: {e!r}")

        try:
            audio = MP3(dest, ID3=ID3)
            if audio.tags is None:
                audio.add_tags()
            audio.tags.add(TIT2(encoding=3, text=title))
            audio.tags.add(TPE1(encoding=3, text=artist))
            audio.tags.add(TPE2(encoding=3, text=artist))
            if meta.get("album"):
                audio.tags.add(TALB(encoding=3, text=meta["album"]))
            if meta.get("track"):
                audio.tags.add(TRCK(encoding=3, text=str(meta["track"])))
            if cover:
                audio.tags.delall("APIC")
                audio.tags.add(APIC(encoding=3, mime=cover[1], type=3, desc="Cover", data=cover[0]))
            audio.save()
        except Exception as e:
            print(f"Tagging failed (file still saved): {e}")

        try:                                           # lyrics file next to the song (.lrc synced, .txt plain)
            lyr = await asyncio.wait_for(fetch_lyrics(artist, title, meta.get("album"), meta.get("duration", 0)), 12)
            if lyr:
                ext, text = (".lrc", lyr["lrc"]) if lyr.get("lrc") else (".txt", lyr.get("plain"))
                if text:
                    with open(os.path.splitext(dest)[0] + ext, "w", encoding="utf-8") as fh:
                        fh.write(text)
        except Exception as e:
            print(f"No lyrics file for {title}: {e!r}")

        t = asyncio.create_task(trigger_scan(auth_params))
        _bg_tasks.add(t)
        t.add_done_callback(_bg_tasks.discard)
        return dest


# ---------- ARTIST PICTURES, TOP SONGS ----------

def public_base(request: Request) -> str:
    """Address the phone uses to reach this proxy (behind Pangolin/Traefik). Override with PUBLIC_URL."""
    env = os.getenv("PUBLIC_URL", "").rstrip("/")
    if env:
        return env
    proto = request.headers.get("x-forwarded-proto") or request.url.scheme
    host = request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc
    return f"{proto.split(',')[0].strip()}://{host.split(',')[0].strip()}"


def image_url(request: Request, params: dict, cover_id: str, size: int = 600) -> str:
    """A getCoverArt URL for this proxy with the caller's own login, for clients that load artist images by URL."""
    auth = {k: params[k] for k in ("u", "t", "s", "p", "v", "c") if k in params}
    return f"{public_base(request)}/rest/getCoverArt?" + urllib.parse.urlencode({"id": cover_id, "size": size, **auth})


def resize_deezer(url: str, size) -> str:
    """Deezer's image CDN serves any square size; lists ask for small ones, headers for big ones."""
    try:
        px = min(max(int(size), 100), 1000)
    except (TypeError, ValueError):
        return url
    return re.sub(r"/(\d+)x\1-", f"/{px}x{px}-", url) if "dzcdn.net" in url else url


async def deezer_artist_lookup(name: str):
    """{id, name, picture} of the Deezer artist with this name, cached (also remembers 'not found')."""
    key = norm(name)
    hit = store.get("artist_lookup", key)
    if hit and hit[1] > time.time():
        return hit[0] or None
    result = None
    try:
        data = (await dz_api(f"/search/artist?q={urllib.parse.quote(name)}&limit=5")).get("result", {}).get("data", [])
        pick = next((a for a in data if norm(a.get("name")) == key), None) or (data[0] if len(data) == 1 else None)
        if pick:
            result = {"id": pick["id"], "name": pick.get("name"),
                      "picture": pick.get("picture_xl") or pick.get("picture_big") or pick.get("picture_medium")}
    except Exception as e:
        print(f"Artist search failed for {name!r}: {e!r}")
    if not result:                               # fall back to the artist objects inside track results
        try:
            data = (await dz_api(f"/search/track?q={urllib.parse.quote(name)}&limit=10")).get("result", {}).get("data", [])
            for t in data:
                a = t.get("artist") or {}
                if norm(a.get("name")) == key and a.get("id"):
                    result = {"id": a["id"], "name": a.get("name"),
                              "picture": a.get("picture_xl") or a.get("picture_big") or a.get("picture_medium")}
                    break
        except Exception as e:
            print(f"Artist track-search fallback failed for {name!r}: {e!r}")
    store.put("artist_lookup", key, result or {}, 30 * 86400 if result else 86400)
    return result


async def deezer_top_songs(name: str, count: int) -> list:
    info = await deezer_artist_lookup(name)
    if not info:
        return []
    tracks = []
    try:
        tracks = (await dz_api(f"/artist/{info['id']}/top?limit={min(count, 50)}")).get("result", {}).get("data", [])
    except Exception as e:
        print(f"/artist/top failed ({e!r}); falling back to a track search")
    if not tracks:
        try:
            q = urllib.parse.quote(f'artist:"{name}"')
            found = (await dz_api(f"/search/track?q={q}&limit={min(count, 50)}")).get("result", {}).get("data", [])
            tracks = [t for t in found if norm((t.get("artist") or {}).get("name")) == norm(name)]
        except Exception as e:
            print(f"Top songs search failed for {name!r}: {e!r}")
    return [deezer_track_to_subsonic(t) for t in tracks if t.get("id")][:count]


def with_image(payload: dict, request: Request, params: dict) -> dict:
    """Copy of an artist payload that also carries artistImageUrl (the login is not stored in the cache)."""
    out = dict(payload)
    if out.get("coverArt"):
        out["artistImageUrl"] = image_url(request, params, out["coverArt"])
    return out


# ---------- SAVED DEEZER PLAYLISTS + ADDING TRACKS ON THE FLY ----------
# Navidrome only knows tracks that are in the library. So:
#  - the heart on a Deezer playlist/album saves it as a read-only playlist that this proxy adds to the
#    client's Playlists list (no download; tracks are fetched when played);
#  - tracks added to a Navidrome playlist, or hearted, are downloaded first and then added by their library id.

SAVED_NS = "saved_playlists"
TEN_YEARS = 10 * 365 * 86400
MAX_ON_THE_FLY = 25                      # tracks per request, to protect the One-API quota
_playlist_sem = asyncio.Semaphore(1)     # one download-and-add job at a time


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def spawn(coro):
    t = asyncio.create_task(coro)
    _bg_tasks.add(t)
    t.add_done_callback(_bg_tasks.discard)


def auth_of(params: dict) -> dict:
    return {k: v for k, v in params.items() if k in ("u", "p", "t", "s", "v", "c")}


async def save_deezer_collection(item_id: str) -> bool:
    """Heart on a Deezer playlist or album: keep it as a read-only playlist."""
    if item_id.startswith("deezer-playlist-"):
        kind, raw = "playlist", item_id.replace("deezer-playlist-", "")
        payload = await fetch_deezer_playlist_payload(raw, item_id)
    elif item_id.startswith("deezer-album-"):
        kind, raw = "album", item_id.replace("deezer-album-", "")
        payload = await fetch_deezer_album_payload(raw, item_id)
    else:
        return False
    if not payload or not payload.get("song"):
        return False
    name = (payload.get("name") or "").replace("[Playlist] ", "", 1)
    if kind == "album":
        name = f"{payload.get('artist', '')} - {name}".strip(" -")
    key = f"{kind}-{raw}"
    store.put(SAVED_NS, key, {"key": key, "kind": kind, "raw": raw, "name": name or f"Deezer {kind}",
                              "cover": item_id, "created": _now_iso()}, TEN_YEARS)
    return True


def unsave_deezer_collection(item_id: str):
    for prefix, kind in (("deezer-playlist-", "playlist"), ("deezer-album-", "album")):
        if item_id.startswith(prefix):
            store.delete(SAVED_NS, f"{kind}-{item_id.replace(prefix, '')}")


async def virtual_playlist(vid: str, owner: str, with_songs: bool):
    key = vid.replace("dzpl-", "", 1)
    hit = store.get(SAVED_NS, key)
    if not hit:
        return None
    m = hit[0]
    payload = (await fetch_deezer_playlist_payload(m["raw"], m["cover"])) if m["kind"] == "playlist" \
        else await fetch_deezer_album_payload(m["raw"], m["cover"])
    songs = (payload or {}).get("song", [])
    out = {"id": vid, "name": m["name"], "comment": "Saved from Deezer", "owner": owner, "public": False,
           "songCount": len(songs), "duration": sum(x.get("duration", 0) for x in songs),
           "created": m["created"], "changed": m["created"], "coverArt": m["cover"]}
    if with_songs:
        out["entry"] = songs
    return out


async def navidrome_song_id(song_id: str, auth: dict):
    """Download the track if needed, wait until Navidrome has indexed it, and return its library id."""
    await ensure_local(song_id, auth)                     # also starts a library scan after a new download
    meta = track_mapping.get(song_id) or {}
    title, artist = meta.get("title"), (meta.get("artist") or "").split(",")[0]
    if not title:
        return None
    for attempt in range(15):
        try:
            res = await http.get(f"{NAVIDROME_URL}/rest/search3", params={
                **auth, "f": "json", "query": title, "songCount": 50, "albumCount": 0, "artistCount": 0})
            for s in res.json().get("subsonic-response", {}).get("searchResult3", {}).get("song", []) or []:
                sa = norm(s.get("artist"))
                if tkey(s.get("title")) == tkey(title) and (norm(artist) in sa or sa in norm(artist)):
                    return s["id"]
        except Exception as e:
            print(f"Looking for {song_id} in the library failed: {e!r}")
        if attempt in (3, 8):
            await trigger_scan({**auth, "f": "json"})
        await asyncio.sleep(4)
    return None


async def add_deezer_tracks_to_playlist(playlist_id: str, song_ids: list, auth: dict):
    async with _playlist_sem:
        for sid in song_ids:
            try:
                local_id = await navidrome_song_id(sid, auth)
                if not local_id:
                    print(f"Playlist {playlist_id}: {sid} is not in the library yet; add it again later")
                    continue
                await http.get(f"{NAVIDROME_URL}/rest/updatePlaylist", params={
                    **auth, "f": "json", "playlistId": playlist_id, "songIdToAdd": local_id})
                print(f"Playlist {playlist_id}: added {sid} as {local_id}")
            except Exception as e:
                print(f"Playlist {playlist_id}: could not add {sid}: {e!r}")


async def star_deezer_tracks(song_ids: list, auth: dict, star: bool):
    async with _playlist_sem:
        for sid in song_ids:
            try:
                if star:
                    local_id = await navidrome_song_id(sid, auth)
                else:                                     # only if it is already in the library
                    raw = sid.replace("deezer-", "")
                    local_id = await navidrome_song_id(sid, auth) if find_local(raw) else None
                if local_id:
                    await http.get(f"{NAVIDROME_URL}/rest/{'star' if star else 'unstar'}",
                                   params={**auth, "f": "json", "id": local_id})
                    print(f"{'Starred' if star else 'Unstarred'} {sid} as {local_id}")
            except Exception as e:
                print(f"Could not {'star' if star else 'unstar'} {sid}: {e!r}")


# ---------- LYRICS (LRCLIB) ----------

_LRC_TS = re.compile(r"\[(\d{1,3}):(\d{2})(?:[.:](\d{1,3}))?\]")


def parse_lrc(text: str) -> list:
    """[(start_ms, line)] from an LRC file; tag lines such as [ar:Artist] are skipped."""
    lines = []
    for raw in text.splitlines():
        stamps = _LRC_TS.findall(raw)
        if not stamps:
            continue
        body = _LRC_TS.sub("", raw).strip()
        for mm, ss, frac in stamps:
            ms = (int(mm) * 60 + int(ss)) * 1000
            if frac:
                ms += int(frac.ljust(3, "0")[:3])
            lines.append((ms, body))
    lines.sort(key=lambda x: x[0])
    return lines


def _clean_title(t: str) -> str:
    return re.sub(r"\s*[\(\[].*?[\)\]]", "", t).split(" - ")[0].strip() or t


async def fetch_lyrics(artist: str, title: str, album=None, duration: int = 0):
    """{"lrc": synced text | None, "plain": text | None} from LRCLIB, cached (also remembers 'none found')."""
    first = (artist or "").split(",")[0].strip()
    key = f"{norm(first)}|{tkey(title)}"
    hit = store.get("lyrics", key)
    if hit and hit[1] > time.time():
        return hit[0] or None

    def pack(d: dict):
        if d.get("instrumental") and not (d.get("syncedLyrics") or d.get("plainLyrics")):
            return None
        out = {"lrc": d.get("syncedLyrics") or None, "plain": d.get("plainLyrics") or None}
        return out if (out["lrc"] or out["plain"]) else None

    result, failed = None, False
    try:
        tmo = httpx.Timeout(10.0, connect=5.0)
        for q in ({"artist_name": first, "track_name": title, "album_name": album, "duration": duration},
                  {"artist_name": first, "track_name": _clean_title(title), "duration": duration}):
            r = await http.get(f"{LRCLIB_URL}/api/get", params={k: v for k, v in q.items() if v},
                               headers=LYRICS_HEADERS, timeout=tmo)
            if r.status_code == 200:
                result = pack(r.json())
                if result:
                    break
            elif r.status_code != 404:
                failed = True
                break
        if not result and not failed:
            r = await http.get(f"{LRCLIB_URL}/api/search", headers=LYRICS_HEADERS, timeout=tmo,
                               params={"track_name": _clean_title(title), "artist_name": first})
            if r.status_code == 200:
                cands = [c for c in r.json() if c.get("syncedLyrics") or c.get("plainLyrics")]
                if cands:
                    gap = lambda c: abs((c.get("duration") or 0) - duration) if duration else 0
                    best = min(cands, key=lambda c: (gap(c) > 5, 0 if c.get("syncedLyrics") else 1, gap(c)))
                    if gap(best) <= 15 or not duration:
                        result = pack(best)
            elif r.status_code != 404:
                failed = True
    except Exception as e:
        print(f"Lyrics lookup failed for {artist} - {title}: {e!r}")
        failed = True
    if not failed:                                     # do not remember network problems
        store.put("lyrics", key, result or {}, 90 * 86400 if result else 3 * 86400)
    return result


def structured_lyrics(lyr: dict, artist: str, title: str):
    base = {"displayArtist": artist, "displayTitle": title, "lang": "xxx", "offset": 0}
    if lyr.get("lrc"):
        lines = parse_lrc(lyr["lrc"])
        if lines:
            return {**base, "synced": True, "line": [{"start": ms, "value": v} for ms, v in lines]}
    if lyr.get("plain"):
        return {**base, "synced": False, "line": [{"value": ln} for ln in lyr["plain"].splitlines()]}
    return None


async def lyrics_meta(params: dict):
    """artist / title / album / duration of the song a client asks lyrics for."""
    sid = params.get("id", "")
    if sid.startswith("deezer-"):
        if sid not in track_mapping:
            info = (await dz_api(f"/track/{sid.replace('deezer-', '')}")).get("result") or {}
            if info.get("id"):
                deezer_track_to_subsonic(info)
        return track_mapping.get(sid)
    res = await http.get(f"{NAVIDROME_URL}/rest/getSong", params={**params, "f": "json"})
    song = res.json().get("subsonic-response", {}).get("song") or {}
    if not song.get("title"):
        return None
    return {"artist": song.get("artist", ""), "title": song["title"], "album": song.get("album"),
            "duration": song.get("duration", 0)}


async def passthrough(endpoint: str, params: dict):
    req = http.build_request("GET", f"{NAVIDROME_URL}/rest/{endpoint}", params=params)
    res = await http.send(req, stream=True)
    headers = {k: v for k, v in res.headers.items()
               if k.lower() not in ("transfer-encoding", "connection")}
    return StreamingResponse(
        res.aiter_raw(),
        status_code=res.status_code,
        headers=headers,
        background=BackgroundTask(res.aclose),
    )

# ---------- HELPER: BUILD A DEEZER PLAYLIST PAGE ----------
async def fetch_deezer_playlist_payload(playlist_id: str, album_id: str):
    cached_payload = store.get("album", album_id)
    if cached_payload and cached_payload[1] > time.time():
        return cached_payload[0]

    meta = (await dz_api(f"/playlist/{playlist_id}")).get("result", {}) or {}
    tracks = list((meta.get("tracks") or {}).get("data", []))
    total = meta.get("nb_tracks") or len(tracks)
    while len(tracks) < min(total, 300):            # the playlist object may carry only the first tracks
        page = (await dz_api(f"/playlist/{playlist_id}/tracks?limit=100&index={len(tracks)}")).get("result", {})
        more = [t for t in page.get("data", []) if t.get("id")]
        if not more:
            break
        tracks += more

    songs = []
    for idx, t in enumerate(tracks, 1):
        if not t.get("id"):
            continue
        t["track_position"] = idx
        song = deezer_track_to_subsonic(t)
        song["track"] = idx
        songs.append(song)

    head = deezer_playlist_to_subsonic({**meta, "id": playlist_id})
    payload = {**head, "songCount": len(songs), "duration": sum(s.get("duration", 0) for s in songs), "song": songs}
    if songs:
        store.put("album", album_id, payload, 3 * 86400)
    return payload


# ---------- HELPER: BUILD DEEZER ALBUM FROM DEEZER API ----------
async def fetch_deezer_album_payload(deezer_album_id: str, album_id: str):
    cached_payload = store.get("album", album_id)
    if cached_payload and cached_payload[1] > time.time():
        return cached_payload[0]

    try:
        res = await dz_api(f"/album/{deezer_album_id}")
        data = res.get("result", {})
        album_name = data.get("title", "Album")
        artist_name = data.get("artist", {}).get("name", "Unknown Artist")
        artwork_url = data.get("cover_medium") or data.get("cover_xl") or ""
        
        tracks_data = data.get("tracks", {}).get("data", [])
        songs = []
        for idx, t in enumerate(tracks_data, 1):
            t.setdefault("track_position", idx)
            # Ensure proper fields for deezer track conversion
            t["album"] = {"title": album_name, "id": deezer_album_id, "cover_medium": artwork_url}
            if not t.get("artist"):
                t["artist"] = {"name": artist_name}
            songs.append(deezer_track_to_subsonic(t))

        if artwork_url:
            cover_urls[album_id] = artwork_url

        res_payload = {
            "id": album_id,
            "name": album_name,
            "title": album_name,
            "album": album_name,
            "artist": artist_name,
            "isDir": True,
            "coverArt": album_id,
            "songCount": len(songs),
            "duration": sum(s.get("duration", 0) for s in songs),
            "song": songs,
        }
        if songs:
            store.put("album", album_id, res_payload, 7 * 86400)
        return res_payload
    except Exception as e:
        print(f"Failed to fetch Deezer album tracks: {e!r}")
        return None


async def fetch_cover_bytes(url: str):
    """(bytes, mime) for an image URL, using the on-disk cover cache."""
    cached = await asyncio.to_thread(read_cover, url)
    if cached:
        return cached
    r = await http.get(url, headers=ITUNES_HEADERS, timeout=httpx.Timeout(20.0, connect=8.0))
    if r.status_code != 200:
        return None
    ctype = r.headers.get("content-type", "image/jpeg")
    await asyncio.to_thread(write_cover, url, r.content, ctype)
    return r.content, ctype


def embed_cover(path: str, data: bytes, mime: str):
    audio = MP3(path, ID3=ID3)
    if audio.tags is None:
        audio.add_tags()
    audio.tags.delall("APIC")
    audio.tags.add(APIC(encoding=3, mime=mime, type=3, desc="Cover", data=data))
    audio.save()


def has_cover(path: str) -> bool:
    try:
        return bool(ID3(path).getall("APIC"))
    except Exception:
        return False


async def resolve_cover_url(item_id: str):
    """Image URL for one of our ids, looked up again if the in-memory/SQLite copy is missing."""
    url = cover_urls.get(item_id)
    if url:
        return url
    try:
        if item_id.startswith("deezer-album-"):
            d = (await dz_api(f"/album/{item_id.replace('deezer-album-', '')}")).get("result") or {}
            url = d.get("cover_big") or d.get("cover_medium") or d.get("cover_xl")
        elif item_id.startswith("deezer-playlist-"):
            d = (await dz_api(f"/playlist/{item_id.replace('deezer-playlist-', '')}")).get("result") or {}
            url = d.get("picture_big") or d.get("picture_medium") or d.get("picture_xl")
        elif item_id.startswith("deezer-artist-"):
            d = (await dz_api(f"/artist/{item_id.replace('deezer-artist-', '')}")).get("result") or {}
            url = d.get("picture_big") or d.get("picture_medium") or d.get("picture_xl")
        elif item_id.startswith("deezer-") and item_id.replace("deezer-", "").isdigit():
            album_id = (track_mapping.get(item_id) or {}).get("albumId")
            if album_id and album_id != "deezer-album-0":
                return await resolve_cover_url(album_id)
            d = ((await dz_api(f"/track/{item_id.replace('deezer-', '')}")).get("result") or {}).get("album") or {}
            url = d.get("cover_big") or d.get("cover_medium") or d.get("cover_xl")
        elif item_id.startswith(("itunes-album-", "itunes-playlist-")):
            ident = item_id.split("-")[-1]
            for item in await itunes_lookup(id=ident):
                art = (item.get("artworkUrl100") or "").replace("100x100bb", "600x600bb")
                if art:
                    url = art
                    break
    except Exception as e:
        print(f"Could not resolve cover for {item_id}: {e!r}")
        return None
    if url:
        cover_urls[item_id] = url
    return url


async def backfill_covers():
    """BACKFILL_COVERS=1: add cover art to files downloaded earlier (up to BACKFILL_MAX files per start).
    Costs about one One-API call per album, not per track."""
    limit = int(os.getenv("BACKFILL_MAX", "300"))
    pattern = re.compile(r" \[(\d+)\]\.mp3$")
    todo = []
    for folder, _, files in os.walk(MUSIC_DIR):
        for name in files:
            m = pattern.search(name)
            if m:
                todo.append((os.path.join(folder, name), m.group(1)))
    print(f"BACKFILL_COVERS: {len(todo)} downloaded files found, checking for missing covers")
    album_cover: dict = {}
    done = skipped = failed = 0
    for path, deezer_id in todo:
        if done >= limit:
            print(f"BACKFILL_COVERS: reached BACKFILL_MAX={limit}; restart to continue with the rest")
            break
        if await asyncio.to_thread(has_cover, path):
            skipped += 1
            continue
        try:
            tags = await asyncio.to_thread(lambda: ID3(path))
            key = (str(tags.get("TPE1", "")), str(tags.get("TALB", "")))
        except Exception:
            key = (path, "")
        try:
            url = album_cover.get(key) if key[1] else None
            if not url:
                url = await resolve_cover_url(f"deezer-{deezer_id}")
                await asyncio.sleep(0.4)               # be gentle with One-API
                if url and key[1]:
                    album_cover[key] = url
            cover = await fetch_cover_bytes(url) if url else None
            if not cover:
                failed += 1
                continue
            await asyncio.to_thread(embed_cover, path, cover[0], cover[1])
            done += 1
        except Exception as e:
            failed += 1
            print(f"BACKFILL_COVERS: {os.path.basename(path)}: {e!r}")
    print(f"BACKFILL_COVERS finished: {done} updated, {skipped} already had a cover, {failed} failed. "
          f"Remove BACKFILL_COVERS from the environment, then let Navidrome rescan.")


# ---------- AUTH CHECK ----------

AUTH_TTL = 300
auth_cache: dict[tuple, float] = {}


async def is_authenticated(params: dict) -> bool:
    if "u" not in params:
        return False
    keys = ("u", "p", "t", "s")
    key = tuple(params.get(k) for k in keys)
    now = time.monotonic()
    if auth_cache.get(key, 0) > now:
        return True
    try:
        r = await http.get(
            f"{NAVIDROME_URL}/rest/ping",
            params={**{k: params[k] for k in keys if k in params}, "v": "1.16.1", "c": "proxy", "f": "json"},
        )
        ok = r.json().get("subsonic-response", {}).get("status") == "ok"
    except Exception as e:
        print(f"Auth check failed: {e!r}")
        return False
    if ok:
        auth_cache[key] = now + AUTH_TTL
    return ok


# ---------- ROUTES ----------

@app.get("/rest/{endpoint}")
async def subsonic_proxy(endpoint: str, request: Request):
    if endpoint.endswith(".view"):
        endpoint = endpoint[: -len(".view")]

    params = dict(request.query_params)

    if endpoint == "ping" and "u" not in params:
        return subsonic_ok()

    if not await is_authenticated(params):
        err = {"subsonic-response": {"status": "failed", "version": "1.16.1",
                                     "error": {"code": 40, "message": "Wrong username or password"}}}
        return Response(content=json.dumps(err), media_type="application/json")

# 1. SEARCH: Populate Artists & Tracks from Deezer
    if endpoint in ("search3", "search2"):
        local_res = await http.get(f"{NAVIDROME_URL}/rest/{endpoint}", params=params)
        data = local_res.json()
        sr = data.setdefault("subsonic-response", {}).setdefault(
            "searchResult3" if endpoint == "search3" else "searchResult2", {})
        query = params.get("query", "").strip().strip('"').strip()

        if query:
            local_songs = sr.get("song", [])
            local_albums = sr.get("album", [])
            local_artists = sr.get("artist", [])

            seen_songs = {(norm(x.get("artist")), norm(x.get("title"))) for x in local_songs}
            seen_artists = {norm(x.get("name")) for x in local_artists}

            try:
                deezer_res = await dz_api(f"/search/track?q={urllib.parse.quote(query)}&limit=30")
                deezer_tracks = deezer_res.get("result", {}).get("data", [])
                extra_songs = [deezer_track_to_subsonic(t) for t in deezer_tracks]
                extra_songs = [x for x in extra_songs if (norm(x["artist"]), norm(x["title"])) not in seen_songs]
                sr["song"] = local_songs + extra_songs

                # Build artist list from Deezer results so artists appear in search!
                extra_artists = []
                for t in deezer_tracks:
                    art_info = t.get("artist", {})
                    art_name = art_info.get("name")
                    art_id = f"deezer-artist-{art_info.get('id')}"
                    if art_name and norm(art_name) not in seen_artists:
                        seen_artists.add(norm(art_name))
                        cover = art_info.get("picture_medium") or art_info.get("picture_xl")
                        if cover:
                            cover_urls[art_id] = cover
                        extra_artists.append({
                            "id": art_id,
                            "name": art_name,
                            "coverArt": art_id if cover else None,
                            "albumCount": 1
                        })
                sr["artist"] = local_artists + extra_artists
            except Exception as e:
                print(f"Deezer search failed: {e!r}")

            try:
                q = urllib.parse.quote(query)
                albums, playlists = await asyncio.gather(
                    dz_api(f"/search/album?q={q}&limit={_count(params, 'albumCount')}"),
                    dz_api(f"/search/playlist?q={q}&limit=10"),
                    return_exceptions=True,
                )
                found_albums, found_playlists = [], []
                if isinstance(albums, Exception):
                    print(f"Deezer album search failed: {albums!r}")
                else:
                    have = {(norm(x.get("artist")), tkey(x.get("name") or x.get("album"))) for x in local_albums}
                    for a_ in albums.get("result", {}).get("data", []):
                        if not a_.get("id"):
                            continue
                        item = deezer_album_to_subsonic(a_)
                        if (norm(item["artist"]), tkey(item["name"])) not in have:   # already in the library
                            found_albums.append(item)
                if isinstance(playlists, Exception):
                    print(f"Deezer playlist search failed: {playlists!r}")
                else:
                    found_playlists = [deezer_playlist_to_subsonic(p_) for p_ in playlists.get("result", {}).get("data", [])
                                       if p_.get("id")]
                sr["album"] = local_albums + found_albums + found_playlists
            except Exception as e:
                print(f"Album/playlist search failed: {e!r}")

            sr["songCount"] = len(sr.get("song", []))
            sr["albumCount"] = len(sr.get("album", []))
            sr["artistCount"] = len(sr.get("artist", []))

        return Response(content=json.dumps(data), media_type="application/json")
        
    # 1g. LYRICS: Navidrome's own (embedded / .lrc files) first, then LRCLIB
    if endpoint == "getLyricsBySongId" and params.get("f") == "json":
        sid = params.get("id", "")
        if not sid.startswith("deezer-"):
            try:
                nav = await http.get(f"{NAVIDROME_URL}/rest/getLyricsBySongId", params=params)
                found = nav.json().get("subsonic-response", {}).get("lyricsList", {}).get("structuredLyrics")
                if found:
                    return Response(content=nav.content, media_type="application/json")
            except Exception:
                pass
        entry = None
        try:
            meta = await lyrics_meta(params)
            if meta:
                lyr = await fetch_lyrics(meta["artist"], meta["title"], meta.get("album"), meta.get("duration", 0))
                if lyr:
                    entry = structured_lyrics(lyr, meta["artist"], meta["title"])
        except Exception as e:
            print(f"Lyrics for {sid} failed: {e!r}")
        body = {"subsonic-response": {"status": "ok", "version": "1.16.1", "openSubsonic": True,
                                      "lyricsList": {"structuredLyrics": [entry] if entry else []}}}
        return Response(content=json.dumps(body), media_type="application/json")

    if endpoint == "getLyrics" and params.get("title") and params.get("f") == "json":
        lyr = await fetch_lyrics(params.get("artist", ""), params["title"])
        text = None
        if lyr:
            text = lyr.get("plain") or "\n".join(v for _, v in parse_lrc(lyr.get("lrc") or ""))
        if text:
            return subsonic_ok(lyrics={"artist": params.get("artist", ""), "title": params["title"], "value": text})

    # 1f. PLAYLISTS AND FAVOURITES for Deezer items
    qp = request.query_params
    if endpoint in ("star", "unstar"):
        dz_collections = [a for a in qp.getlist("albumId") if a.startswith(("deezer-playlist-", "deezer-album-"))]
        dz_songs = [i for i in qp.getlist("id") if i.startswith("deezer-")]
        if dz_collections or dz_songs:
            for a in dz_collections:
                if endpoint == "star":
                    if not await save_deezer_collection(a):
                        print(f"Could not save {a} as a playlist")
                else:
                    unsave_deezer_collection(a)
            if dz_songs:
                spawn(star_deezer_tracks(dz_songs[:MAX_ON_THE_FLY], auth_of(params), endpoint == "star"))
            rest = [(k, v) for k, v in qp.multi_items()
                    if not (k == "albumId" and v.startswith(("deezer-playlist-", "deezer-album-")))
                    and not (k == "id" and v.startswith("deezer-"))]
            if any(k in ("id", "albumId", "artistId") for k, _ in rest):
                try:
                    await http.get(f"{NAVIDROME_URL}/rest/{endpoint}", params=rest)
                except Exception as e:
                    print(f"{endpoint}: Navidrome part failed: {e!r}")
            return subsonic_ok()

    if endpoint == "getPlaylists" and params.get("f") == "json":
        try:
            nav = await http.get(f"{NAVIDROME_URL}/rest/getPlaylists", params=params)
            data = nav.json()
        except Exception as e:
            print(f"getPlaylists: Navidrome failed: {e!r}")
            data = {"subsonic-response": {"status": "ok", "version": "1.16.1"}}
        node = data.setdefault("subsonic-response", {}).setdefault("playlists", {})
        lst = node.get("playlist", []) or []
        for key in sorted(store.items(SAVED_NS)):
            try:
                v = await virtual_playlist(f"dzpl-{key}", params.get("u", ""), with_songs=False)
                if v:
                    lst.append(v)
            except Exception as e:
                print(f"Saved playlist {key} could not be loaded: {e!r}")
        node["playlist"] = lst
        return Response(content=json.dumps(data), media_type="application/json")

    if endpoint == "getPlaylist" and params.get("id", "").startswith("dzpl-"):
        v = await virtual_playlist(params["id"], params.get("u", ""), with_songs=True)
        if v:
            return subsonic_ok(playlist=v)
        raise HTTPException(404, "Playlist not found")

    if endpoint == "deletePlaylist" and params.get("id", "").startswith("dzpl-"):
        store.delete(SAVED_NS, params["id"].replace("dzpl-", "", 1))
        return subsonic_ok()

    if endpoint == "updatePlaylist":
        pid = params.get("playlistId", "")
        if pid.startswith("dzpl-"):
            return subsonic_ok()                      # saved Deezer playlists are read-only
        dz_add = [i for i in qp.getlist("songIdToAdd") if i.startswith("deezer-")]
        if dz_add:
            spawn(add_deezer_tracks_to_playlist(pid, dz_add[:MAX_ON_THE_FLY], auth_of(params)))
            rest = [(k, v) for k, v in qp.multi_items() if not (k == "songIdToAdd" and v.startswith("deezer-"))]
            if any(k in ("name", "comment", "public", "songIdToAdd", "songIndexToRemove") for k, _ in rest):
                try:
                    await http.get(f"{NAVIDROME_URL}/rest/updatePlaylist", params=rest)
                except Exception as e:
                    print(f"updatePlaylist: Navidrome part failed: {e!r}")
            return subsonic_ok()

    if endpoint == "createPlaylist" and not params.get("playlistId"):
        dz_songs = [i for i in qp.getlist("songId") if i.startswith("deezer-")]
        if dz_songs:
            rest = [(k, v) for k, v in qp.multi_items()
                    if not (k == "songId" and v.startswith("deezer-")) and k != "f"] + [("f", "json")]
            try:
                nav = await http.get(f"{NAVIDROME_URL}/rest/createPlaylist", params=rest)
                new_id = (nav.json().get("subsonic-response", {}).get("playlist") or {}).get("id")
            except Exception as e:
                print(f"createPlaylist: Navidrome failed: {e!r}")
                new_id, nav = None, None
            if new_id:
                spawn(add_deezer_tracks_to_playlist(new_id, dz_songs[:MAX_ON_THE_FLY], auth_of(params)))
                return Response(content=nav.content, media_type="application/json")

    # 1c'. LIBRARY ARTIST PICTURES: Navidrome first; if it has none (its image sources are blocked), use Deezer's
    if endpoint == "getCoverArt" and params.get("id", "").startswith("ar-"):
        art_id = params["id"]
        try:
            nav = await http.get(f"{NAVIDROME_URL}/rest/getCoverArt", params=params, timeout=httpx.Timeout(15.0, connect=5.0))
            if nav.status_code == 200 and nav.headers.get("content-type", "").startswith("image"):
                return Response(content=nav.content, media_type=nav.headers["content-type"],
                                headers={"Cache-Control": "public, max-age=86400"})
        except Exception as e:
            print(f"Navidrome artist cover failed: {e!r}")
        url = cover_urls.get(art_id)
        if not url:
            try:
                info_res = await http.get(f"{NAVIDROME_URL}/rest/getArtist", params={
                    **{k: v for k, v in params.items() if k in ("u", "p", "t", "s", "v", "c")},
                    "f": "json", "id": art_id.replace("ar-", "", 1)})
                name = info_res.json().get("subsonic-response", {}).get("artist", {}).get("name")
            except Exception:
                name = None
            info = await deezer_artist_lookup(name) if name else None
            if info and info.get("picture"):
                url = info["picture"]
                cover_urls[art_id] = url
        if url:
            url = resize_deezer(url, params.get("size"))
            cached = await asyncio.to_thread(read_cover, url)
            if not cached:
                cached = await fetch_cover_bytes(url)
            if cached:
                return Response(content=cached[0], media_type=cached[1], headers={"Cache-Control": "public, max-age=604800"})
        raise HTTPException(404, "No artist picture")

    # 1d'. ARTIST INFO: picture URLs that go through this proxy (the phone cannot reach Deezer's image servers)
    if endpoint in ("getArtistInfo2", "getArtistInfo") and params.get("f") == "json":
        key = "artistInfo2" if endpoint.endswith("2") else "artistInfo"
        aid = params.get("id", "")
        cover_id = aid if aid.startswith(("ar-", "deezer-artist-")) else f"ar-{aid}"
        images = {"smallImageUrl": image_url(request, params, cover_id, 160),
                  "mediumImageUrl": image_url(request, params, cover_id, 320),
                  "largeImageUrl": image_url(request, params, cover_id, 800)}
        if aid.startswith("deezer-artist-"):
            return subsonic_ok(**{key: {"biography": "", "similarArtist": [], **images}})
        try:
            nav = await http.get(f"{NAVIDROME_URL}/rest/{endpoint}", params={**params, "f": "json"})
            data = nav.json()
            node = data.setdefault("subsonic-response", {}).setdefault(key, {})
            node.update(images)
            return Response(content=json.dumps(data), media_type="application/json")
        except Exception as e:
            print(f"{endpoint}: Navidrome failed ({e!r}), returning images only")
            return subsonic_ok(**{key: images})

    # 1e'. TOP SONGS: Navidrome's list (library tracks only) first, then the artist's top tracks from Deezer
    if endpoint == "getTopSongs" and params.get("artist") and params.get("f") == "json":
        name = params["artist"]
        count = max(1, min(int(params.get("count", 50) or 50), 50))
        local_songs = []
        try:
            nav = await http.get(f"{NAVIDROME_URL}/rest/getTopSongs", params={**params, "f": "json"})
            local_songs = nav.json().get("subsonic-response", {}).get("topSongs", {}).get("song", []) or []
        except Exception:
            pass
        remote = []
        cached = store.get("top_songs", norm(name))
        if cached and cached[1] > time.time():
            remote = cached[0]
        else:
            remote = await deezer_top_songs(name, 50)
            if remote:
                store.put("top_songs", norm(name), remote, 12 * 3600)
        seen = {(norm(x.get("artist")), tkey(x.get("title"))) for x in local_songs}
        merged = local_songs + [x for x in remote if (norm(x.get("artist")), tkey(x.get("title"))) not in seen]
        if merged:
            return subsonic_ok(topSongs={"song": merged[:count]})

    # 1d. GETARTIST: Intercept artist requests and fetch full albums from Deezer/iTunes
    if endpoint == "getArtist":
        artist_id = params.get("id", "")
        
        cached_payload = store.get("artist_payload", artist_id)
        if cached_payload and cached_payload[1] > time.time():
            return subsonic_ok(artist=with_image(cached_payload[0], request, params))

        artist_name = "Unknown Artist"
        if artist_id.startswith("deezer-artist-"):
            art_num = artist_id.replace("deezer-artist-", "")
            try:
                res = await dz_api(f"/artist/{art_num}")
                artist_name = res.get("result", {}).get("name", "Unknown Artist")
            except Exception:
                pass

        # Fallback to local Navidrome search or track mapping if name not found
        nav_albums = []
        try:
            nav_res = await http.get(f"{NAVIDROME_URL}/rest/getArtist", params={**params, "f": "json"})
            nav_data = nav_res.json().get("subsonic-response", {}).get("artist", {})
            if isinstance(nav_data, dict):
                if artist_name == "Unknown Artist":
                    artist_name = nav_data.get("name", "Unknown Artist")
                nav_albums = nav_data.get("album", [])
        except Exception:
            pass

        # Fetch full artist albums from Deezer
        albums = []
        seen_albums = set()
        try:
            if artist_name != "Unknown Artist":
                d_res = await dz_api(f"/search/album?q={urllib.parse.quote(artist_name)}&limit=50")
                for d_album in d_res.get("result", {}).get("data", []):
                    d_art_name = d_album.get("artist", {}).get("name", "")
                    if norm(d_art_name) == norm(artist_name) or artist_name.lower() in d_art_name.lower():
                        alb_id = f"deezer-album-{d_album.get('id')}"
                        alb_title = d_album.get("title", "Album")
                        if norm(alb_title) not in seen_albums:
                            seen_albums.add(norm(alb_title))
                            cover = d_album.get("cover_medium") or d_album.get("cover_xl")
                            if cover:
                                cover_urls[alb_id] = cover
                            albums.append({
                                "id": alb_id,
                                "name": alb_title,
                                "title": alb_title,
                                "album": alb_title,
                                "artist": artist_name,
                                "isDir": True,
                                "coverArt": alb_id if cover else None,
                                "songCount": d_album.get("nb_tracks", 0)
                            })
        except Exception as e:
            print(f"Deezer artist albums fetch failed: {e!r}")

        # Merge with any local albums found
        if nav_albums:
            have = {norm(a.get("name")) for a in albums}
            for na in nav_albums:
                if norm(na.get("name")) not in have:
                    albums.append(na)

        artist_cover = cover_urls.get(artist_id)
        if not artist_cover:
            artist_cover = next((cover_urls.get(a["coverArt"]) for a in albums
                                 if a.get("coverArt") and cover_urls.get(a["coverArt"])), None)
        if artist_cover:
            cover_urls[artist_id] = artist_cover

        res_payload = {
            "id": artist_id,
            "name": artist_name,
            "coverArt": artist_id if artist_cover else None,
            "albumCount": len(albums),
            "album": albums
        }

        if albums:
            store.put("artist_payload", artist_id, res_payload, 6 * 3600)
            return subsonic_ok(artist=with_image(res_payload, request, params))
        
    # 2. GETSONG handling for Deezer IDs
    if endpoint == "getSong" and params.get("id", "").startswith("deezer-"):
        song_id = params["id"]
        meta = track_mapping.get(song_id, {"artist": "Unknown", "title": "Track"})
        dummy = {"subsonic-response": {
            "status": "ok", "version": "1.16.1",
            "song": {"id": song_id, "title": meta["title"], "artist": meta["artist"],
                     "album": meta.get("album") or "Deezer Track", "duration": meta.get("duration", 0),
                     "albumId": meta.get("albumId"), "coverArt": meta.get("albumId")},
        }}
        return Response(content=json.dumps(dummy), media_type="application/json")

    # 3. STREAM & DOWNLOAD for Deezer IDs
    if endpoint in ("stream", "download") and params.get("id", "").startswith("deezer-"):
        song_id = params["id"]
        auth_params = {k: v for k, v in params.items() if k in ["u", "p", "t", "s", "v", "c", "f"]}
        try:
            path = await ensure_local(song_id, auth_params)
            return FileResponse(path, media_type="audio/mpeg")
        except Exception as e:
            print(f"[STREAM CRITICAL EXCEPTION] Failed for song {song_id}: {e!r}")
            traceback.print_exc()
            raise HTTPException(502, f"Stream preparation failed: {e!r}")
    if endpoint == "getAlbum":
        target_id = params.get("id", "")
        
        if target_id.startswith("deezer-album-"):
            deezer_album_id = target_id.replace("deezer-album-", "")
            res_payload = await fetch_deezer_album_payload(deezer_album_id, target_id)
            if res_payload:
                return subsonic_ok(album=res_payload)

        if target_id.startswith("deezer-playlist-"):
            res_payload = await fetch_deezer_playlist_payload(target_id.replace("deezer-playlist-", ""), target_id)
            if res_payload:
                return subsonic_ok(album=res_payload)

        if target_id.startswith(("itunes-album-", "itunes-playlist-")):
            collection_id = target_id.replace("itunes-album-", "").replace("itunes-playlist-", "")
            res_payload = await fetch_full_deezer_album_payload(collection_id, target_id)
            return subsonic_ok(album=res_payload)
    
    # 1c. COVER ART for our own ids (deezer-... / itunes-...); library covers come from Navidrome
    if endpoint == "getCoverArt" and params.get("id", "").startswith(("deezer-", "itunes-")):
        item_id = params["id"]
        url = await resolve_cover_url(item_id)
        if not url:
            raise HTTPException(404, "No cover art found")
        url = resize_deezer(url, params.get("size"))
        headers = {"Cache-Control": "public, max-age=604800"}
        cached = await asyncio.to_thread(read_cover, url)
        if cached:
            return Response(content=cached[0], media_type=cached[1], headers=headers)
        try:
            r = await http.get(url, headers=ITUNES_HEADERS, timeout=httpx.Timeout(20.0, connect=8.0))
            if r.status_code == 200:
                ctype = r.headers.get("content-type", "image/jpeg")
                await asyncio.to_thread(write_cover, url, r.content, ctype)
                return Response(content=r.content, media_type=ctype, headers=headers)
            print(f"Cover download answered {r.status_code} for {url}")
        except Exception as e:
            print(f"Failed to fetch cover art from {url}: {e!r}")
        raise HTTPException(404, "No cover art found")

    # 4. DEFAULT PASSTHROUGH TO NAVIDROME
    return await passthrough(endpoint, params)
