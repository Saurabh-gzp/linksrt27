#!/usr/bin/env python3
"""RK Link Shortener Bot — own shortener engine + free no-key fallbacks.
Telegram polling + HTTP redirect/health server in one process. MongoDB storage.
"""
import json, os, re, secrets, string, threading, time, urllib.request, urllib.parse, urllib.error
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VERSION = "v1.0"
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "0") or 0)
PORT = int(os.environ.get("PORT", "10000"))
BASE_URL = (os.environ.get("BASE_URL") or os.environ.get("RENDER_EXTERNAL_URL") or f"http://localhost:{PORT}").rstrip("/")
UA = {"User-Agent": "Mozilla/5.0 (compatible; RKLinkShortener/1.0)"}
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)
ALIAS_RE = re.compile(r"^[A-Za-z0-9_-]{3,32}$")
RESERVED = {"health", "ping", "api", "s", "admin", "start", "help"}

# ---------------- storage ----------------
class MemoryStore:
    def __init__(self): self.links = {}
    def get(self, code): return self.links.get(code)
    def put(self, doc): self.links[doc["code"]] = doc
    def delete(self, code): self.links.pop(code, None)
    def by_owner(self, owner, limit=20):
        return sorted([d for d in self.links.values() if d.get("owner") == owner],
                      key=lambda d: d.get("created", 0), reverse=True)[:limit]
    def click(self, code):
        if code in self.links: self.links[code]["clicks"] = self.links[code].get("clicks", 0) + 1
    def count(self): return len(self.links)

class MongoStore:
    def __init__(self, uri):
        from pymongo import MongoClient
        self.col = MongoClient(uri, serverSelectionTimeoutMS=8000)["link_shortener"]["links"]
        self.col.create_index("code", unique=True)
        self.col.create_index("owner")
    def get(self, code): return self.col.find_one({"code": code}, {"_id": 0})
    def put(self, doc): self.col.replace_one({"code": doc["code"]}, doc, upsert=True)
    def delete(self, code): self.col.delete_one({"code": code})
    def by_owner(self, owner, limit=20):
        return list(self.col.find({"owner": owner}, {"_id": 0}).sort("created", -1).limit(limit))
    def click(self, code): self.col.update_one({"code": code}, {"$inc": {"clicks": 1}})
    def count(self): return self.col.count_documents({})

try:
    store = MongoStore(MONGO_URI) if MONGO_URI else MemoryStore()
    print(f"storage: {'mongodb' if MONGO_URI else 'memory'}", flush=True)
except Exception as e:
    print("mongo failed, memory fallback:", e, flush=True)
    store = MemoryStore()

def new_code():
    alphabet = string.ascii_letters + string.digits
    for _ in range(50):
        code = "".join(secrets.choice(alphabet) for _ in range(6))
        if not store.get(code):
            return code
    return "".join(secrets.choice(alphabet) for _ in range(10))

def create_link(url, owner=0, alias=None):
    code = alias or new_code()
    doc = {"code": code, "url": url, "owner": owner, "clicks": 0, "created": int(time.time())}
    store.put(doc)
    return doc

def own_url(code): return f"{BASE_URL}/s/{code}"

# ---------------- free no-key shorteners (live-tested 2027-01-01) ----------------
def _get(url, timeout=10):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()

def _post_form(url, data, timeout=10):
    req = urllib.request.Request(url, data=urllib.parse.urlencode(data).encode(),
        headers={**UA, "Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()

def _post_json(url, obj, timeout=12):
    req = urllib.request.Request(url, data=json.dumps(obj).encode(),
        headers={**UA, "Content-Type": "application/json", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()

def ext_isgd(url): return json.loads(_get(f"https://is.gd/create.php?format=json&url={urllib.parse.quote(url, safe='')}"))["shorturl"]
def ext_vgd(url): return json.loads(_get(f"https://v.gd/create.php?format=json&url={urllib.parse.quote(url, safe='')}"))["shorturl"]
def ext_tinyurl(url):
    out = _get(f"https://tinyurl.com/api-create.php?url={urllib.parse.quote(url, safe='')}")
    if not out.startswith("http"): raise ValueError(out[:80])
    return out
def ext_spoo(url): return json.loads(_post_json("https://spoo.me/api/v1/shorten", {"long_url": url}))["short_url"]
def ext_clck(url):
    out = _post_form("https://clck.ru/--", {"url": url})
    if not out.startswith("http"): raise ValueError(out[:80])
    return out
def ext_urlvanish(url):
    out = _get(f"https://urlvanish.com/api/shorten?format=simple&url={urllib.parse.quote(url, safe='')}")
    if not out.startswith("http"): raise ValueError(out[:80])
    return out
def ext_cleanuri(url): return json.loads(_post_form("https://cleanuri.com/api/v1/shorten", {"url": url}, timeout=8))["result_url"]
def ext_shrtco(url): return json.loads(_get(f"https://api.shrtco.de/v2/shorten?url={urllib.parse.quote(url, safe='')}", timeout=8))["result"]["full_short_link"]

EXTERNAL = [("is.gd", ext_isgd), ("TinyURL", ext_tinyurl), ("spoo.me", ext_spoo),
            ("clck.ru", ext_clck), ("URLVanish", ext_urlvanish), ("v.gd", ext_vgd),
            ("CleanURI", ext_cleanuri), ("shrtco.de", ext_shrtco)]

def shorten_all_external(url):
    results = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(fn, url): name for name, fn in EXTERNAL}
        for fut, name in futs.items():
            try: results[name] = fut.result(timeout=15)
            except Exception: results[name] = None
    return [(name, results.get(name)) for name, _ in EXTERNAL]

# ---------------- telegram ----------------
def tg(method, payload=None, timeout=35):
    data = json.dumps(payload or {}).encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def send(chat_id, text, buttons=None):
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if buttons: payload["reply_markup"] = {"inline_keyboard": buttons}
    try: return tg("sendMessage", payload)
    except Exception as e: print("send failed:", e, flush=True)

def esc(s): return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

pending_alias = {}   # user_id -> code
rate = {}            # user_id -> [timestamps]

def rate_ok(user_id):
    if user_id == OWNER_ID: return True
    now = time.time()
    hits = [t for t in rate.get(user_id, []) if now - t < 60]
    hits.append(now); rate[user_id] = hits
    return len(hits) <= 20

def link_buttons(code):
    return [[{"text": "🌐 All free shorteners", "callback_data": f"all:{code}"},
             {"text": "📷 QR code", "callback_data": f"qr:{code}"}],
            [{"text": "✏️ Custom alias", "callback_data": f"alias:{code}"},
             {"text": "📊 Stats", "callback_data": f"stats:{code}"},
             {"text": "🗑 Delete", "callback_data": f"del:{code}"}]]

def handle_message(msg):
    chat_id = msg["chat"]["id"]; user_id = msg["from"]["id"]
    text = (msg.get("text") or "").strip()
    if text.startswith("/start") or text.startswith("/help"):
        send(chat_id,
            "🔗 <b>Link Shortener</b>\n\n"
            "Send me any long link and I will shorten it instantly.\n"
            "You can send many links in one message too.\n\n"
            "• <b>Custom alias</b> — your own ending, like <code>/s/my-link</code>\n"
            "• <b>All free shorteners</b> — is.gd, TinyURL, spoo.me and more, in one tap\n"
            "• <b>QR code</b> and <b>click stats</b> for every link\n\n"
            "/mylinks — your links\n/stats — your total clicks")
        return
    if text.startswith("/mylinks"):
        links = store.by_owner(user_id)
        if not links: send(chat_id, "No links yet. Send me a long link to start."); return
        lines = [f"• <code>{esc(own_url(d['code']))}</code> — {d.get('clicks',0)} clicks" for d in links]
        send(chat_id, "🔗 <b>Your links</b>\n\n" + "\n".join(lines)); return
    if text.startswith("/stats"):
        links = store.by_owner(user_id, limit=500)
        send(chat_id, f"📊 You have <b>{len(links)}</b> links with <b>{sum(d.get('clicks',0) for d in links)}</b> total clicks."); return
    if user_id in pending_alias and not text.startswith("/"):
        code = pending_alias.pop(user_id)
        alias = text.strip().lstrip("/")
        doc = store.get(code)
        if not doc or doc.get("owner") != user_id:
            send(chat_id, "That link is gone. Send the long link again."); return
        if not ALIAS_RE.match(alias) or alias.lower() in RESERVED:
            send(chat_id, "Alias must be 3–32 letters, numbers, - or _. Try again from the button."); return
        if store.get(alias):
            send(chat_id, f"<code>{esc(alias)}</code> is already taken. Pick another one."); 
            pending_alias[user_id] = code; return
        store.delete(code); doc["code"] = alias; store.put(doc)
        send(chat_id, f"✅ Done!\n\n<code>{esc(own_url(alias))}</code>", link_buttons(alias)); return
    urls = URL_RE.findall(text)
    if not urls:
        send(chat_id, "Send me a link starting with http:// or https:// and I will shorten it."); return
    if not rate_ok(user_id):
        send(chat_id, "Too fast — wait a minute and try again."); return
    for url in urls[:10]:
        url = url.rstrip(").,]")
        if BASE_URL in url:
            send(chat_id, "That is already one of my short links."); continue
        doc = create_link(url, owner=user_id)
        send(chat_id, f"✅ <b>Short link ready</b>\n\n<code>{esc(own_url(doc['code']))}</code>\n\nOriginal: {esc(url[:180])}",
             link_buttons(doc["code"]))

def handle_callback(cb):
    data = cb.get("data", ""); user_id = cb["from"]["id"]; chat_id = cb["message"]["chat"]["id"]
    action, _, code = data.partition(":")
    doc = store.get(code)
    try: tg("answerCallbackQuery", {"callback_query_id": cb["id"]})
    except Exception: pass
    if not doc:
        send(chat_id, "That link no longer exists."); return
    if action == "all":
        send(chat_id, "⏳ Making your link on every free shortener…")
        rows = shorten_all_external(doc["url"])
        lines = [f"• <b>{name}</b>: <code>{esc(link)}</code>" if link else f"• <b>{name}</b>: ❌ not responding right now"
                 for name, link in rows]
        send(chat_id, "🌐 <b>Your link everywhere</b>\n\n" + "\n".join(lines) +
             f"\n\n• <b>Mine</b>: <code>{esc(own_url(code))}</code>")
    elif action == "qr":
        qr = "https://api.qrserver.com/v1/create-qr-code/?size=512x512&data=" + urllib.parse.quote(own_url(code), safe="")
        try: tg("sendPhoto", {"chat_id": chat_id, "photo": qr, "caption": own_url(code)})
        except Exception: send(chat_id, "QR failed, try again in a moment.")
    elif action == "alias":
        if doc.get("owner") != user_id: send(chat_id, "Only the link owner can rename it."); return
        pending_alias[user_id] = code
        send(chat_id, "Send the alias you want, like <code>my-link</code> (3–32 letters, numbers, - or _).")
    elif action == "stats":
        send(chat_id, f"📊 <code>{esc(own_url(code))}</code>\nClicks: <b>{doc.get('clicks',0)}</b>\nOriginal: {esc(doc['url'][:200])}")
    elif action == "del":
        if doc.get("owner") != user_id and user_id != OWNER_ID:
            send(chat_id, "Only the link owner can delete it."); return
        store.delete(code); send(chat_id, "🗑 Deleted. That short link will no longer work.")

def poll():
    offset = 0
    print("polling started", flush=True)
    while True:
        try:
            resp = tg("getUpdates", {"offset": offset, "timeout": 30,
                       "allowed_updates": ["message", "callback_query"]}, timeout=40)
            for upd in resp.get("result", []):
                offset = upd["update_id"] + 1
                try:
                    if "message" in upd: handle_message(upd["message"])
                    elif "callback_query" in upd: handle_callback(upd["callback_query"])
                except Exception as e: print("update error:", e, flush=True)
        except Exception as e:
            print("poll error:", e, flush=True); time.sleep(3)

# ---------------- http server ----------------
LANDING = """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>RK Link Shortener</title><style>body{margin:0;font-family:system-ui;background:#0b1020;color:#e8ecf8;display:grid;place-items:center;min-height:100vh}
.card{max-width:520px;padding:40px 28px;text-align:center}h1{font-size:34px;margin:0 0 10px}p{color:#9aa7c7;line-height:1.6}
a.btn{display:inline-block;margin-top:18px;background:#4f7cff;color:#fff;padding:13px 26px;border-radius:12px;text-decoration:none;font-weight:600}</style></head>
<body><div class=card><h1>🔗 RK Link Shortener</h1><p>Shorten any long link in seconds — custom alias, QR code and click stats, free and unlimited.</p>
<a class=btn href="https://t.me/">Open the Telegram bot</a></div></body></html>"""

api_rate = {}
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _send(self, code, body, ctype="application/json", extra=None):
        data = body.encode() if isinstance(body, str) else body
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        for k, v in (extra or {}).items(): self.send_header(k, v)
        self.end_headers(); self.wfile.write(data)
    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path in ("/health", "/ping"):
            return self._send(200, json.dumps({"ok": True, "version": VERSION, "links": store.count()}))
        if path == "/":
            return self._send(200, LANDING, "text/html; charset=utf-8")
        if path.startswith("/s/"):
            code = urllib.parse.unquote(path[3:]).strip("/")
            doc = store.get(code)
            if not doc: return self._send(404, "Link not found or deleted.", "text/plain")
            threading.Thread(target=store.click, args=(code,), daemon=True).start()
            return self._send(302, "", "text/plain", {"Location": doc["url"]})
        return self._send(404, json.dumps({"error": "not found"}))
    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if path != "/api/shorten":
            return self._send(404, json.dumps({"error": "not found"}))
        ip = self.client_address[0]; now = time.time()
        hits = [t for t in api_rate.get(ip, []) if now - t < 3600]; hits.append(now); api_rate[ip] = hits
        if len(hits) > 200: return self._send(429, json.dumps({"error": "rate limit"}))
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length).decode("utf-8", "replace")
        url = alias = None
        try:
            obj = json.loads(raw); url = obj.get("url"); alias = obj.get("alias")
        except Exception:
            form = urllib.parse.parse_qs(raw); url = (form.get("url") or [None])[0]; alias = (form.get("alias") or [None])[0]
        if not url or not re.match(r"https?://", url):
            return self._send(400, json.dumps({"error": "send a valid http(s) url"}))
        if alias:
            if not ALIAS_RE.match(alias) or alias.lower() in RESERVED:
                return self._send(400, json.dumps({"error": "bad alias"}))
            if store.get(alias): return self._send(409, json.dumps({"error": "alias taken"}))
        doc = create_link(url, owner=0, alias=alias)
        return self._send(201, json.dumps({"short_url": own_url(doc["code"]), "code": doc["code"], "long_url": url}))

if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"http on {PORT}, base {BASE_URL}, {VERSION}", flush=True)
    if BOT_TOKEN:
        try:
            me = tg("getMe"); print("bot:", me["result"].get("username"), flush=True)
            tg("setMyCommands", {"commands": [
                {"command": "start", "description": "Shorten a link"},
                {"command": "mylinks", "description": "Your links"},
                {"command": "stats", "description": "Your click stats"},
                {"command": "help", "description": "How it works"}]})
        except Exception as e: print("getMe failed:", e, flush=True)
        poll()
    else:
        print("no BOT_TOKEN, http only", flush=True)
        threading.Event().wait()
