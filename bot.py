#!/usr/bin/env python3
"""linksrt27 — Telegram link shortener bot.
Third-party free no-key shorteners only (is.gd, TinyURL, spoo.me, clck.ru,
URLVanish, v.gd, da.gd — all live-tested). MongoDB stores users + history.
Admin: OWNER_ID env.
"""
import json, os, re, threading, time, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VERSION = "v3.7"
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "8967004608") or 0)
PORT = int(os.environ.get("PORT", "10000"))
BASE_URL = (os.environ.get("BASE_URL") or os.environ.get("RENDER_EXTERNAL_URL")
            or f"http://localhost:{PORT}").rstrip("/")
PAGES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pages")
UA = {"User-Agent": "Mozilla/5.0 (compatible; linksrt27/2.0)"}
URL_RE = re.compile(r"https?://[^\s<>\"']+", re.I)

# ---------------- storage (MongoDB, memory fallback) ----------------
class Store:
    def __init__(self, uri):
        self.users = self.history = self.gates = self.pending = None
        self.mem_users, self.mem_history, self.mem_gates, self.mem_pending = {}, [], {}, {}
        if uri:
            from pymongo import MongoClient
            db = MongoClient(uri, serverSelectionTimeoutMS=8000)["linksrt27"]
            self.users, self.history, self.gates, self.pending = db["users"], db["history"], db["gates"], db["pending"]
            self.users.create_index("user_id", unique=True)
            self.history.create_index("user_id")
            self.history.create_index("created")
    @property
    def mongo(self): return self.users is not None
    def save_user(self, u):
        doc = {"user_id": u["id"], "name": u.get("first_name", ""),
               "username": u.get("username", ""), "last_seen": int(time.time())}
        if self.mongo:
            old = self.users.find_one({"user_id": u["id"]})
            if not old: doc["joined"] = int(time.time())
            self.users.update_one({"user_id": u["id"]}, {"$set": doc}, upsert=True)
            return old is None
        new = u["id"] not in self.mem_users
        self.mem_users[u["id"]] = doc
        return new
    HISTORY_LIMIT = 5  # per user, purani history auto-delete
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
        """Startup par har user ki history latest 5 tak saaf karo."""
        if not self.mongo: return 0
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
            return list(self.history.find({"user_id": user_id}, {"_id": 0}).sort("created", -1).limit(limit))
        return [d for d in reversed(self.mem_history) if d["user_id"] == user_id][:limit]
    def stats(self):
        today = int(time.time()) - int(time.time()) % 86400
        if self.mongo:
            return (self.users.count_documents({}), self.history.count_documents({}),
                    self.history.count_documents({"created": {"$gte": today}}))
        return (len(self.mem_users), len(self.mem_history),
                sum(1 for d in self.mem_history if d["created"] >= today))
    def save_gate(self, doc):
        if self.mongo: self.gates.replace_one({"code": doc["code"]}, doc, upsert=True)
        else: self.mem_gates[doc["code"]] = doc
    def get_gate(self, code):
        if self.mongo: return self.gates.find_one({"code": code}, {"_id": 0})
        return self.mem_gates.get(code)
    def gate_click(self, code):
        if self.mongo: self.gates.update_one({"code": code}, {"$inc": {"clicks": 1}})
        elif code in self.mem_gates: self.mem_gates[code]["clicks"] += 1
    def save_pending(self, user_id, url):
        if self.mongo:
            self.pending.replace_one({"user_id": user_id},
                {"user_id": user_id, "url": url, "created": int(time.time())}, upsert=True)
        else: self.mem_pending[user_id] = url
    def get_pending(self, user_id):
        if self.mongo:
            doc = self.pending.find_one({"user_id": user_id})
            return doc["url"] if doc else None
        return self.mem_pending.get(user_id)
    def clear_pending(self, user_id):
        if self.mongo: self.pending.delete_one({"user_id": user_id})
        else: self.mem_pending.pop(user_id, None)
    def all_user_ids(self):
        if self.mongo: return [d["user_id"] for d in self.users.find({}, {"user_id": 1})]
        return list(self.mem_users)

try:
    store = Store(MONGO_URI)
    print(f"storage: {'mongodb' if store.mongo else 'memory'}", flush=True)
    try: print("history pruned:", store.prune_all_history(), flush=True)
    except Exception as e: print("prune failed:", e, flush=True)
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
        headers={**UA, "Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()

def _post_json(url, obj, timeout=15):
    req = urllib.request.Request(url, data=json.dumps(obj).encode(),
        headers={**UA, "Content-Type": "application/json", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace").strip()

def _check(out):
    if not out.startswith("http"): raise ValueError(out[:80])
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
            try: results[name] = fut.result(timeout=35)
            except Exception: results[name] = None
    return [(name, results.get(name)) for name, _ in EXTERNAL]

# ---------------- telegram (button-based UI, Bot API 10.5) ----------------
def tg(method, payload=None, timeout=35):
    data = json.dumps(payload or {}).encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def send(chat_id, text, buttons=None, reply_keyboard=None):
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML",
               "link_preview_options": {"is_disabled": True}}
    if buttons: payload["reply_markup"] = {"inline_keyboard": buttons}
    elif reply_keyboard: payload["reply_markup"] = reply_keyboard
    try: return tg("sendMessage", payload)
    except Exception as e: print("send failed:", e, flush=True)

def edit(chat_id, message_id, text, buttons=None):
    payload = {"chat_id": chat_id, "message_id": message_id, "text": text,
               "parse_mode": "HTML", "link_preview_options": {"is_disabled": True}}
    if buttons: payload["reply_markup"] = {"inline_keyboard": buttons}
    try: return tg("editMessageText", payload)
    except Exception:
        return send(chat_id, text, buttons)

def esc(s): return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

rate = {}
pending_broadcast = set()
pending_page = {}  # user_id -> long_url waiting for category/page choice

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
    return sorted(names)

def page_path(name):
    for root, _dirs, files in os.walk(PAGES_DIR):
        if name + ".html" in files:
            return os.path.join(root, name + ".html")
    return None

def page_label(name):
    return name.replace("-", " ").replace("_", " ").title()

def make_gate_url(user_id, long_url, page):
    import secrets, string
    alphabet = string.ascii_letters + string.digits
    for _ in range(50):
        code = "".join(secrets.choice(alphabet) for _ in range(7))
        if not store.get_gate(code): break
    store.save_gate({"code": code, "long_url": long_url, "page": page,
                     "owner": user_id, "clicks": 0, "created": int(time.time())})
    return f"{BASE_URL}/pages/{page}.html?g={code}"

def rate_ok(user_id):
    if user_id == OWNER_ID: return True
    now = time.time()
    hits = [t for t in rate.get(user_id, []) if now - t < 60]
    hits.append(now); rate[user_id] = hits
    return len(hits) <= 20

# ----- menus -----
def main_menu_buttons(user_id):
    rows = [[{"text": "🔗 Shorten a Link", "callback_data": "menu:shorten"}],
            [{"text": "📄 Pages", "callback_data": "menu:pages"}],
            [{"text": "🕘 My History", "callback_data": "menu:history"},
             {"text": "❓ Help", "callback_data": "menu:help"}],
            [{"text": "🌐 Website", "url": BASE_URL}]]
    if user_id == OWNER_ID:
        rows.insert(2, [{"text": "👑 Admin Panel", "callback_data": "menu:admin"}])
    return rows

def reply_keyboard(user_id):
    rows = [[{"text": "🔗 Shorten"}, {"text": "🕘 History"}],
            [{"text": "❓ Help"}]]
    if user_id == OWNER_ID:
        rows[1].append({"text": "👑 Admin"})
    return {"keyboard": rows, "resize_keyboard": True, "is_persistent": True,
            "input_field_placeholder": "Paste a long link here…"}

HOME_TEXT = ("🔗 <b>Link Shortener</b>\n\n"
             "Send me any long link — I shorten it on <b>7 free shorteners</b> at once: "
             "is.gd, TinyURL, spoo.me, clck.ru, URLVanish, v.gd, da.gd.\n\n"
             "🛡 <b>Verification</b> — visitor verifies first, then reaches your link\n"
             "🚀 <b>Direct</b> — straight short links\n\n"
             "Tap a button or just paste a link 👇")

HELP_TEXT = ("❓ <b>How it works</b>\n\n"
             "1️⃣ Paste a long link\n"
             "2️⃣ Choose <b>Verification</b> or <b>Direct</b>\n"
             "3️⃣ Verification me page choose karo — Cloudflare ya Security Checkpoint\n"
             "4️⃣ Get short links from all 7 shorteners + QR code\n\n"
             "Commands: /start /history /help")

def home(chat_id, user_id, message_id=None):
    if message_id:
        edit(chat_id, message_id, HOME_TEXT, main_menu_buttons(user_id))
    else:
        send(chat_id, HOME_TEXT, main_menu_buttons(user_id))
        # purana reply keyboard hatane ke liye
        try: tg("sendMessage", {"chat_id": chat_id, "text": "⌨️",
                 "reply_markup": {"remove_keyboard": True}})
        except Exception: pass

def history_text(user_id):
    rows = store.user_history(user_id, limit=Store.HISTORY_LIMIT)
    if not rows:
        return "🕘 <b>My History</b>\n\nNo links yet. Tap 🔗 Shorten a Link to start."
    lines = []
    for d in rows:
        first = next(iter(d.get("results", {}).values()), "-")
        lines.append(f"• <code>{esc(first)}</code>\n  {esc(d['long_url'][:80])}")
    return "🕘 <b>My History</b>\n\n" + "\n".join(lines)

def admin_text():
    users, total, today = store.stats()
    return (f"👑 <b>Admin Panel</b>\n\n"
            f"👥 Users: <b>{users}</b>\n"
            f"🔗 Links shortened: <b>{total}</b>\n"
            f"📅 Today: <b>{today}</b>\n"
            f"🗄 Storage: {'MongoDB' if store.mongo else 'memory ⚠️'}\n"
            f"🛡 Pages: {', '.join(list_pages()) or '-'}\n"
            f"⚙️ Version: {VERSION}")

def do_shorten(chat_id, user_id, url, gate_page=None, edit_message_id=None):
    try: tg("sendChatAction", {"chat_id": chat_id, "action": "typing"})
    except Exception: pass
    wait_id = edit_message_id
    if not wait_id:
        wait = send(chat_id, "⏳ <b>Processing…</b>")
        wait_id = (wait or {}).get("result", {}).get("message_id")
    stop_anim = threading.Event()
    def animate():
        frames = ["⏳ <b>Processing.</b>\n\nSab shorteners ko link bhej raha hu…",
                  "⏳ <b>Processing..</b>\n\nShort links ban rahe hain…",
                  "⏳ <b>Processing...</b>\n\nBas thoda sa aur…"]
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
        edit(chat_id, wait_id, "⏳ <b>Processing.</b>\n\nSab shorteners ko link bhej raha hu…")
        threading.Thread(target=animate, daemon=True).start()
    rows = shorten_all(url)
    stop_anim.set()
    store.save_history(user_id, url, rows)
    ok = [(n, l) for n, l in rows if l]
    lines = [f"• <b>{n}</b>: <code>{esc(l)}</code>" if l else f"• <b>{n}</b>: ❌ not responding"
             for n, l in rows]
    buttons = []
    if ok:
        buttons.append([{"text": "📋 Copy first link", "copy_text": {"text": ok[0][1]}},
                        {"text": "📷 QR code", "callback_data": "qr:" + ok[0][1][:60]}])
    buttons.append([{"text": "🔗 Shorten another", "callback_data": "menu:shorten"},
                    {"text": "🕘 History", "callback_data": "menu:history"}])
    buttons.append([{"text": "🏠 Home", "callback_data": "menu:home"}])
    note = f"\n🛡 Page: <b>{esc(page_label(gate_page))}</b>" if gate_page else ""
    text = ("✅ <b>Your short links</b>\n\n" + "\n".join(lines) +
            f"\n\nOriginal: {esc(url[:180])}" + note)
    if wait_id:
        edit(chat_id, wait_id, text, buttons)
    else:
        send(chat_id, text, buttons)

def ask_category(chat_id, user_id, url):
    cats = [c for c in list_categories() if c == "verification"]
    if not cats:
        do_shorten(chat_id, user_id, url); return
    store.save_pending(user_id, url)
    cat_emoji = {"verification": "🛡", "recharge": "📱"}
    buttons = [[{"text": f"{cat_emoji.get(c, '📄')} {page_label(c)}", "callback_data": f"cat:{c}"}] for c in cats]
    buttons.append([{"text": "🚀 Direct", "callback_data": "cat:direct"}])
    buttons.append([{"text": "❌ Cancel", "callback_data": "menu:home"}])
    send(chat_id, "Choose a category:\n\n"
                  "🛡 <b>Verification</b> — visitor pehle verify hoga, fir asli link par jayega\n"
                  "🚀 <b>Direct</b> — seedha short link banega sab shorteners se",
         buttons)

def handle_message(msg):
    chat_id = msg["chat"]["id"]; user = msg["from"]; user_id = user["id"]
    text = (msg.get("text") or "").strip()
    try:
        if store.save_user(user) and OWNER_ID and user_id != OWNER_ID:
            send(OWNER_ID, f"🆕 New user: {esc(user.get('first_name',''))} "
                           f"(@{esc(user.get('username','-'))}, <code>{user_id}</code>)")
    except Exception as e:
        print("save_user failed:", e, flush=True)
    if user_id == OWNER_ID and user_id in pending_broadcast and not text.startswith("/"):
        pending_broadcast.discard(user_id)
        ids = [i for i in store.all_user_ids() if i != OWNER_ID]
        sent = 0
        for uid in ids:
            if send(uid, text): sent += 1
            time.sleep(0.05)
        send(chat_id, f"📢 Broadcast sent to {sent}/{len(ids)} users.",
             [[{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if text.startswith("/start") or text == "🏠 Home":
        home(chat_id, user_id); return
    if text.startswith("/help") or text == "❓ Help":
        send(chat_id, HELP_TEXT, [[{"text": "🔗 Shorten a Link", "callback_data": "menu:shorten"}],
                                  [{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if text == "🔗 Shorten":
        send(chat_id, "🔗 Paste your long link here 👇\nExample: <code>https://example.com/very/long/link</code>")
        return
    if text.startswith("/history") or text == "🕘 History":
        send(chat_id, history_text(user_id),
             [[{"text": "🔗 Shorten a Link", "callback_data": "menu:shorten"}],
              [{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if text.startswith("/admin") or text.startswith("/stats") or text == "👑 Admin":
        if user_id != OWNER_ID: send(chat_id, "Admin only."); return
        send(chat_id, admin_text(),
             [[{"text": "📢 Broadcast", "callback_data": "menu:broadcast"},
               {"text": "🔄 Refresh", "callback_data": "menu:admin"}],
              [{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if text.startswith("/broadcast"):
        if user_id != OWNER_ID: send(chat_id, "Admin only."); return
        pending_broadcast.add(user_id)
        send(chat_id, "📢 Send the broadcast message now. It will go to all users.")
        return
    urls = URL_RE.findall(text)
    if not urls:
        send(chat_id, "🔗 Send me a link starting with http:// or https://",
             [[{"text": "🏠 Home", "callback_data": "menu:home"}]])
        return
    if not rate_ok(user_id):
        send(chat_id, "Too fast — wait a minute and try again."); return
    ask_category(chat_id, user_id, urls[0].rstrip(").,]").strip())

def handle_callback(cb):
    data = cb.get("data", ""); user_id = cb["from"]["id"]
    msg = cb.get("message") or {}
    chat_id = msg.get("chat", {}).get("id"); message_id = msg.get("message_id")
    try: tg("answerCallbackQuery", {"callback_query_id": cb["id"]})
    except Exception: pass
    if data == "menu:home":
        home(chat_id, user_id, message_id)
    elif data == "menu:shorten":
        edit(chat_id, message_id,
             "🔗 <b>Shorten a Link</b>\n\nPaste your long link in the chat 👇\n"
             "Example: <code>https://example.com/very/long/link</code>",
             [[{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:history":
        edit(chat_id, message_id, history_text(user_id),
             [[{"text": "🔗 Shorten a Link", "callback_data": "menu:shorten"}],
              [{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:help":
        edit(chat_id, message_id, HELP_TEXT,
             [[{"text": "🔗 Shorten a Link", "callback_data": "menu:shorten"}],
              [{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:admin":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only."); return
        edit(chat_id, message_id, admin_text(),
             [[{"text": "📢 Broadcast", "callback_data": "menu:broadcast"},
               {"text": "🔄 Refresh", "callback_data": "menu:admin"}],
              [{"text": "⬅️ Back", "callback_data": "menu:home"}]])
    elif data == "menu:broadcast":
        if user_id != OWNER_ID:
            send(chat_id, "Admin only."); return
        pending_broadcast.add(user_id)
        edit(chat_id, message_id, "📢 Send the broadcast message now. It will go to all users.",
             [[{"text": "❌ Cancel", "callback_data": "menu:admin"}]])
    elif data == "menu:pages":
        page_emoji = {"recharge-by-gov": "📱", "instagram-ui": "📸",
                      "facebook-ui": "👍", "snapchat-ui": "👻"}
        buttons = [[{"text": "🛡 Verification", "callback_data": "pagescat:verification"}]]
        for c in list_categories():
            if c == "verification": continue
            for pg in list_pages(c):
                buttons.append([{"text": f"{page_emoji.get(pg, '📄')} {page_label(pg)}",
                                 "callback_data": f"pageshort:{pg}"}])
        buttons.append([{"text": "⬅️ Back", "callback_data": "menu:home"}])
        edit(chat_id, message_id,
             "📄 <b>Pages</b>\n\nHamare hosted pages me se choose karo — "
             "bot us page ka link short karke de dega, tum use kar sakte ho.", buttons)
    elif data.startswith("pagescat:"):
        choice = data[9:]
        pages = list_pages(choice)
        buttons = [[{"text": f"📄 {page_label(pg)}", "callback_data": f"pageshort:{pg}"}]
                   for pg in pages]
        buttons.append([{"text": "⬅️ Back", "callback_data": "menu:pages"}])
        edit(chat_id, message_id, f"<b>{esc(page_label(choice))}</b> — page choose karo:", buttons)
    elif data.startswith("pageshort:"):
        choice = data[10:]
        if choice not in list_pages():
            edit(chat_id, message_id, "Page nahi mila.",
                 [[{"text": "📄 Pages", "callback_data": "menu:pages"}]]); return
        if not rate_ok(user_id):
            send(chat_id, "Too fast — wait a minute and try again."); return
        page_url = f"{BASE_URL}/pages/{choice}.html"
        do_shorten(chat_id, user_id, page_url, gate_page=choice, edit_message_id=message_id)
    elif data.startswith("cat:"):
        choice = data[4:]
        url = store.get_pending(user_id)
        if not url:
            edit(chat_id, message_id, "That request expired. Send the link again.",
                 [[{"text": "🏠 Home", "callback_data": "menu:home"}]]); return
        if choice == "direct" or choice not in list_categories():
            store.clear_pending(user_id)
            do_shorten(chat_id, user_id, url, edit_message_id=message_id); return
        pages = list_pages(choice)
        buttons = [[{"text": f"📄 {page_label(p)}", "callback_data": f"page:{p}"}] for p in pages]
        buttons.append([{"text": "⬅️ Back", "callback_data": "menu:home"}])
        edit(chat_id, message_id,
             f"<b>{esc(page_label(choice))}</b> — choose a page:", buttons)
    elif data.startswith("page:"):
        choice = data[5:]
        url = store.get_pending(user_id)
        store.clear_pending(user_id)
        if not url:
            edit(chat_id, message_id, "That request expired. Send the link again.",
                 [[{"text": "🏠 Home", "callback_data": "menu:home"}]]); return
        if choice not in list_pages():
            do_shorten(chat_id, user_id, url, edit_message_id=message_id)
        else:
            gate = make_gate_url(user_id, url, choice)
            do_shorten(chat_id, user_id, gate, gate_page=choice, edit_message_id=message_id)
    elif data.startswith("qr:"):
        link = data[3:]
        qr = "https://api.qrserver.com/v1/create-qr-code/?size=512x512&data=" + urllib.parse.quote(link, safe="")
        try: tg("sendPhoto", {"chat_id": chat_id, "photo": qr, "caption": link})
        except Exception: send(chat_id, "QR failed, try again in a moment.")
    elif data == "history":
        edit(chat_id, message_id, history_text(user_id),
             [[{"text": "⬅️ Back", "callback_data": "menu:home"}]])

def poll():
    offset = 0
    print("polling started", flush=True)
    while True:
        try:
            resp = tg("getUpdates", {"offset": offset, "timeout": 30,
                       "allowed_updates": ["message", "callback_query"]}, timeout=40)
            for upd in resp.get("result", []):
                offset = upd["update_id"] + 1
                threading.Thread(target=_dispatch, args=(upd,), daemon=True).start()
        except Exception as e:
            print("poll error:", e, flush=True); time.sleep(3)

def _dispatch(upd):
    try:
        if "message" in upd: handle_message(upd["message"])
        elif "callback_query" in upd: handle_callback(upd["callback_query"])
    except Exception as e: print("update error:", e, flush=True)

def setup_bot_profile():
    """Commands menu, menu button, description — official Bot API methods."""
    try:
        tg("setMyCommands", {"commands": [
            {"command": "start", "description": "🏠 Home menu"},
            {"command": "history", "description": "🕘 My links"},
            {"command": "help", "description": "❓ How it works"},
            {"command": "admin", "description": "👑 Admin panel"}]})
        tg("setChatMenuButton", {"menu_button": {"type": "commands"}})
        tg("setMyDescription", {"description":
            "🔗 Send a long link, get short links from 7 free shorteners at once — "
            "is.gd, TinyURL, spoo.me, clck.ru, URLVanish, v.gd, da.gd.\n\n"
            "🛡 Verification pages bhi: visitor verify hoga, fir asli link par jayega.\n"
            "QR code + history included. Free, no sign-up."})
        tg("setMyShortDescription", {"short_description":
            "🔗 7 free shorteners in one tap + verification pages + QR"})
        print("bot profile set", flush=True)
    except Exception as e:
        print("profile setup failed:", e, flush=True)

# ---------------- http server ----------------
LANDING = """<!doctype html><html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>linksrt27 — Link Shortener Bot</title><style>body{margin:0;font-family:system-ui;background:#0b1020;color:#e8ecf8;display:grid;place-items:center;min-height:100vh}
.card{max-width:520px;padding:40px 28px;text-align:center}h1{font-size:34px;margin:0 0 10px}p{color:#9aa7c7;line-height:1.6}
a.btn{display:inline-block;margin-top:18px;background:#4f7cff;color:#fff;padding:13px 26px;border-radius:12px;text-decoration:none;font-weight:600}</style></head>
<body><div class=card><h1>🔗 linksrt27</h1><p>Send a long link, get it shortened on 7 free shorteners at once — free, no sign-up.</p>
<a class=btn href="https://t.me/cameralocation2027bot">Open the Telegram bot</a></div></body></html>"""

api_rate = {}
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _send(self, code, body, ctype="application/json"):
        data = body.encode() if isinstance(body, str) else body
        self.send_response(code); self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data))); self.end_headers()
        self.wfile.write(data)
    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path in ("/health", "/ping"):
            try: users, total, today = store.stats()
            except Exception: users = total = today = -1
            return self._send(200, json.dumps({"ok": True, "version": VERSION,
                              "users": users, "links": total, "today": today,
                              "storage": "mongodb" if store.mongo else "memory"}))
        if path == "/":
            return self._send(200, LANDING, "text/html; charset=utf-8")
        if path.startswith("/pages/") and path.endswith(".html"):
            name = urllib.parse.unquote(path[7:-5]).strip("/")
            if name not in list_pages():
                return self._send(404, "Page not found.", "text/plain")
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            target = (qs.get("to") or [""])[0]
            code = (qs.get("g") or [""])[0]
            if code:
                gate = store.get_gate(code)
                if not gate:
                    return self._send(404, "Link not found or expired.", "text/plain")
                target = gate["long_url"]
                threading.Thread(target=store.gate_click, args=(code,), daemon=True).start()
            if not re.match(r"https?://", target or ""):
                target = BASE_URL + "/"
            try:
                html = open(page_path(name), encoding="utf-8").read()
            except Exception:
                return self._send(500, "Page error.", "text/plain")
            html = html.replace('"__REDIRECT_URL__"', json.dumps(target))
            return self._send(200, html, "text/html; charset=utf-8")
        if path.startswith("/g/"):
            code = urllib.parse.unquote(path[3:]).strip("/")
            gate = store.get_gate(code)
            if not gate:
                return self._send(404, "Link not found or expired.", "text/plain")
            page = gate.get("page", "")
            if page not in list_pages():
                return self._send(404, "Page not found.", "text/plain")
            try:
                html = open(page_path(page), encoding="utf-8").read()
            except Exception:
                return self._send(500, "Page error.", "text/plain")
            threading.Thread(target=store.gate_click, args=(code,), daemon=True).start()
            html = html.replace('"__REDIRECT_URL__"', json.dumps(gate["long_url"]))
            return self._send(200, html, "text/html; charset=utf-8")
        return self._send(404, json.dumps({"error": "not found"}))
    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if path != "/api/shorten":
            return self._send(404, json.dumps({"error": "not found"}))
        ip = self.client_address[0]; now = time.time()
        hits = [t for t in api_rate.get(ip, []) if now - t < 3600]; hits.append(now); api_rate[ip] = hits
        if len(hits) > 100: return self._send(429, json.dumps({"error": "rate limit"}))
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length).decode("utf-8", "replace")
        url = None
        try: url = json.loads(raw).get("url")
        except Exception:
            url = (urllib.parse.parse_qs(raw).get("url") or [None])[0]
        if not url or not re.match(r"https?://", url):
            return self._send(400, json.dumps({"error": "send a valid http(s) url"}))
        rows = shorten_all(url)
        return self._send(200, json.dumps({"long_url": url,
                          "short_links": {n: l for n, l in rows if l}}))

if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"http on {PORT}, {VERSION}", flush=True)
    if BOT_TOKEN:
        try:
            me = tg("getMe"); print("bot:", me["result"].get("username"), flush=True)
            setup_bot_profile()
        except Exception as e: print("getMe failed:", e, flush=True)
        poll()
    else:
        print("no BOT_TOKEN, http only", flush=True)
        threading.Event().wait()
