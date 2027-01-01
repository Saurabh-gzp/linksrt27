# linksrt27 — Telegram Link Shortener Bot

Send a long link to the bot, get it shortened on 7 free no-key shorteners at
once: is.gd, TinyURL, spoo.me, clck.ru, URLVanish, v.gd, da.gd.

- QR code + history for every user
- MongoDB storage (users + history), memory fallback
- Admin panel (`/admin`, `/broadcast`) for `OWNER_ID`
- `GET /health` for uptime monitors, `POST /api/shorten` JSON API

## Run

```bash
pip install -r requirements.txt
BOT_TOKEN=... MONGO_URI=... OWNER_ID=8967004608 python bot.py
```
