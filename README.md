# RK Link Shortener Bot

Telegram link-shortener bot with its own unlimited shortener engine
(`/s/<code>` on this service, stored in MongoDB) plus one-tap generation
on free no-key shorteners: is.gd, v.gd, TinyURL, spoo.me, clck.ru,
URLVanish, CleanURI, shrtco.de.

Features: custom alias, QR code, click stats, My Links, delete,
multiple links per message, public `POST /api/shorten`, `/health` for
UptimeRobot keep-alive.

Env: `BOT_TOKEN`, `MONGO_URI`, `OWNER_ID`, `PORT`, optional `BASE_URL`.
Run: `pip install -r requirements.txt && python bot.py`
