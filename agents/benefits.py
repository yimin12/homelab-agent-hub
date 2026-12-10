"""Card benefit reminders in Slack: every Friday at 22:00 New York time the hub posts one message listing
the card credits not used yet this period, the merchant offers already added to a card and not used, and
new offers that could be added. Each line has a button: 「已使用」 records the credit's remaining amount (or
marks the offer used), 「已加到卡上」 marks a new offer added. The configured finance service owns the data and handles writes; the hub only reaches its service port (8081, bearer token), never
the rest of its API.

Off unless FB_SERVICE_TOKEN and SLACK_BENEFITS_CHANNEL are set. Only users in SLACK_ALLOWED_USERS may press
the buttons; with that list unset nobody may (these are writes to financial records).

Offer titles come from third-party web pages: every string from Demo Finance API is escaped before it goes
into a Slack message, so it cannot ping a channel or disguise a link."""
import datetime
import json
import os
import re
import threading
import time
import urllib.error
import urllib.request

ACTION = "fb_benefit"
POST_WEEKDAY = 4  # Friday (Monday = 0), America/New_York
POST_HOUR = 22  # local hour, America/New_York
MAX_NEW = 10  # new offers shown; the rest are counted
MAX_BLOCKS = 48  # Slack allows 50 per message
RETRY_SECONDS = 600
CATEGORY = {"travel": "旅行", "electronics": "电子产品", "rides": "打车", "streaming": "流媒体"}
KINDS = {"credit", "merchant_offer", "account_offer", "added"}
ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
ID = re.compile(r"^[A-Za-z0-9_.:-]{1,200}$")


def esc(text):
    """Plain text for mrkdwn: no <!channel>, <@U..> or <url|label> can come through."""
    s = text if isinstance(text, str) else ""
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _is_date(value):
    if not isinstance(value, str) or not ISO_DATE.fullmatch(value):
        return False
    try:
        datetime.date.fromisoformat(value)
    except ValueError:
        return False
    return True


def money(cents):
    return f"${(cents or 0) / 100:,.2f}"


def due(days):
    if days is None:
        return "没有截止日"
    if days <= 0:
        return "今天到期"
    return f"还剩 {days} 天"


# --- time ------------------------------------------------------------------------------------------

def _second_sunday_march(y):
    d = datetime.date(y, 3, 8)
    return d + datetime.timedelta(days=(6 - d.weekday()) % 7)


def _first_sunday_november(y):
    d = datetime.date(y, 11, 1)
    return d + datetime.timedelta(days=(6 - d.weekday()) % 7)


def new_york(now=None):
    """Local New York time. zoneinfo when the image has tzdata, else the US DST rule (since 2007)."""
    now = now if now is not None else time.time()
    try:
        from zoneinfo import ZoneInfo
        return datetime.datetime.fromtimestamp(now, ZoneInfo("America/New_York")).replace(tzinfo=None)
    except Exception:  # noqa: BLE001 - no tzdata: compute it
        utc = datetime.datetime.fromtimestamp(now, datetime.timezone.utc).replace(tzinfo=None)
        y = utc.year
        start = datetime.datetime.combine(_second_sunday_march(y), datetime.time(7))  # 2:00 EST = 7:00 UTC
        end = datetime.datetime.combine(_first_sunday_november(y), datetime.time(6))  # 2:00 EDT = 6:00 UTC
        return utc + datetime.timedelta(hours=-4 if start <= utc < end else -5)


def due_today(local, last_posted):
    """Post once on POST_WEEKDAY, from POST_HOUR on (a hub that restarts later that evening still posts)."""
    return local.weekday() == POST_WEEKDAY and local.hour >= POST_HOUR and last_posted != local.date().isoformat()


# --- Demo Finance API -------------------------------------------------------------------------------

class FBError(Exception):
    pass


class Client:
    def __init__(self, url, token, timeout=10):
        self.url, self.token, self.timeout = url.rstrip("/"), token, timeout

    def _call(self, method, path, body=None):
        req = urllib.request.Request(self.url + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Authorization": "Bearer " + self.token, "Accept": "application/json",
                                              "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            try:
                d = json.loads(e.read() or b"{}")
            except ValueError:
                d = {}
            finally:
                e.close()
            return e.code, d if isinstance(d, dict) else {}
        except (urllib.error.URLError, OSError, ValueError) as e:
            raise FBError(f"Demo Finance API 连不上：{type(e).__name__}") from e

    def reminders(self):
        code, d = self._call("GET", "/service/v1/benefit-reminders")
        if code != 200 or not isinstance(d, dict):
            raise FBError(f"Demo Finance API 回答 HTTP {code}")
        return d

    def act(self, kind, item_id, on=None):
        """-> (ok, text) for the line in Slack."""
        if kind == "added":
            code, d = self._call("POST", "/service/v1/benefit-reminders/added", {"id": item_id})
        else:
            body = {"kind": kind, "id": item_id}
            if on is not None:
                body["on"] = on
            code, d = self._call("POST", "/service/v1/benefit-reminders/used", body)
        if code == 200 and d.get("ok"):
            return True, d.get("summary") or ("已加到卡上" if kind == "added" else "已记录")
        if code == 409:
            return True, "之前已经记录过了"
        if code == 404:
            return False, "Demo Finance API 里找不到这一条"
        return False, f"没记上（HTTP {code}）"


# --- message ---------------------------------------------------------------------------------------

def _days(x):
    d = x.get("days_left")
    return d if isinstance(d, int) else 10**6


def _item(n, text, label, value, primary=True):
    btn = {"type": "button", "action_id": ACTION, "text": {"type": "plain_text", "text": label}, "value": value}
    if primary:
        btn["style"] = "primary"
    return {"type": "section", "block_id": f"fbi{n}", "text": {"type": "mrkdwn", "text": text[:2900]}, "accessory": btn}


def _https(url):
    return isinstance(url, str) and url.startswith("https://") and not re.search(r"[\s<>|]", url)


def build(data):
    """Reminders -> lists of blocks, one list per Slack message (each ≤ MAX_BLOCKS). [] when nothing is left."""
    credits = [c for c in data.get("credits") or [] if isinstance(c, dict) and ID.match(str(c.get("benefit_id", "")))]
    added = [o for o in data.get("added_offers") or [] if isinstance(o, dict) and ID.match(str(o.get("id", "")))
             and o.get("kind") in ("merchant", "account")]
    new = [o for o in data.get("new_offers") or [] if isinstance(o, dict) and ID.match(str(o.get("id", "")))]
    if not (credits or added or new):
        return []
    blocks, n = [], 0
    as_of = esc(str(data.get("as_of") or ""))[:10]
    blocks.append({"type": "header", "text": {"type": "plain_text", "text": f"🦙 还没薅的福利 · {as_of}"}})
    if credits:
        date_suffix = f"|{as_of}" if _is_date(data.get("as_of")) else ""
        total = sum(c.get("remaining_cents") or 0 for c in credits)
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*卡片 credit*：{len(credits)} 项，共 {money(total)} 还没用"}})
        credits.sort(key=lambda c: (str(c.get("card_name")), _days(c), str(c.get("name"))))
        card = None
        for c in credits:
            if c.get("card_name") != card:
                card = c.get("card_name")
                blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": f"💳 {esc(card)} · {esc(c.get('issuer'))}"}]})
            n += 1
            text = (f"*{esc(c.get('name'))}*  {money(c.get('remaining_cents'))} 剩余"
                    f"（共 {money(c.get('amount_cents'))}）· {due(c.get('days_left'))}，{esc(str(c.get('period_end') or ''))[:10]} 截止")
            blocks.append(_item(n, text, "已使用", f"credit:{c['benefit_id']}{date_suffix}"))
    if added:
        blocks.append({"type": "divider"})
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*已加到卡上的 offer*：{len(added)} 条，记得用"}})
        for o in sorted(added, key=_days):
            n += 1
            kind = "merchant_offer" if o["kind"] == "merchant" else "account_offer"
            text = f"*{esc(o.get('issuer'))}* · {esc(o.get('title'))[:400]}\n{due(o.get('days_left'))}"
            blocks.append(_item(n, text, "已使用", f"{kind}:{o['id']}"))
    if new:
        blocks.append({"type": "divider"})
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*可以加的新 offer*：{len(new)} 条"}})
        shown = sorted(new, key=_days)[:MAX_NEW]
        for o in shown:
            n += 1
            issuers = ", ".join(esc(i) for i in (o.get("issuers") or []) if isinstance(i, str))
            bits = [issuers, CATEGORY.get(o.get("category"), esc(o.get("category"))), "定向" if o.get("targeted") else "",
                    due(o.get("days_left"))]
            if _https(o.get("source_url")):
                bits.append(f"<{o['source_url']}|来源>")
            text = f"{esc(o.get('title'))[:400]}\n" + " · ".join(b for b in bits if b)
            blocks.append(_item(n, text, "已加到卡上", f"added:{o['id']}", primary=False))
        if len(new) > len(shown):
            blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": f"还有 {len(new) - len(shown)} 条，在 Demo Finance API 的 Benefits 页看全部"}]})
    # Slack: at most 50 blocks per message. Later parts get a small continuation header.
    messages, cur = [], []
    for b in blocks:
        if len(cur) >= MAX_BLOCKS:
            messages.append(cur)
            cur = [{"type": "context", "elements": [{"type": "mrkdwn", "text": "（续）"}]}]
        cur.append(b)
    messages.append(cur)
    return messages


def parse_action(payload):
    """A block_actions payload for our button -> dict, else None. Everything in it is untrusted."""
    if not isinstance(payload, dict) or payload.get("type") != "block_actions":
        return None
    acts = payload.get("actions") or []
    a = acts[0] if acts and isinstance(acts[0], dict) else {}
    if a.get("action_id") != ACTION:
        return None
    kind, _, item_id = str(a.get("value") or "").partition(":")
    item_id, separator, on = item_id.partition("|")
    if kind not in KINDS or not ID.fullmatch(item_id):
        return None
    if separator and (kind != "credit" or not _is_date(on)):
        return None
    user = (payload.get("user") or {}).get("id")
    channel = (payload.get("channel") or {}).get("id")
    msg = payload.get("message") or {}
    if not (isinstance(user, str) and isinstance(channel, str) and msg.get("ts")):
        return None
    return {"kind": kind, "id": item_id, "on": on if separator else None, "user": user, "channel": channel, "ts": str(msg["ts"]),
            "block_id": a.get("block_id"), "blocks": msg.get("blocks") or []}


def mark(blocks, block_id, line):
    """The message's blocks with that item's button replaced by a result line."""
    out = []
    for b in blocks:
        if isinstance(b, dict) and b.get("block_id") == block_id and b.get("type") == "section":
            b = {k: v for k, v in b.items() if k != "accessory"}
            text = (b.get("text") or {}).get("text", "")
            b["text"] = {"type": "mrkdwn", "text": f"{text}\n{line}"[:2990]}
        out.append(b)
    return out


# --- the reminder job ------------------------------------------------------------------------------

class Reminders:
    def __init__(self, store, slack_api, bot_token, channel, client, allowed, log=print):
        self.store, self.api, self.bot, self.channel = store, slack_api, bot_token, channel
        self.client, self.allowed, self.log = client, allowed, log
        self.next_try = 0
        self.lock = threading.Lock()
        self.latest = {}  # message ts -> blocks after our last update (two quick clicks must not undo each other)

    @classmethod
    def from_env(cls, store, slack, allowed, log=print):
        token, channel = os.environ.get("FB_SERVICE_TOKEN", ""), os.environ.get("SLACK_BENEFITS_CHANNEL", "")
        if not (token and channel and slack):
            log("benefit reminders off (FB_SERVICE_TOKEN, SLACK_BENEFITS_CHANNEL and Slack are all needed)")
            return None
        url = os.environ.get("FB_SERVICE_URL", "http://finance.example.invalid:8081")
        from .slack import api
        log(f"benefit reminders on: Fridays {POST_HOUR}:00 America/New_York")
        return cls(store, api, slack.bot_token, channel, Client(url, token), allowed, log)

    def tick(self, now=None):
        now = now if now is not None else time.time()
        local = new_york(now)
        if now < self.next_try or not due_today(local, self.store.cfg("benefits_last_posted")):
            return False
        try:
            self.post(local.date().isoformat())
        except Exception as err:  # noqa: BLE001 - try again later today
            self.next_try = now + RETRY_SECONDS
            self.log("benefit reminders failed:", str(err)[:160])
            return False
        return True

    def post(self, day):
        messages = build(self.client.reminders())
        for blocks in messages:
            r = self.api("chat.postMessage", self.bot, {"channel": self.channel, "text": "还没薅的福利", "blocks": blocks,
                                                        "unfurl_links": False, "unfurl_media": False})
            if not r.get("ok"):
                raise RuntimeError(f"chat.postMessage: {r.get('error')}")
        self.store.set_cfg("benefits_last_posted", day)
        self.log(f"benefit reminders posted ({len(messages)} message(s))" if messages else "benefit reminders: nothing left to use")

    def interactive(self, payload):
        """A button press (already acked). Returns the result line, or None when it was not ours."""
        a = parse_action(payload)
        if not a:
            return None
        if self.allowed is None or a["user"] not in self.allowed:
            self.log(f"benefit reminders: press by {a['user']} ignored (not in SLACK_ALLOWED_USERS)")
            self.api("chat.postEphemeral", self.bot, {"channel": a["channel"], "user": a["user"],
                                                      "text": "抱歉，你没有权限修改这些记录。"})
            return "denied"
        try:
            ok, text = self.client.act(a["kind"], a["id"], a["on"])
        except FBError as err:
            ok, text = False, str(err)
        line = f"✅ {esc(text)} · <@{a['user']}>" if ok else f"⚠️ {esc(text)}"
        with self.lock:
            blocks = mark(self.latest.get(a["ts"], a["blocks"]), a["block_id"], line) if ok else None
            if ok:
                self.latest[a["ts"]] = blocks
                if len(self.latest) > 50:
                    self.latest.pop(next(iter(self.latest)))
                r = self.api("chat.update", self.bot, {"channel": a["channel"], "ts": a["ts"], "blocks": blocks,
                                                       "text": "还没薅的福利"})
                if not r.get("ok"):
                    self.log("benefit reminders: chat.update failed:", r.get("error"))
            else:
                self.api("chat.postEphemeral", self.bot, {"channel": a["channel"], "user": a["user"], "text": line})
        self.log(f"benefit reminders: {a['kind']} by {a['user']}: {'ok' if ok else 'failed'}")
        return line
