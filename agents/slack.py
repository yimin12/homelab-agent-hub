"""Slack in Socket Mode: an outbound WebSocket, so the cluster needs no public ingress. Messages in the
channels the bot is in (#agents) and DMs become events; the thread is the conversation key, so a task
dispatched from a Slack thread keeps receiving that thread's follow-ups directly (D4). Replies the Router
writes to the outbox are posted back into the same thread. Standard library only (a minimal RFC 6455
client: text frames, ping/pong, close)."""
import base64
import json
import os
import socket
import ssl
import struct
import threading
import time
import urllib.parse
import urllib.request

API = "https://slack.com/api/"


def api(method, token, payload=None, form=False):
    data = None
    headers = {"Authorization": "Bearer " + token}
    if payload is not None:
        if form:
            data = urllib.parse.urlencode(payload).encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        else:
            data = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(API + method, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.load(r)


# --- events ---------------------------------------------------------------------------------------

def to_event(envelope, bot_user=None):
    """Socket Mode envelope -> (thread, sender, text, meta) for a message a person wrote, else None."""
    if envelope.get("type") != "events_api":
        return None
    ev = (envelope.get("payload") or {}).get("event") or {}
    if ev.get("type") not in ("message", "app_mention") or ev.get("subtype") or ev.get("bot_id"):
        return None  # edits, joins and bot posts (including our own) are not requests
    if ev.get("type") == "message" and ev.get("channel_type") not in ("channel", "group", "im"):
        return None
    if ev.get("user") == bot_user or not ev.get("text"):
        return None
    channel, ts = ev.get("channel"), ev.get("ts")
    root = ev.get("thread_ts") or ts
    text = ev["text"]
    if bot_user:
        text = text.replace(f"<@{bot_user}>", "").strip()
    return (f"slack:{channel}:{root}", f"slack:{ev.get('user')}", text,
            {"channel": channel, "ts": ts, "thread_ts": root, "channel_type": ev.get("channel_type")})


def thread_target(thread):
    """slack:<channel>:<root ts> -> (channel, root ts) for posting a reply, else None."""
    parts = thread.split(":")
    return (parts[1], parts[2]) if len(parts) == 3 and parts[0] == "slack" else None


# --- minimal WebSocket client --------------------------------------------------------------------

def encode_frame(text, opcode=1):
    payload = text.encode() if isinstance(text, str) else text
    mask = os.urandom(4)
    head = bytes([0x80 | opcode])
    n = len(payload)
    if n < 126:
        head += bytes([0x80 | n])
    elif n < 65536:
        head += bytes([0x80 | 126]) + struct.pack(">H", n)
    else:
        head += bytes([0x80 | 127]) + struct.pack(">Q", n)
    return head + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload))


def read_frame(sock_file):
    """Returns (opcode, payload bytes). Server frames are unmasked; fragments are joined."""
    data, first_op = b"", None
    while True:
        b0, b1 = sock_file.read(2)
        op, fin = b0 & 0x0F, b0 & 0x80
        n = b1 & 0x7F
        if n == 126:
            n = struct.unpack(">H", sock_file.read(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", sock_file.read(8))[0]
        mask = sock_file.read(4) if b1 & 0x80 else None
        chunk = sock_file.read(n)
        if mask:
            chunk = bytes(c ^ mask[i % 4] for i, c in enumerate(chunk))
        if op >= 8:  # control frames are never fragmented
            return op, chunk
        first_op = first_op if first_op is not None else op
        data += chunk
        if fin:
            return first_op, data


class SocketMode:
    def __init__(self, app_token, bot_token, on_event, log=print):
        self.app_token, self.bot_token, self.on_event, self.log = app_token, bot_token, on_event, log
        self.bot_user = None
        self.lock = threading.Lock()

    def _connect(self):
        r = api("apps.connections.open", self.app_token, {})
        if not r.get("ok"):
            raise RuntimeError(f"apps.connections.open: {r.get('error')}")
        u = urllib.parse.urlparse(r["url"])
        raw = socket.create_connection((u.hostname, u.port or 443), timeout=30)
        sock = ssl.create_default_context().wrap_socket(raw, server_hostname=u.hostname)
        key = base64.b64encode(os.urandom(16)).decode()
        path = u.path + ("?" + u.query if u.query else "")
        sock.sendall((f"GET {path} HTTP/1.1\r\nHost: {u.hostname}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                      f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
        f = sock.makefile("rb")
        status = f.readline()
        if b" 101 " not in status:
            raise RuntimeError(f"websocket upgrade failed: {status[:60]!r}")
        while f.readline() not in (b"\r\n", b""):
            pass
        sock.settimeout(None)
        return sock, f

    def run_forever(self):
        try:
            self.bot_user = api("auth.test", self.bot_token, {}).get("user_id")
        except Exception as err:  # noqa: BLE001
            self.log("slack auth.test failed:", type(err).__name__)
        backoff = 2
        while True:
            try:
                sock, f = self._connect()
                backoff = 2
                self.log("slack: connected")
                while True:
                    op, payload = read_frame(f)
                    if op == 8:
                        break
                    if op == 9:
                        sock.sendall(encode_frame(payload, opcode=10))
                        continue
                    if op != 1:
                        continue
                    env = json.loads(payload)
                    if env.get("envelope_id"):
                        sock.sendall(encode_frame(json.dumps({"envelope_id": env["envelope_id"]})))
                    if env.get("type") == "disconnect":
                        break
                    ev = to_event(env, self.bot_user)
                    if ev:
                        self.on_event(*ev)
                sock.close()
            except Exception as err:  # noqa: BLE001 - reconnect on anything
                self.log("slack: reconnecting after", type(err).__name__)
                time.sleep(backoff)
                backoff = min(60, backoff * 2)

    def post(self, channel, text, thread_ts=None):
        payload = {"channel": channel, "text": text}
        if thread_ts:
            payload["thread_ts"] = thread_ts
        r = api("chat.postMessage", self.bot_token, payload)
        if not r.get("ok"):
            raise RuntimeError(f"chat.postMessage: {r.get('error')}")
        return r.get("ts")
