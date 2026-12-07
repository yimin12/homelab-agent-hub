"""Slack in Socket Mode: an outbound WebSocket, so the cluster needs no public ingress. Messages in the
channels the bot is in (#agents) and DMs become events; the thread is the conversation key, so a task
dispatched from a Slack thread keeps receiving that thread's follow-ups directly (D4). Replies the Router
writes to the outbox are posted back into the same thread. Standard library only (a minimal RFC 6455
client: text frames, ping/pong, close)."""
import base64
import json
import os
import select
import socket
import ssl
import struct
import threading
import time
import urllib.parse
import urllib.request

API = "https://slack.com/api/"
PING_EVERY = 30   # seconds without any frame before we ping Slack
DEAD_AFTER = 90   # seconds without any frame (not even a pong) before the connection counts as dead
READ_TIMEOUT = 30  # a frame that stops arriving half-way also counts as dead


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

def is_external(envelope, team=None):
    """Slack Connect: the author belongs to another workspace (user_team differs from ours)."""
    payload = envelope.get("payload") or {}
    ev = payload.get("event") or {}
    ours = payload.get("team_id") or team
    theirs = ev.get("user_team")
    return bool(theirs and ours and theirs != ours)


def to_event(envelope, bot_user=None, team=None):
    """Socket Mode envelope -> (thread, sender, text, meta) for a message a person of our workspace wrote,
    else None."""
    if envelope.get("type") != "events_api" or is_external(envelope, team):
        return None
    ev = (envelope.get("payload") or {}).get("event") or {}
    # Only `message` events. An @mention in a channel also arrives as message.channels with the same ts, so
    # app_mention would be a second copy of the same message.
    if ev.get("type") != "message" or ev.get("subtype") or ev.get("bot_id"):
        return None  # edits, joins and bot posts (including our own) are not requests
    if ev.get("channel_type") not in ("channel", "group", "im"):
        return None
    if ev.get("user") == bot_user or not ev.get("text"):
        return None
    channel, ts = ev.get("channel"), ev.get("ts")
    root = ev.get("thread_ts") or ts
    text = ev["text"]
    if bot_user:
        text = text.replace(f"<@{bot_user}>", "").strip()
    return (f"slack:{channel}:{root}", f"slack:{ev.get('user')}", text,
            {"channel": channel, "ts": ts, "thread_ts": root, "channel_type": ev.get("channel_type"), "user": ev.get("user"),
             "retry_attempt": int(envelope.get("retry_attempt") or 0)})


def dedupe_key(meta):
    """One Slack message = one (channel, ts), whether it arrives once, as a retry, or twice."""
    return f"slack:{meta.get('channel')}:{meta.get('ts')}"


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


class Reader:
    """Exact-length reads over a socket with our own buffer, so we can tell "idle between frames" (wait)
    from "stalled inside a frame" (socket timeout) without a buffered file object getting confused."""

    def __init__(self, sock):
        self.sock, self.buf = sock, b""

    def _fill(self):
        chunk = self.sock.recv(65536)
        if not chunk:
            raise ConnectionError("closed by peer")
        self.buf += chunk

    def read(self, n):
        while len(self.buf) < n:
            self._fill()
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def readline(self):
        while b"\n" not in self.buf:
            self._fill()
        i = self.buf.index(b"\n") + 1
        out, self.buf = self.buf[:i], self.buf[i:]
        return out

    def wait(self, timeout):
        """True when data is ready to read (buffered, in the TLS layer, or on the socket)."""
        if self.buf or getattr(self.sock, "pending", lambda: 0)():
            return True
        return bool(select.select([self.sock], [], [], timeout)[0])


class SocketMode:
    def __init__(self, app_token, bot_token, on_event, log=print):
        self.app_token, self.bot_token, self.on_event, self.log = app_token, bot_token, on_event, log
        self.bot_user = self.team = None
        self.lock = threading.Lock()
        self.on_interactive = None  # set by the hub: button presses (block_actions), e.g. benefit reminders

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
        f = Reader(sock)
        status = f.readline()
        if b" 101 " not in status:
            raise RuntimeError(f"websocket upgrade failed: {status[:60]!r}")
        while f.readline() not in (b"\r\n", b""):
            pass
        sock.settimeout(READ_TIMEOUT)
        return sock, f

    def serve(self, sock, f, ping_every=None, dead_after=None):
        """Handle one connection until Slack closes it or asks us to reconnect. Raises TimeoutError when
        the connection goes quiet (no frame, not even a pong, for dead_after seconds): a half-open TCP
        connection would otherwise block forever and Slack would silently stop reaching us."""
        ping_every = PING_EVERY if ping_every is None else ping_every
        dead_after = DEAD_AFTER if dead_after is None else dead_after
        last = pinged = time.monotonic()
        while True:
            if not f.wait(min(ping_every, 5)):
                now = time.monotonic()
                if now - last > dead_after:
                    raise TimeoutError(f"no frames for {now - last:.0f}s")
                if now - last > ping_every and now - pinged > ping_every:
                    sock.sendall(encode_frame(b"hb", opcode=9))
                    pinged = now
                continue
            op, payload = read_frame(f)
            last = time.monotonic()
            if op == 8:
                return
            if op == 9:
                sock.sendall(encode_frame(payload, opcode=10))
                continue
            if op != 1:  # pong and others: liveness only
                continue
            env = json.loads(payload)
            if env.get("type") == "disconnect":
                return
            if env.get("type") == "interactive":
                # Ack first (Slack wants it within 3 s), then handle it off this thread: the handler calls
                # other services and Slack. A lost press is safe: the button is still there to press again.
                if env.get("envelope_id"):
                    sock.sendall(encode_frame(json.dumps({"envelope_id": env["envelope_id"]})))
                if self.on_interactive:
                    threading.Thread(target=self._interactive, args=(env.get("payload") or {},), daemon=True).start()
                continue
            if env.get("type") == "events_api" and is_external(env, self.team):
                user = ((env.get("payload") or {}).get("event") or {}).get("user")
                self.log(f"slack: ignored a message from external (Slack Connect) user {user}")
            ev = to_event(env, self.bot_user, self.team)
            if ev:
                self.on_event(*ev)  # stored first: if this raises we do not ack, and Slack retries
            if env.get("envelope_id"):
                sock.sendall(encode_frame(json.dumps({"envelope_id": env["envelope_id"]})))

    def _interactive(self, payload):
        try:
            self.on_interactive(payload)
        except Exception as err:  # noqa: BLE001 - one bad press must not take the connection down
            self.log("slack: interactive handler failed:", type(err).__name__, str(err)[:120])

    def run_forever(self):
        try:
            me = api("auth.test", self.bot_token, {})
            self.bot_user, self.team = me.get("user_id"), me.get("team_id")
        except Exception as err:  # noqa: BLE001
            self.log("slack auth.test failed:", type(err).__name__)
        backoff = 2
        while True:
            try:
                sock, f = self._connect()
                backoff = 2
                self.log("slack: connected")
                try:
                    self.serve(sock, f)
                finally:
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
