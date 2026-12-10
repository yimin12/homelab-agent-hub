"""Card benefit reminders (agents/benefits.py): message building, button handling, schedule, FB client."""
import datetime
import http.server
import json
import os
import socket
import struct
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp())

from agents import benefits, slack  # noqa: E402
from agents.store import Store  # noqa: E402

DATA = {
    "as_of": "2026-12-07",
    "credits": [
        {"benefit_id": "b1", "card_name": "Amex Platinum", "issuer": "Amex", "name": "Demo Comet Rides Cash", "amount_cents": 1500,
         "remaining_cents": 1500, "period_end": "2026-12-31", "days_left": 24},
        {"benefit_id": "b2", "card_name": "Amex Gold", "issuer": "Amex", "name": "Dining <!channel>", "amount_cents": 1000,
         "remaining_cents": 400, "period_end": "2026-12-31", "days_left": 24},
    ],
    "added_offers": [
        {"kind": "merchant", "id": "dc-1", "issuer": "Amex", "title": "Spend $50 at <http://evil|Delta>", "expires_on": None, "days_left": None},
        {"kind": "account", "id": "a-2", "issuer": "Chase", "title": "10% back at Hertz", "expires_on": "2026-12-10", "days_left": 3},
    ],
    "new_offers": [
        {"id": f"n{i}", "title": f"Offer {i}", "issuers": ["Amex"], "category": "travel", "targeted": i % 2 == 0,
         "expires_on": None, "days_left": 30 - i, "source_url": "https://example.com/x"} for i in range(13)
    ],
}


def texts(blocks):
    out = []
    for b in blocks:
        if b.get("text"):
            out.append(b["text"]["text"])
        for e in b.get("elements") or []:
            out.append(e.get("text", ""))
    return "\n".join(out)


class Build(unittest.TestCase):
    def test_lists_everything_with_the_right_buttons(self):
        [blocks] = benefits.build(DATA)
        self.assertEqual(blocks[0]["type"], "header")
        buttons = [b["accessory"] for b in blocks if b.get("accessory")]
        values = [x["value"] for x in buttons]
        self.assertEqual(values[:2], ["credit:b2|2026-12-07", "credit:b1|2026-12-07"])  # grouped by card name
        self.assertEqual(values[2:4], ["account_offer:a-2", "merchant_offer:dc-1"])  # soonest first, no date last
        self.assertEqual(len([v for v in values if v.startswith("added:")]), benefits.MAX_NEW)
        self.assertEqual(values[4], "added:n12")  # the new offer closest to its end comes first
        self.assertEqual({x["text"]["text"] for x in buttons}, {"已使用", "已加到卡上"})
        self.assertEqual(len({b["block_id"] for b in blocks if b.get("block_id")}), len(buttons))
        t = texts(blocks)
        self.assertIn("$15.00 剩余", t)
        self.assertIn("还有 3 条", t)
        self.assertIn("还剩 3 天", t)

    def test_escapes_third_party_text(self):
        t = texts(benefits.build(DATA)[0])
        self.assertNotIn("<!channel>", t)
        self.assertNotIn("<http://evil", t)
        self.assertIn("&lt;!channel&gt;", t)
        self.assertIn("<https://example.com/x|来源>", t)  # our own https link stays a link
        bad = dict(DATA, new_offers=[dict(DATA["new_offers"][0], source_url="javascript:x")], credits=[], added_offers=[])
        self.assertNotIn("来源", texts(benefits.build(bad)[0]))

    def test_nothing_left_posts_nothing_and_bad_ids_are_dropped(self):
        self.assertEqual(benefits.build({"as_of": "2026-12-07", "credits": [], "added_offers": [], "new_offers": []}), [])
        self.assertEqual(benefits.build({"credits": [{"benefit_id": "x y"}]}), [])

    def test_splits_into_messages_of_at_most_50_blocks(self):
        many = dict(DATA, credits=[dict(DATA["credits"][0], benefit_id=f"c{i}", card_name=f"Card {i}") for i in range(40)])
        msgs = benefits.build(many)
        self.assertGreater(len(msgs), 1)
        self.assertTrue(all(len(m) <= 50 for m in msgs))
        self.assertEqual(sum(1 for m in msgs for b in m if b.get("accessory")), 40 + 2 + benefits.MAX_NEW)


class Schedule(unittest.TestCase):
    def test_new_york_time_without_tzdata_matches_zoneinfo(self):
        for ts in (datetime.datetime(2026, 12, 8, 1, 0, tzinfo=datetime.timezone.utc).timestamp(),   # EST
                   datetime.datetime(2026, 7, 1, 0, 30, tzinfo=datetime.timezone.utc).timestamp(),   # EDT
                   datetime.datetime(2026, 3, 8, 7, 0, tzinfo=datetime.timezone.utc).timestamp()):   # DST starts
            got = benefits.new_york(ts)
            utc = datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).replace(tzinfo=None)
            self.assertIn(round((got - utc).total_seconds() / 3600), (-4, -5))
        self.assertEqual(benefits.new_york(datetime.datetime(2026, 12, 8, 1, 0, tzinfo=datetime.timezone.utc).timestamp()).hour, 20)

    def test_due_fridays_from_22h_once(self):
        d = datetime.datetime(2026, 12, 11, 21, 59)  # a Friday
        self.assertFalse(benefits.due_today(d, None))
        self.assertTrue(benefits.due_today(d.replace(hour=22), None))
        self.assertTrue(benefits.due_today(d.replace(hour=23), "2026-12-04"))
        self.assertFalse(benefits.due_today(d.replace(hour=23), "2026-12-11"))
        for day in (7, 8, 9, 10, 12, 13):  # every other weekday, even late
            self.assertFalse(benefits.due_today(d.replace(day=day, hour=23), None))


class FakeSlack:
    def __init__(self):
        self.calls = []

    def __call__(self, method, token, payload=None, form=False):
        self.calls.append((method, payload))
        return {"ok": True, "ts": "1.0"}


class FakeFB:
    def __init__(self, data=DATA, fail=False, result=(True, "Demo Comet Rides Cash $15.00 已记录")):
        self.data, self.fail, self.result, self.acts = data, fail, result, []

    def reminders(self):
        if self.fail:
            raise benefits.FBError("down")
        return self.data

    def act(self, kind, item_id, on=None):
        self.acts.append((kind, item_id, on))
        return self.result


def store():
    return Store(os.path.join(tempfile.mkdtemp(), "s.db"))


def press(value="credit:b1|2026-12-07", user="U1", blocks=None):
    blocks = blocks if blocks is not None else benefits.build(DATA)[0]
    bid = next(b["block_id"] for b in blocks if b.get("accessory", {}).get("value") == value)
    return {"type": "block_actions", "user": {"id": user}, "channel": {"id": "C9"}, "message": {"ts": "5.5", "blocks": blocks},
            "actions": [{"action_id": benefits.ACTION, "block_id": bid, "value": value}]}


class Reminders(unittest.TestCase):
    def make(self, fb=None, allowed=frozenset({"U1"})):
        sl = FakeSlack()
        return benefits.Reminders(store(), sl, "xoxb", "C9", fb or FakeFB(), allowed, log=lambda *a: None), sl

    def test_posts_once_per_day_and_survives_a_restart(self):
        r, sl = self.make()
        at10pm = datetime.datetime(2026, 12, 12, 3, 5, tzinfo=datetime.timezone.utc).timestamp()  # Fri 22:05 New York
        self.assertTrue(r.tick(at10pm))
        self.assertFalse(r.tick(at10pm + 60))
        self.assertEqual([c[0] for c in sl.calls], ["chat.postMessage"])
        r2 = benefits.Reminders(r.store, sl, "xoxb", "C9", FakeFB(), {"U1"}, log=lambda *a: None)
        self.assertFalse(r2.tick(at10pm + 120))  # same store: already posted this Friday
        self.assertEqual(r.store.cfg("benefits_last_posted"), "2026-12-11")

    def test_fb_down_retries_later(self):
        r, sl = self.make(FakeFB(fail=True))
        at10pm = datetime.datetime(2026, 12, 12, 3, 5, tzinfo=datetime.timezone.utc).timestamp()
        self.assertFalse(r.tick(at10pm))
        self.assertFalse(r.tick(at10pm + 60))  # backing off
        r.client = FakeFB()
        self.assertTrue(r.tick(at10pm + benefits.RETRY_SECONDS + 1))
        self.assertEqual(len(sl.calls), 1)

    def test_press_records_and_replaces_the_button(self):
        fb = FakeFB()
        r, sl = self.make(fb)
        line = r.interactive(press())
        self.assertEqual(fb.acts, [("credit", "b1", "2026-12-07")])
        self.assertIn("✅", line)
        method, payload = sl.calls[-1]
        self.assertEqual((method, payload["channel"], payload["ts"]), ("chat.update", "C9", "5.5"))
        done = [b for b in payload["blocks"] if "✅" in (b.get("text") or {}).get("text", "")]
        self.assertEqual(len(done), 1)
        self.assertNotIn("accessory", done[0])
        # A second press on another line keeps the first result (stale payload blocks are not reused).
        r.interactive(press("credit:b2|2026-12-07"))
        self.assertEqual(sum("✅" in (b.get("text") or {}).get("text", "") for b in sl.calls[-1][1]["blocks"]), 2)

    def test_credit_button_sends_reminder_date_and_legacy_button_still_works(self):
        client = benefits.Client("http://unused", "test")
        r, _ = self.make(client)
        with patch.object(client, "_call", return_value=(200, {"ok": True})) as call:
            current = benefits.build(DATA)[0]
            value = next(b["accessory"]["value"] for b in current
                         if b.get("accessory", {}).get("value", "").startswith("credit:")
                         and "Demo Comet Rides Cash" in b["text"]["text"])
            r.interactive(press(value, blocks=current))
            call.assert_called_once_with("POST", "/service/v1/benefit-reminders/used",
                                         {"kind": "credit", "id": "b1", "on": "2026-12-07"})
            call.reset_mock()
            legacy = benefits.build(dict(DATA, as_of=None))[0]
            r.interactive(press("credit:b1", blocks=legacy))
            call.assert_called_once_with("POST", "/service/v1/benefit-reminders/used",
                                         {"kind": "credit", "id": "b1"})

    def test_only_allowed_users_and_nobody_when_unset(self):
        fb = FakeFB()
        r, sl = self.make(fb)
        self.assertEqual(r.interactive(press(user="U2")), "denied")
        r2, _ = self.make(fb, allowed=None)
        self.assertEqual(r2.interactive(press()), "denied")
        self.assertEqual(fb.acts, [])
        self.assertEqual(sl.calls[0][0], "chat.postEphemeral")

    def test_failure_keeps_the_button_and_tells_only_the_user(self):
        r, sl = self.make(FakeFB(result=(False, "没记上（HTTP 500）")))
        line = r.interactive(press())
        self.assertIn("⚠️", line)
        self.assertEqual([c[0] for c in sl.calls], ["chat.postEphemeral"])

    def test_foreign_or_forged_actions_are_ignored(self):
        r, sl = self.make()
        p = press()
        p["actions"][0]["action_id"] = "other"
        self.assertIsNone(r.interactive(p))
        p = press()
        p["actions"][0]["value"] = "credit:../../x y"
        self.assertIsNone(r.interactive(p))
        p = press()
        p["actions"][0]["value"] = "delete:b1"
        self.assertIsNone(r.interactive(p))
        self.assertEqual(sl.calls, [])

    def test_off_without_config(self):
        os.environ.pop("FB_SERVICE_TOKEN", None)
        self.assertIsNone(benefits.Reminders.from_env(store(), object(), {"U1"}, log=lambda *a: None))


class Client(unittest.TestCase):
    def test_talks_to_the_service_port_with_the_token(self):
        seen = []

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def reply(self, code, obj):
                b = json.dumps(obj).encode()
                self.send_response(code)
                self.send_header("Content-Length", str(len(b)))
                self.end_headers()
                self.wfile.write(b)

            def do_GET(self):
                seen.append(("GET", self.path, self.headers.get("Authorization"), None))
                self.reply(200, DATA)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                seen.append(("POST", self.path, self.headers.get("Authorization"), body))
                if body.get("id") == "gone":
                    return self.reply(404, {"ok": False})
                if body.get("id") == "twice":
                    return self.reply(409, {"ok": False, "error": "already used"})
                self.reply(200, {"ok": True, "summary": "Demo Comet Rides Cash $15.00"})

        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            c = benefits.Client(f"http://127.0.0.1:{srv.server_port}", "tok")
            self.assertEqual(c.reminders()["as_of"], "2026-12-07")
            self.assertEqual(c.act("credit", "b1"), (True, "Demo Comet Rides Cash $15.00"))
            self.assertEqual(c.act("added", "n1"), (True, "Demo Comet Rides Cash $15.00"))
            self.assertEqual(c.act("credit", "twice"), (True, "之前已经记录过了"))
            self.assertFalse(c.act("merchant_offer", "gone")[0])
            self.assertEqual(seen[0][:3], ("GET", "/service/v1/benefit-reminders", "Bearer tok"))
            self.assertEqual(seen[1][1:], ("/service/v1/benefit-reminders/used", "Bearer tok", {"kind": "credit", "id": "b1"}))
            self.assertEqual(seen[2][1:], ("/service/v1/benefit-reminders/added", "Bearer tok", {"id": "n1"}))
        finally:
            srv.shutdown()
        with self.assertRaises(benefits.FBError):
            benefits.Client("http://127.0.0.1:9", "tok", timeout=2).reminders()


class Socket(unittest.TestCase):
    def test_interactive_envelope_is_acked_and_handed_off(self):
        a, b = socket.socketpair()
        got = threading.Event()
        sm = slack.SocketMode("xapp", "xoxb", lambda *ev: None)
        sm.on_interactive = lambda payload: got.set() if payload.get("type") == "block_actions" else None
        env = {"type": "interactive", "envelope_id": "e1", "payload": {"type": "block_actions"}}
        data = json.dumps(env).encode()
        b.sendall(bytes([0x81, 126]) + struct.pack(">H", len(data)) + data + bytes([0x88, 0]))
        sm.serve(a, slack.Reader(a), ping_every=5, dead_after=5)
        self.assertTrue(got.wait(2))
        b.settimeout(1)
        frame = b.recv(200)
        self.assertEqual(frame[0] & 0x0F, 1)  # the ack, a text frame
        a.close()
        b.close()


if __name__ == "__main__":
    unittest.main()
