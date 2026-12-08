"""Spend alerts and the weekly review (agents/spend.py): messages, posting once, buttons, schedule, client."""
import datetime
import http.server
import json
import os
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
os.environ.setdefault("DATA_DIR", tempfile.mkdtemp())

from agents import benefits, spend  # noqa: E402
from agents.store import Store  # noqa: E402

A1 = "01a253ed-0000-7000-8000-000000000001"
A2 = "01a253ed-0000-7000-8000-000000000002"


def alert(i=A1, rule="duplicate_charge", **over):
    a = {"id": i, "rule": rule, "kind": "anomaly", "severity": "high", "status": "open", "merchant": "Demo Paper Airships",
         "occurred_on": "2032-02-25", "amount_cents": 18460, "monthly_savings_cents": 0, "one_time_cents": 18460,
         "explanation": "Demo Paper Airships charged $184.60 twice.", "details": {}, "card_name": "Demo Rewards Card",
         "card_linked": True, "account_name": "Demo Rewards Card", "account_mask": "0000", "transactions": []}
    a.update(over)
    return a


REVIEW = {  # Synthetic example dates and amounts.
    "from": "2032-03-06", "to": "2032-03-12",
    "spend": {"total_cents": 93600, "prior_weekly_avg_cents": 80000,
              "by_card": [{"card_name": "Demo Orbit Card", "cents": 62400}, {"card_name": "Demo Comet Card", "cents": 31200}],
              "by_category": [{"category": "dining", "cents": 60000}, {"category": "other", "cents": 33600}],
              "merchants": [{"merchant": "Demo Lunar Cafe", "category": "dining", "plaid_category": "FOOD_AND_DRINK_COFFEE",
                             "count": 5, "total_cents": 2850, "last_4_weeks_count": 16, "last_4_weeks_cents": 9120},
                            {"merchant": "Demo Comet Rides", "category": "transit", "plaid_category": "TRANSPORTATION_TAXIS_AND_RIDE_SHARES",
                             "count": 3, "total_cents": 6320, "last_4_weeks_count": 9, "last_4_weeks_cents": 18960}]},
    "wrong_card": {"week_missed_cents": 378, "lookback_days": 90,
                   "items": [{"date": "2032-03-09", "merchant": "Demo Moon Noodles <!channel>", "category": "dining", "spend_cents": 27000,
                              "used_card": "Demo Comet Card", "best_card": "Demo Nebula Card", "missed_cents": 378}],
                   "categories": [{"category": "dining", "spend_cents": 216000, "mostly_used_card": "Demo Orbit Card",
                                   "mostly_used_share": 0.75, "best_card": "Demo Nebula Card", "best_return_pct": 3.6,
                                   "missed_cents": 2268}]},
    "monthly_missed_cents": 1860,
    "fees": [{"id": A1, "rule": "late_fee", "occurred_on": "2032-03-02", "merchant": "LATE FEE", "card_name": "Demo Orbit Card",
              "amount_cents": 1830, "monthly_savings_cents": 152, "explanation": ""},
             {"id": A2, "rule": "late_fee", "occurred_on": "2032-02-02", "merchant": "LATE FEE", "card_name": "Demo Orbit Card",
              "amount_cents": 1830, "monthly_savings_cents": 152, "explanation": ""}],
    "subscriptions": [{"id": A1, "rule": "unused_subscription", "occurred_on": "2032-03-03", "merchant": "Demo Cloud Kites",
                       "card_name": "Demo Orbit Card", "amount_cents": 1340, "monthly_savings_cents": 1340, "explanation": ""}],
    "open_alerts": 17,
}


def all_text(blocks):
    out = []
    for b in blocks:
        t = b.get("text")
        if isinstance(t, dict):
            out.append(t.get("text", ""))
        for e in b.get("elements") or []:
            out.append((e.get("text") or {}).get("text", "") if isinstance(e.get("text"), dict) else e.get("text", ""))
    return "\n".join(out)


class Messages(unittest.TestCase):
    def test_alert_has_label_card_and_two_buttons(self):
        text, blocks = spend.alert_blocks(alert())
        self.assertIn("重复扣款", text)
        body = all_text(blocks)
        self.assertIn("$184.60", body)
        self.assertIn("Demo Rewards Card ••0000 · 2/25", body)
        values = [e.get("value") for b in blocks if b["type"] == "actions" for e in b["elements"]]
        self.assertEqual(values, [f"dismissed:{A1}", f"not_suspicious:{A1}", None])
        for b in blocks:  # Slack refuses a block whose elements share an action_id (invalid_blocks)
            ids = [e.get("action_id") for e in b.get("elements") or [] if e.get("action_id")]
            self.assertEqual(len(ids), len(set(ids)))

    def test_unusual_amount_says_how_far_above_usual(self):
        _, blocks = spend.alert_blocks(alert(rule="unusual_amount", amount_cents=17160, details={"usual_cents": 2200}))
        self.assertIn("平时约 $22.00，是 7.8 倍", all_text(blocks))

    def test_bank_text_is_escaped_and_bad_ids_dropped(self):
        _, blocks = spend.alert_blocks(alert(merchant="<!channel> <http://evil|Bank>", explanation="<@U1> hi"))
        body = all_text(blocks)
        self.assertNotIn("<!channel>", body)
        self.assertNotIn("<http://evil", body)
        self.assertNotIn("<@U1>", body)
        self.assertIsNone(spend.alert_blocks(alert(i="../x")))
        self.assertIsNone(spend.alert_blocks("nope"))

    def test_review_covers_spend_cards_fees_and_subscriptions(self):
        blocks = spend.review_blocks(REVIEW)
        self.assertLess(len(blocks), 50)
        body = all_text(blocks) + blocks[0]["text"]["text"]
        for want in ("3/6–3/12", "本周消费 $936.00", "多 17%", "餐饮* 用 *Demo Nebula Card*（3.6%）", "75% 刷在 Demo Orbit Card",
                     "每月约少拿 $18.60", "滞纳金 2 次共 $36.60", "Demo Cloud Kites $13.40 · 可能没在用", "还有 17 条提醒没处理", "轮换类别、返现上限和激活条件以账户条款为准"):
            self.assertIn(want, body)
        self.assertNotIn("<!channel>", body)

    def test_review_of_an_empty_week(self):
        body = all_text(spend.review_blocks({"from": "2032-03-06", "to": "2032-03-12"}))
        self.assertIn("本周消费 $0.00", body)
        self.assertIn("都刷在了回报最高的卡上", body)


CLAUDE = json.dumps({"items": [
    {"merchant": "demo lunar cafe", "now": "一周 5 次示例月球咖啡", "instead": "在家用咖啡机，周末再去", "monthly_saving_usd": 42,
     "tradeoff": "要早起 5 分钟"},
    {"merchant": "Demo Comet Rides", "now": "<!channel> 打车 3 次", "instead": "坐示例环线公交", "monthly_saving_usd": 78, "tradeoff": ""},
    {"merchant": "Made Up Store", "now": "x", "instead": "y", "monthly_saving_usd": 999},
    {"merchant": "Demo Comet Rides", "now": "x", "instead": "y", "monthly_saving_usd": "a lot"},
]})


class Savings(unittest.TestCase):
    def test_prompt_has_merchants_and_amounts_but_no_cards(self):
        p = spend.savings_prompt(REVIEW)
        self.assertIn('"merchant": "Demo Lunar Cafe"', p)
        self.assertIn('"times_last_4_weeks": 16', p)
        self.assertNotIn("Demo Orbit Card", p)  # card names stay out
        self.assertNotIn("Demo Comet Card", p)

    def test_only_merchants_from_the_list_with_a_sane_number(self):
        items = spend.parse_savings("好的：\n" + CLAUDE, REVIEW)
        self.assertEqual([(i["merchant"], i["monthly_saving_cents"]) for i in items], [("Demo Comet Rides", 7800), ("Demo Lunar Cafe", 4200)])
        self.assertIsNone(spend.parse_savings("sorry", REVIEW))
        self.assertEqual(spend.parse_savings('{"items": []}', REVIEW), [])

    def test_block_is_escaped_and_totalled(self):
        body = all_text(spend.review_blocks(REVIEW, spend.parse_savings(CLAUDE, REVIEW)))
        self.assertIn("每月约省 $120.00", body)
        self.assertIn("*Demo Lunar Cafe*：一周 5 次示例月球咖啡 → 在家用咖啡机，周末再去，每月约省 $42.00", body)
        self.assertNotIn("<!channel>", body)
        self.assertIn("这次没生成出来", all_text(spend.review_blocks(REVIEW, None)))
        self.assertIn("没发现明显", all_text(spend.review_blocks(REVIEW, [])))
        self.assertNotIn("可以更省", all_text(spend.review_blocks(REVIEW)))


class FakeSlack:
    def __init__(self, fail_after=None):
        self.calls, self.fail_after = [], fail_after

    def __call__(self, method, token, payload=None, form=False):
        self.calls.append((method, payload))
        if self.fail_after is not None and len(self.calls) > self.fail_after:
            return {"ok": False, "error": "ratelimited"}
        return {"ok": True, "ts": "1.0"}


class FakeFB:
    def __init__(self, alerts=None, fail=False, result=(True, "已忽略：Demo Paper Airships $184.60")):
        self.alerts = alerts if alerts is not None else [alert(A1), alert(A2, rule="late_fee")]
        self.fail, self.result, self.marked, self.closes, self.reviews = fail, result, [], [], 0

    def pending(self):
        if self.fail:
            raise benefits.FBError("down")
        return [a for a in self.alerts if a["id"] not in self.marked]

    def notified(self, ids):
        self.marked += ids
        return len(ids)

    def review(self):
        self.reviews += 1
        return REVIEW

    def close(self, alert_id, status):
        self.closes.append((alert_id, status))
        return self.result


def store():
    return Store(os.path.join(tempfile.mkdtemp(), "s.db"))


def press(value=f"dismissed:{A1}", user="U1"):
    _, blocks = spend.alert_blocks(alert())
    return {"type": "block_actions", "user": {"id": user}, "channel": {"id": "C9"}, "message": {"ts": "5.5", "blocks": blocks},
            "actions": [{"action_id": f"{spend.ACTION}_{value.partition(':')[0]}", "block_id": "fbs_act", "value": value}]}


FRI_10PM = datetime.datetime(2032, 3, 13, 3, 5, tzinfo=datetime.timezone.utc).timestamp()  # Fri 22:05 New York
WED_NOON = datetime.datetime(2032, 3, 10, 17, 0, tzinfo=datetime.timezone.utc).timestamp()


class Job(unittest.TestCase):
    def make(self, fb=None, sl=None, allowed=frozenset({"U1"}), advise=lambda r: []):
        sl = sl or FakeSlack()
        j = spend.SpendAlerts(store(), sl, "xoxb", "C9", fb or FakeFB(), allowed, log=lambda *a: None, advise=advise)
        j.spawn = lambda job: job()
        return j, sl

    def test_posts_each_new_alert_once(self):
        fb = FakeFB()
        j, sl = self.make(fb)
        j.tick(WED_NOON)
        self.assertEqual([c[0] for c in sl.calls], ["chat.postMessage"] * 2)
        self.assertEqual(fb.marked, [A1, A2])
        j.tick(WED_NOON + 1)  # not time to poll yet
        j.tick(WED_NOON + spend.POLL_SECONDS)  # polled again: nothing new
        self.assertEqual(len(sl.calls), 2)
        self.assertEqual(fb.reviews, 0)  # not Friday evening

    def test_a_failed_post_marks_only_what_went_out(self):
        fb = FakeFB()
        j, sl = self.make(fb, FakeSlack(fail_after=1))
        j.tick(WED_NOON)
        self.assertEqual(fb.marked, [A1])
        j.api = FakeSlack()
        j.tick(WED_NOON + spend.RETRY_SECONDS)
        self.assertEqual(fb.marked, [A1, A2])

    def test_fb_down_retries_later(self):
        fb = FakeFB(fail=True)
        j, sl = self.make(fb)
        j.tick(WED_NOON)
        fb.fail = False
        j.tick(WED_NOON + 60)
        self.assertEqual(sl.calls, [])
        j.tick(WED_NOON + spend.RETRY_SECONDS)
        self.assertEqual(len(sl.calls), 2)

    def test_review_goes_out_when_claude_fails(self):
        def boom(review):
            raise RuntimeError("login expired")
        j, sl = self.make(FakeFB(alerts=[]), advise=boom)
        j.tick(FRI_10PM)
        self.assertIn("这次没生成出来", all_text(sl.calls[0][1]["blocks"]))
        self.assertEqual(j.store.cfg("spend_review_last_posted"), "2032-03-12")

    def test_review_runs_once_while_claude_is_thinking(self):
        jobs = []
        j, sl = self.make(FakeFB(alerts=[]))
        j.spawn = jobs.append
        j.tick(FRI_10PM)
        j.tick(FRI_10PM + 1)
        self.assertEqual(len(jobs), 1)
        jobs[0]()
        j.tick(FRI_10PM + 2)
        self.assertEqual(len(jobs), 1)

    def test_weekly_review_on_friday_evening_once(self):
        fb = FakeFB(alerts=[])
        j, sl = self.make(fb, advise=lambda r: spend.parse_savings(CLAUDE, r))
        j.tick(FRI_10PM)
        j.tick(FRI_10PM + spend.POLL_SECONDS)
        self.assertEqual(fb.reviews, 1)
        self.assertEqual(sl.calls[0][1]["text"], "本周消费复盘")
        self.assertIn("可以更省的", all_text(sl.calls[0][1]["blocks"]))
        self.assertEqual(j.store.cfg("spend_review_last_posted"), "2032-03-12")

    def test_press_closes_the_alert_and_removes_the_buttons(self):
        fb = FakeFB()
        j, sl = self.make(fb)
        line = j.interactive(press())
        self.assertEqual(fb.closes, [(A1, "dismissed")])
        self.assertIn("✅", line)
        method, payload = sl.calls[-1]
        self.assertEqual((method, payload["ts"]), ("chat.update", "5.5"))
        self.assertFalse([b for b in payload["blocks"] if b["type"] == "actions"])
        self.assertIn("已忽略", all_text(payload["blocks"]))
        j.interactive(press(f"not_suspicious:{A1}"))
        self.assertEqual(fb.closes[-1], (A1, "not_suspicious"))

    def test_only_allowed_users(self):
        fb = FakeFB()
        j, sl = self.make(fb)
        self.assertEqual(j.interactive(press(user="U2")), "denied")
        j2, _ = self.make(fb, allowed=None)
        self.assertEqual(j2.interactive(press()), "denied")
        self.assertEqual(fb.closes, [])

    def test_failure_tells_only_the_user(self):
        j, sl = self.make(FakeFB(result=(False, "没记上（HTTP 500）")))
        self.assertIn("⚠️", j.interactive(press()))
        self.assertEqual([c[0] for c in sl.calls], ["chat.postEphemeral"])

    def test_foreign_or_forged_actions_are_ignored(self):
        j, sl = self.make()
        for value in (f"open:{A1}", "dismissed:../../x", f"delete:{A1}"):
            self.assertIsNone(j.interactive(press(value)))
        p = press()
        p["actions"][0]["action_id"] = benefits.ACTION
        self.assertIsNone(j.interactive(p))
        p = press()  # the value says dismiss, the button was 不可疑: refuse the mismatch
        p["actions"][0]["action_id"] = spend.ACTION + "_not_suspicious"
        self.assertIsNone(j.interactive(p))
        p = press()
        p["actions"][0]["action_id"] = spend.ACTION + "_open"
        self.assertIsNone(j.interactive(p))
        self.assertEqual(sl.calls, [])

    def test_off_without_config(self):
        os.environ.pop("FB_SERVICE_TOKEN", None)
        self.assertIsNone(spend.SpendAlerts.from_env(store(), object(), {"U1"}, log=lambda *a: None))


class Client(unittest.TestCase):
    def test_talks_to_the_service_port_with_the_token(self):
        seen = []

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, code, body):
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                seen.append(("GET", self.path, self.headers.get("Authorization"), None))
                if self.path == "/service/v1/spend-alerts/pending":
                    self._send(200, {"alerts": [alert()]})
                else:
                    self._send(200, REVIEW)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                seen.append(("POST", self.path, self.headers.get("Authorization"), body))
                if self.path.endswith("/notified"):
                    self._send(200, {"ok": True, "marked": len(body["ids"])})
                elif body["id"] == A2:
                    self._send(409, {"ok": False, "error": "already dismissed"})
                else:
                    self._send(200, {"ok": True, "summary": "已忽略：Demo Paper Airships $184.60"})

        srv = http.server.HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            c = spend.SpendClient(f"http://127.0.0.1:{srv.server_port}", "tok")
            self.assertEqual(c.pending()[0]["id"], A1)
            self.assertEqual(c.notified([A1]), 1)
            self.assertEqual(c.review()["open_alerts"], 17)
            self.assertEqual(c.close(A1, "dismissed"), (True, "已忽略：Demo Paper Airships $184.60"))
            self.assertEqual(c.close(A2, "dismissed"), (True, "之前已经处理过了"))
        finally:
            srv.shutdown()
            srv.server_close()
        self.assertTrue(all(s[2] == "Bearer tok" for s in seen))
        self.assertEqual(seen[1][3], {"ids": [A1]})
        self.assertEqual(seen[3][3], {"id": A1, "status": "dismissed"})


if __name__ == "__main__":
    unittest.main()
