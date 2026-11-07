"""Deterministic first filter (D3). Rules only drop what is certainly harmless: bot posts, successful CI
runs, blocked senders. Everything a person says goes on to the Router model. A rule in "observe" mode
only records what it would have dropped, so new rules can be watched for a week before they act."""

DEFAULT_RULES = [
    {"name": "bots", "mode": "enforce", "match": {"sender_prefix": "bot:"}},
    {"name": "ci-success", "mode": "enforce", "match": {"kind": "ci", "text_prefix": "success"}},
]


def _hits(rule, e, blocklist):
    m = rule.get("match", {})
    if rule.get("name") == "blocklist":
        return e["sender"] in blocklist
    if "sender_prefix" in m and not str(e["sender"]).startswith(m["sender_prefix"]):
        return False
    if "kind" in m and e["kind"] != m["kind"]:
        return False
    if "text_prefix" in m and not str(e["text"]).lower().startswith(m["text_prefix"]):
        return False
    return bool(m)


def decide(e, rules, blocklist=()):
    """Returns (drop, rule_name, observed): drop=True only for an enforced rule; observed lists the
    observe-mode rules that matched (logged, not acted on)."""
    observed = []
    if e["sender"] in blocklist:
        return True, "blocklist", observed
    for r in rules:
        if _hits(r, e, blocklist):
            if r.get("mode") == "observe":
                observed.append(r["name"])
            else:
                return True, r["name"], observed
    return False, None, observed


def apply(store):
    """Run the gate over pending events. Returns the number dropped."""
    rules = store.cfg("gate_rules", DEFAULT_RULES)
    block = set(store.cfg("gate_blocklist", []))
    n = 0
    for e in store.rows("SELECT id, sender, kind, text FROM events WHERE status='pending'"):
        drop, name, observed = decide(e, rules, block)
        if drop:
            store.x("UPDATE events SET status='dropped', note=? WHERE id=?", (f"gate:{name}", e["id"]))
            n += 1
        elif observed:
            store.x("UPDATE events SET note=? WHERE id=?", ("observe:" + ",".join(observed), e["id"]))
    return n
