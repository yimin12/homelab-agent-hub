"""Channel rules for anything a person reads (D8): short chat messages, no model internals, and only
worth sending when a decision is needed, work is ready to review, or something failed."""
import re

MAX_WORDS = 100
_TRACE = re.compile(r"^\s*(thought|thinking|tool[_ ]?(use|call|result)|<\/?(function_calls|invoke|parameter|antml)[^>]*>)",
                    re.IGNORECASE)


def _words(text):
    # CJK characters count one each; other text by whitespace-separated words.
    cjk = len(re.findall(r"[　-鿿가-힯]", text))
    return cjk + len(re.sub(r"[　-鿿가-힯]", " ", text).split())


def clean(text, limit=MAX_WORDS):
    """Strip tool traces and model-internal lines, collapse blank runs, cap the length. Returns '' when
    nothing user-worthy is left."""
    lines = [l for l in (text or "").splitlines() if not _TRACE.match(l)]
    out = re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()
    if _words(out) <= limit:
        return out
    acc, n = [], 0
    for tok in re.findall(r"[　-鿿가-힯]|\S+\s*", out):
        n += 1
        if n > limit:
            break
        acc.append(tok)
    return "".join(acc).rstrip() + " …"


# Worker states that are worth telling a person about (report 01 §5.5).
NOTIFY = {"ready": "可以验收", "blocked": "需要你决定", "failed": "无法完成", "waiting": "需要你决定"}


def worth_notifying(state, attention):
    return state in ("ready", "failed", "blocked") or (state == "waiting" and bool(attention))
