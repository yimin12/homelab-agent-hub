"""Text embeddings on CPU. The model is baked into the image (no network at run time) and is multilingual,
because most memory and skill text mixes Chinese and English."""
import hashlib
import math
import os
import re
import threading

DIM = 384
MODEL = os.environ.get("CTX_EMBED_MODEL", "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2")


class FastEmbedder:
    dim = DIM

    def __init__(self, model=MODEL, cache_dir=None):
        from fastembed import TextEmbedding  # imported here so tests and the host daemon never need it

        self._m = TextEmbedding(model, cache_dir=cache_dir or os.environ.get("CTX_MODEL_DIR", "/models"),
                                threads=int(os.environ.get("CTX_EMBED_THREADS", "2")))
        self._lock = threading.Lock()  # onnxruntime sessions are not happy with concurrent callers here

    def embed(self, texts):
        with self._lock:
            vecs = [list(map(float, v)) for v in self._m.embed(list(texts), batch_size=16)]
        out = []
        for v in vecs:  # unit length, so cosine = dot product and scores are in [-1, 1]
            n = math.sqrt(sum(x * x for x in v)) or 1.0
            out.append([x / n for x in v])
        return out


class HashEmbedder:
    """Deterministic bag-of-words embedding for tests: shared words give a higher cosine similarity."""
    dim = DIM

    def embed(self, texts):
        out = []
        for t in texts:
            v = [0.0] * DIM
            for w in re.findall(r"\w+", t.lower()):
                h = int(hashlib.md5(w.encode()).hexdigest(), 16)
                v[h % DIM] += 1.0
            n = math.sqrt(sum(x * x for x in v)) or 1.0
            out.append([x / n for x in v])
        return out


def cosine(a, b):
    return sum(x * y for x, y in zip(a, b))
