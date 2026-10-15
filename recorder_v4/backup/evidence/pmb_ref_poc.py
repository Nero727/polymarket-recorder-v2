"""Proof of concept: store a backup (pmb) chunk as references to byte-identical primary (pm) payloads, rebuild it,
and check the rebuild is byte-identical to the original (raw sha256 + line count from its manifest).

Encoding per pmb line (all lines are compact JSON with "p" last):
  shape  = the tuple of keys before "p" (dictionary-coded per chunk)
  fields = every non-"p" value: ints as deltas against the previous line, floats as IEEE-754 bit deltas, strings
           dictionary-coded; written as varints
  payload= REF(delta to the pm ordinal whose payload text is identical, same market, nearest receive time within 30 s)
           or LIT(the full payload text)
Streaming with bounded windows on both sides.  Usage: python3 pmb_ref_poc.py SESSION_DIR"""
import gzip
import hashlib
import io
import json
import os
import struct
import sys
import time
from collections import defaultdict, deque

W_NS = 30 * 10 ** 9


def zz(n: int) -> int:
    return (n << 1) ^ (n >> 63)


def unzz(u: int) -> int:
    return (u >> 1) ^ -(u & 1)


def put(n: int, out: bytearray) -> None:
    u = zz(n)
    while True:
        b = u & 0x7F
        u >>= 7
        if u:
            out.append(b | 0x80)
        else:
            out.append(b)
            return


def get(buf: memoryview, i: int) -> tuple[int, int]:
    shift = u = 0
    while True:
        b = buf[i]
        i += 1
        u |= (b & 0x7F) << shift
        shift += 7
        if not b & 0x80:
            return unzz(u), i


def fbits(x: float) -> int:
    return struct.unpack("<q", struct.pack("<d", x))[0]


def bitsf(b: int) -> float:
    return struct.unpack("<d", struct.pack("<q", b))[0]


def lines(path: str):
    with gzip.open(path, "rt", encoding="utf-8", newline="\n") as fh:
        for ln in fh:
            yield ln


def manifests(sd: str, stream: str) -> list:
    out = []
    for n in sorted(os.listdir(sd)):
        if n.startswith(stream + "_") and n.endswith(".manifest.json") and ".kept" not in n:
            m = json.load(open(os.path.join(sd, n)))
            if m.get("stream") == stream:
                out.append(m)
    return sorted(out, key=lambda m: m["first_ordinal"])


def pm_stream(sd: str):
    for m in manifests(sd, "pm"):
        for ln in lines(os.path.join(sd, m["gz"])):
            e = json.loads(ln)
            yield e


class Dict:
    def __init__(self) -> None:
        self.ids: dict = {}
        self.vals: list = []

    def id(self, v) -> int:
        if v not in self.ids:
            self.ids[v] = len(self.vals)
            self.vals.append(v)
        return self.ids[v]


def encode(sd: str, m: dict, pm_iter) -> tuple[bytes, dict]:
    shapes, strs = Dict(), Dict()
    out = bytearray()
    prev: dict = defaultdict(int)
    win: dict = defaultdict(lambda: defaultdict(deque))      # slug -> digest -> deque[(m, o)]
    order: deque = deque()                                    # (m, slug, digest) for eviction
    pending = None
    stats = defaultdict(int)
    for ln in lines(os.path.join(sd, m["gz"])):
        e = json.loads(ln)
        keys = tuple(e)
        assert json.dumps(e, separators=(",", ":"), ensure_ascii=False) + "\n" == ln
        while True:                                           # pm lookahead to m + 30 s
            if pending is None:
                pending = next(pm_iter, None)
                if pending is None:
                    break
            if pending["m"] > e["m"] + W_NS:
                break
            if pending["k"] == "msg":
                slug = pending["f"].split(":", 1)[1]
                dg = hashlib.blake2b(pending["p"].encode(), digest_size=16).digest()
                win[slug][dg].append((pending["m"], pending["o"]))
                order.append((pending["m"], slug, dg))
            pending = None
        while order and order[0][0] < e["m"] - W_NS:          # evict
            om, slug, dg = order.popleft()
            q = win[slug][dg]
            q.popleft()
            if not q:
                del win[slug][dg]
        put(shapes.id(keys), out)
        for k in keys:
            v = e[k]
            if k == "p":
                ref = None
                if e["k"] == "msg" and e["pt"] == "text":
                    slug = e["f"].split(":", 1)[1]
                    q = win.get(slug, {}).get(hashlib.blake2b(v.encode(), digest_size=16).digest())
                    if q:
                        ref = min(q, key=lambda x: abs(x[0] - e["m"]))[1]
                if ref is not None:
                    put(1, out)
                    put(ref - e["o"], out)
                    stats["ref"] += 1
                else:
                    put(0, out)
                    b = v.encode("utf-8")
                    put(len(b), out)
                    out += b
                    stats["literal"] += 1
            elif isinstance(v, bool) or v is None or isinstance(v, str):
                put(strs.id((k, v)), out)
            elif isinstance(v, int):
                put(v - prev[k], out)
                prev[k] = v
            elif isinstance(v, float):
                b = fbits(v)
                put(b - prev["bits_" + k], out)
                prev["bits_" + k] = b
            else:
                raise ValueError(f"unsupported {k}")
    header = {"source": m["gz"], "raw_sha256": m["raw_sha256"], "raw_lines": m["raw_lines"],
              "shapes": [list(s) for s in shapes.vals], "strs": [list(s) for s in strs.vals]}
    return bytes(out), {"header": header, "stats": dict(stats)}


def decode(sd: str, body: bytes, header: dict, pm_iter) -> tuple[str, int]:
    shapes = [tuple(s) for s in header["shapes"]]
    strs = [tuple(s) for s in header["strs"]]
    buf = memoryview(body)
    i = 0
    prev: dict = defaultdict(int)
    h = hashlib.sha256()
    n = 0
    have: dict = {}                                           # pm ordinal -> payload
    hav_order: deque = deque()
    pending = None
    while i < len(buf):
        sid, i = get(buf, i)
        e = {}
        for k in shapes[sid]:
            if k == "p":
                kind, i = get(buf, i)
                if kind == 1:
                    d, i = get(buf, i)
                    want = e["o"] + d
                    while want not in have:                   # stream pm forward
                        if pending is None:
                            pending = next(pm_iter)
                        have[pending["o"]] = pending["p"]
                        hav_order.append(pending["o"])
                        pending = None
                    e["p"] = have[want]
                    while len(hav_order) > 150000:            # bounded memory
                        have.pop(hav_order.popleft(), None)
                else:
                    L, i = get(buf, i)
                    e["p"] = bytes(buf[i:i + L]).decode("utf-8")
                    i += L
            elif k in ("o", "e", "n", "m", "pf"):
                d, i = get(buf, i)
                prev[k] += d
                e[k] = prev[k]
            elif k == "t":
                d, i = get(buf, i)
                prev["bits_t"] += d
                e[k] = bitsf(prev["bits_t"])
            else:
                j, i = get(buf, i)
                e[k] = strs[j][1]
        h.update((json.dumps(e, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8"))
        n += 1
    return h.hexdigest(), n


if __name__ == "__main__":
    sd = sys.argv[1]
    tot_src = tot_ref = 0
    for m in manifests(sd, "pmb"):
        t0 = time.time()
        body, meta = encode(sd, m, pm_stream(sd))
        gzb = gzip.compress(body, 9)
        hdr = json.dumps(meta["header"]).encode()
        sha, n = decode(sd, body, meta["header"], pm_stream(sd))
        ok = sha == m["raw_sha256"] and n == m["raw_lines"]
        size = len(gzb) + len(gzip.compress(hdr, 9))
        tot_src += m["gz_bytes"]
        tot_ref += size
        print(f"{m['gz']}: lines {n} ref {meta['stats'].get('ref', 0)} literal {meta['stats'].get('literal', 0)} | "
              f"original gz {m['gz_bytes'] / 1e6:.2f} MB -> ref {size / 1e6:.3f} MB ({100 * size / m['gz_bytes']:.1f}%) | "
              f"rebuild identical: {ok} | {time.time() - t0:.0f} s", flush=True)
    print(f"TOTAL original {tot_src / 1e6:.1f} MB -> ref {tot_ref / 1e6:.2f} MB ({100 * tot_ref / tot_src:.1f}%)")
