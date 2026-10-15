"""How many backup (pmb) msg envelopes carry a payload text byte-identical to a primary (pm) msg envelope of the same
market within +-30 s?  Read-only; one pilot session.  Usage: python3 pmb_identity_probe.py SESSION_DIR"""
import glob
import gzip
import hashlib
import json
import os
import sys
from collections import Counter, defaultdict

sd = sys.argv[1]
W = 30 * 10 ** 9
pm = defaultdict(lambda: defaultdict(list))        # slug -> payload digest -> [m]
n_pm = 0
for f in sorted(glob.glob(os.path.join(sd, "pm_*.jsonl.gz"))):
    for line in gzip.open(f, "rt", encoding="utf-8"):
        e = json.loads(line)
        if e["k"] != "msg":
            continue
        slug = e["f"].split(":", 1)[1]
        pm[slug][hashlib.blake2b(e["p"].encode(), digest_size=12).digest()].append(e["m"])
        n_pm += 1
c = Counter()
sizes = Counter()
for f in sorted(glob.glob(os.path.join(sd, "pmb_*.jsonl.gz"))):
    for line in gzip.open(f, "rt", encoding="utf-8"):
        e = json.loads(line)
        if e["k"] != "msg":
            c["non_msg"] += 1
            continue
        slug = e["f"].split(":", 1)[1]
        ms = pm.get(slug, {}).get(hashlib.blake2b(e["p"].encode(), digest_size=12).digest())
        if ms and min(abs(m - e["m"]) for m in ms) <= W:
            c["identical_within_30s"] += 1
            sizes["identical_bytes"] += len(line.encode())
        elif ms:
            c["identical_outside_30s"] += 1
        else:
            c["no_identical_payload"] += 1
            sizes["unmatched_bytes"] += len(line.encode())
            if c["no_identical_payload"] <= 3:
                print("example unmatched:", e["p"][:200])
total = sum(v for k, v in c.items() if k != "non_msg")
print("pm msg envelopes", n_pm, "| pmb msg envelopes", total, dict(c))
print("share identical within 30 s: %.4f%%" % (100 * c["identical_within_30s"] / max(1, total)))
print("raw bytes: identical %d, unmatched %d" % (sizes["identical_bytes"], sizes["unmatched_bytes"]))
