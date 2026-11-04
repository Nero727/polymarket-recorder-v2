#!/usr/bin/python3 -I
"""Record the operator's abort of the soak declared for T0 1793804400 and move the declaration out of the checker's glob
(moved, never deleted).  Run once as root."""
import hashlib, json, os, shutil, time
from pathlib import Path

S = Path("/home/ubuntu/rv4prod_records/soak")
F = "soak_declaration_1793804400.json"
A = S / "aborted"
H = Path("/home/ubuntu/rv4_quality/health")
src = S / F
assert src.is_file(), "the declaration is not in place"
assert not list(S.glob("day_*.json")), "a soak day was already checked"
sha = hashlib.sha256(src.read_bytes()).hexdigest()
now = time.time()
rec = {
    "tool": "abort_soak.py (operator decision)", "declaration": F, "declaration_sha256": sha, "t0": 1793804400,
    "aborted_at": now, "aborted_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
    "decision": "operator, 2026-11-04 (chat): restart the test",
    "reasons": [
        "soak_check.py judges each UTC day from 00:00, not from T0: day 20261104 would fail on pre-T0 evidence "
        "(the 00:05 identity snapshot from before the #186 install; the 13:50 union timeout warning)",
        "the main recorder's non-reclaimable memory was 89 MiB below its 527M MemoryMax at 19:20Z and falling about "
        "2 MiB/h; at that rate the 40 MiB daily criterion fails on 11-05 and the limit is reached around 11-06; raising "
        "MemoryMax changes the declared configuration"],
    "no_soak_day_checked": True, "moved_from": str(src), "moved_to": str(A / F)}
A.mkdir(exist_ok=True)
data = json.dumps(rec, indent=1, sort_keys=True) + "\n"
out = A / "soak_aborted_1793804400.json"
tmp = A / ".soak_aborted.tmp"
tmp.write_text(data)
os.fsync(os.open(tmp, os.O_RDONLY))
os.replace(tmp, out)
os.replace(src, A / F)
shutil.copyfile(out, H / out.name)
assert hashlib.sha256((A / F).read_bytes()).hexdigest() == sha
print("aborted:", out, "declaration moved to", A / F, "sha256", sha)
