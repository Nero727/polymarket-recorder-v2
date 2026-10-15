"""Quality audit of a production sample (2 complete hours, all streams) with the deployed package (rev 6f):
G5-style book replay statistics and G10 REST-vs-WS agreement.  Usage: python audit_run.py PKG SESSION_DIR OUT_DIR"""
import json
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

pkg, sd, out = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
sys.path.insert(0, str(pkg))
import raw_replay as rr  # noqa: E402

out.mkdir(parents=True, exist_ok=True)
t0 = time.time()
rep = rr.replay_session(sd)
s = rep.summary()
s_out = {k: v for k, v in s.items() if k != "stats"}
s_out["stats"] = {k: v for k, v in s["stats"].items()}
(out / "replay_summary.json").write_text(json.dumps(s_out, indent=1, default=str))
print("replay done in %.0f s" % (time.time() - t0))
print({k: s.get(k) for k in ("books", "top_of_book_changes", "exclusions", "exclusions_by_reason",
                             "exclusions_closed_by_snapshot", "excluded_seconds_observed",
                             "excluded_seconds_observed_max", "loss_intervals")})
st = s["stats"]
print({k: st.get(k) for k in ("changes_applied", "venue_best_agrees_after_message", "excluded_venue_best_disagrees",
                              "excluded_crossed_rebuilt_book", "excluded_subscription_snapshot_provisional",
                              "change_while_invalid_kept_raw_only", "level_set", "level_deleted")})
ev = Counter({k[6:]: v for k, v in st.items() if k.startswith("event_")})
print("event types:", dict(ev))
t0 = time.time()
r = subprocess.run([sys.executable, "-B", str(pkg / "book_verify.py"), str(sd), "--evidence",
                    str(out / "g10_evidence.json")], capture_output=True, text=True)
(out / "g10.json").write_text(r.stdout)
(out / "g10.err").write_text(r.stderr)
print("book_verify exit", r.returncode, "in %.0f s" % (time.time() - t0))
try:
    g = json.loads(r.stdout)
    print({k: g.get(k) for k in ("result", "problems", "full_windows", "min_full_windows", "coverage_shortfalls")})
    print("classes:", g.get("classes"))
    print("schedule:", {k: (g.get("schedule") or {}).get(k) for k in ("series", "expected_slots", "missing_count")})
except ValueError:
    print("book_verify output not JSON; first 500 chars of stderr:", r.stderr[:500])
