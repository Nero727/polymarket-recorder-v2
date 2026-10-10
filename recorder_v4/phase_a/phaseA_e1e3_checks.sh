#!/bin/bash
# QMS #104r5 E1/E3 manual evidence for Phase A run 2 (outside the pinned step scripts; read-only on systemd and the
# journal; writes only into the evidence directory). Usage (from the workstation):
#   ssh PolyBot "bash -s -- e1 STEP UNIT..."        < phaseA_e1e3_checks.sh   # every name must be LoadState=not-found
#   ssh PolyBot "bash -s -- e3 STEP MONITOR UNIT [END]" < phaseA_e1e3_checks.sh  # bind the verdict to the current launch
# END (retained -r units only): the main-process exit time, as file:PATH (the wrapper's exit file, its mtime) or us:N
# (systemd ExecMainExitTimestamp). systemd logs nothing when a RemainAfterExit main process exits successfully, so
# without END the last journal event is the later administrative stop of the retained unit.
set -u -o pipefail
umask 077
E=/home/ubuntu/rv4_evidence; D=$E/run2_e1e3; mkdir -p "$D"
die() { echo "STOP: $*" >&2; exit 1; }
mode=$1; step=$2; shift 2
case "$mode" in
  e1)                                    # E1: exact target and monitor names are unused (failed/loaded units count)
    out="$D/E1_${step}.txt"; [ ! -e "$out" ] || die "E1 for $step was already recorded"
    echo "t_us=$(date +%s%6N)" > "$out"; bad=0           # E3 accepts only invocations that start after this
    for u in "$@"; do
      ls=$(systemctl show -p LoadState --value "$u.service") || die "cannot query $u"
      echo "$u.service LoadState=$ls" >> "$out"; [ "$ls" = "not-found" ] || bad=1
    done
    cat "$out"; [ $bad = 0 ] || die "a target or monitor name is already loaded (no automatic cleanup)";;
  e3)                                    # E3: current invocation + monitor timeline overlap
    mon=$1; unit=$2; endsrc=${3:-}; out="$D/E3_${step}_${unit}${endsrc:+_mainexit}.json"
    endus=""
    case "$endsrc" in
      file:*) endus=$(( $(sudo stat -c %Y "${endsrc#file:}") * 1000000 )) || die "main-exit file";;
      us:*) endus=${endsrc#us:};;
      "") ;;
      *) die "END must be file:PATH or us:N";;
    esac
    j() { sudo journalctl -u "$1.service" -o json _PID=1 --no-pager 2>/dev/null \
            | jq -c '{t_us: (.__REALTIME_TIMESTAMP|tonumber), inv: (.INVOCATION_ID // ._SYSTEMD_INVOCATION_ID // null),
                      job_type: (.JOB_TYPE // null), job_result: (.JOB_RESULT // null), unit_result: (.UNIT_RESULT // null),
                      message_id: (.MESSAGE_ID // null)}'; }
    j "$unit" > "$D/E3_${step}_${unit}_journal.jsonl" || die "journal of $unit"
    j "rv4-mon-$mon" > "$D/E3_${step}_rv4-mon-${mon}_journal.jsonl" || die "journal of the monitor"
    M=${MONDIR:-$E}                                     # A9 monitors write outside the evidence tree (QMS #104r2 F5)
    hl="$M/${mon}_health.jsonl"; [ -s "$hl" ] || die "no monitor samples ($hl)"
    t0=$(sed -n 's/^t_us=//p' "$D/E1_${step}.txt") && [ -n "$t0" ] || die "no E1 record for $step"
    python3 -I - "$D/E3_${step}_${unit}_journal.jsonl" "$D/E3_${step}_rv4-mon-${mon}_journal.jsonl" "$hl" \
      "$M/${mon}_health.json" "$out" "$unit" "$t0" "$endus" "$endsrc" <<'PY' || die "E3 overlap check failed (see $out)"
import json, sys
jr, mjr, hl, hj, out, unit, t0, endus, endsrc = sys.argv[1:10]
t0 = int(t0)

def current(path):
    """Invocations of this name that STARTED after the E1 pre-check (earlier runs/attempts are excluded)."""
    ev = [json.loads(l) for l in open(path) if l.strip()]
    first = {}
    for e in ev:
        if e.get("inv"):
            first.setdefault(e["inv"], e["t_us"])
    new = sorted(i for i, t in first.items() if t >= t0)
    span = {i: (min(e["t_us"] for e in ev if e.get("inv") == i), max(e["t_us"] for e in ev if e.get("inv") == i))
            for i in new}
    return new, span

jobs, jspan = current(jr)
mons, mspan = current(mjr)
samples = [json.loads(l)["t"] for l in open(hl) if l.strip()]
gaps = [b - a for a, b in zip(samples, samples[1:])]
verdict = json.load(open(hj))
job = jobs[0] if len(jobs) == 1 else None
mon = mons[0] if len(mons) == 1 else None
js, je = jspan.get(job, (None, None))
job_end_source = "journal: last event of the invocation"
if endus:
    je, job_end_source = int(endus), "main-process exit: " + endsrc
ms, me = mspan.get(mon, (None, None))
res = {"unit": unit, "job_end_source": job_end_source, "precheck_t_us": t0, "job_invocations_after_precheck": jobs, "monitor_invocations_after_precheck": mons,
       "job_start_us": js, "job_end_us": je, "monitor_start_us": ms, "monitor_end_us": me,
       "monitor_first_sample": min(samples), "monitor_last_sample": max(samples), "monitor_samples": len(samples),
       "monitor_max_gap_s": round(max(gaps), 3) if gaps else None,
       "monitor_verdict": {k: verdict.get(k) for k in ("result", "ended", "unit_query_errors")}}
checks = {
    "exactly_one_new_job_invocation": job is not None,
    "exactly_one_new_monitor_invocation": mon is not None,
    "monitor_started_before_job": ms is not None and js is not None and ms <= js,
    "monitor_sampled_after_job_end": je is not None and max(samples) >= je / 1e6,
    "monitor_ended_after_job": me is not None and je is not None and me >= je,
    "sampling_cadence_ok": all(g <= 20 + 15 for g in gaps),
    "monitor_ok_unit_done": verdict.get("result") == "OK" and verdict.get("ended") == "unit_done",
}
res["checks"] = checks
res["supervision"] = "PROVEN" if all(checks.values()) else "UNPROVEN"
json.dump(res, open(out, "w"), indent=1)
print(json.dumps(res))
sys.exit(0 if res["supervision"] == "PROVEN" else 1)
PY
    ;;
  *) die "mode";;
esac
