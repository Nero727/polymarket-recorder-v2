"""stop_evidence.py -- lifecycle observation (L), stop evidence and the stop gate (G) of the two recorder units
(DESIGN_SOAK.md L and G; QMS #180, approved with changes at #180r1).

L, every run (root, cron every minute): per unit (recorder_v4 -> raw namespace dev, recorder_v4_aux -> second) the
boot id, MainPID, InvocationID, ActiveState, SubState, ExecMainCode, ExecMainStatus and Result (`systemctl show`) and
the process start ticks (/proc/PID/stat field 22), read twice; only two equal reads are an observation.  A record is
appended to STATE_DIR/lifecycle_<YYYYMMDD>.jsonl when the observation changes and at least every HEARTBEAT_S, and the
day file is copied to HEALTH_DIR (health_upload.py keeps Drive current).

Stop collection (#181-R2, R5).  A stop is queued durably in STATE_DIR/pending.json with the time it was first seen
(the settle timer survives a collector restart) when: a session's manifest gets stopped_wall after the installation;
an observed lifecycle ends (the unit's PID, start ticks or invocation, or the boot, changed), whether or not its
session wrote a final manifest (an OOM or SIGKILL writes none); or an operation stops a unit.  A queued stop is
collected once its lifecycle has visibly ended (the journal's "Stopped" record of its invocation, and no process with
its PID and start ticks), or after SETTLE_S in any case, into RECORDS/<namespace>/<session>/:
  manifest.json (session_manifest.json), ctrl/ (the session's ctrl chunks of its last two hours and their chunk
  manifests), journal.jsonl (every entry of its boot whose INVOCATION_ID or _SYSTEMD_INVOCATION_ID is its
  invocation), attribution.json (session_boot's attribution of the session and its conflicts), lifecycle.json (the L
  records of its lifecycle tuple), unit_now.json (the unit, the old process and its cgroup at collection), and, from
  the operation record that stopped it, operation.json, stop_record.json and waiver.json; then gate.json.  An ended
  lifecycle with no attributed session after SETTLE_S gets a FAILED record RECORDS/<namespace>/lifecycle_<inv>.json.
  RECORDS is outside /srv, so no cleanup removes it.  Publication is separate and retried every run until done: a
  flat copy (stop_<ns>_session_<id>.tar.gz and gate_<ns>_session_<id>.json) in HEALTH_DIR for Drive, then a marker
  in STATE_DIR/published.

G (evaluate(), over those copies only):
  1. attribution: session_boot lists the session under one (boot, unit, PID, start ticks) of its namespace's unit,
     with no conflict;
  2. lifecycle: the L records of that tuple give exactly one distinct invocation X (repeated identical observations
     allowed); the boot's journal records of X carry that boot id;
  3. exit: systemd 255 writes no process-exit record for a successful exit.  The journal of X must have exactly one
     "Deactivated successfully" record and no "Main process exited" or "Failed with result" record (any non-zero exit
     or unclean signal has both).  When a restart operation passes its stop record (`systemctl show` read after
     `systemctl stop`, before any start), it must also name X with ExecMainCode 1 (exited), ExecMainStatus 0 and
     Result success.  Without it (a watch restart or an unplanned stop), "success" also admits a clean signal, which
     items 6-9 then exclude: only the recorder's shutdown path writes a clean final manifest and session_stop;
  4. ended: exactly one "Stopped" record of X, and no process with the old PID and start ticks;
  5. resize mode only: the unit ActiveState inactive, SubState dead, and its cgroup absent or empty;
  6. the manifest's clean is true;  7. its cleanup_errors are empty;
  8. its final_sink_status satisfies raw_capture.py:637-644 field by field;
  9. the ctrl chunks match their manifests' gz_sha256, contain the session's session_stop event and no
     producer_stop_timeout event.
  Every item must pass; a missing input fails its item.  The ONE exception (DESIGN_SOAK.md E0 step 6, #180-R2) is the
  allowlist of the transition's old rev6e session named by waiver.json: items 3 (exit status 3), 6 (clean false) and
  9's producer_stop_timeout may fail, only when ALL of these hold: exactly one "RAW SESSION NOT CLEAN" journal record
  of X from the old PID, a JSON object whose producers_stopped is a dict of booleans with "producers" true and whose
  only false keys are "stop <feed>" keys, with empty errors; the exit is exactly one "Main process exited" record with
  EXIT_CODE exited and EXIT_STATUS 3 plus one "Failed with result 'exit-code'" record (and the stop record, when given,
  ExecMainCode 1 and ExecMainStatus 3); exactly one producer_stop_timeout ctrl event whose stopped equals that dict
  and whose errors are empty.  Every other item must pass.

Restart operation (`--restart UNIT`, `--stop UNIT --resize`; used by install_main_rev7.sh, E3 and RZ), under the
lock.  Its record (STATE_DIR/operations/<id>.json, and --report) is written at EVERY stage before the next step
(#181-R3): the prechecks against a fresh observation (the unit's and the aux's live lifecycles, bound to the boot,
the aux capturing and its last coverage hour ok; any failure: exit 3, nothing stopped); a second observation equal to
the first immediately before the stop; stop_issued; `systemctl stop`; the stop record (`systemctl show`); with
--restart, start_issued and `systemctl start`, which a catchable TERM, HUP or INT cannot skip; the collection and G;
then the new session (when session_boot first observed it, and when it is capturing) and the per-stream boundaries.
An operation that ended between its stop and a successful start is recovered by the next run holding the lock (or
`--recover`): a restart operation's unit is started if it is not active; a stop operation is only noted.
Exit 0 = G passed (and the new session capturing), 2 = G failed or a systemctl step failed, 3 = a precheck failed
(nothing stopped), 4 = the new session not observed capturing, 1 = error (the operation record tells the stage).
Usage: stop_evidence.py [--cron] | --recover | --restart UNIT [--waiver NS/SESSION] [prechecks] [--report F]
       | --stop UNIT --resize [prechecks] [--report F]
  prechecks: --expect-session NS/SESSION --aux-session SESSION --coverage-dir DIR --window-min A-B
             --avoid HH:MM-HH:MM --min-free-bytes N
"""
from __future__ import annotations

import argparse
import calendar
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import time
from pathlib import Path
from typing import Callable, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
import session_boot as SB  # noqa: E402  (installed beside this file in /usr/local/lib/rv4prod)

UNITS = {"recorder_v4": "dev", "recorder_v4_aux": "second"}
UNIT_OF = {v: k for k, v in UNITS.items()}
CAPTURE_STREAMS = {"recorder_v4": ("pm", "spot"), "recorder_v4_aux": ("pmb", "spot")}
STREAMS = {"dev": ("pm", "spot", "ref", "book", "meta", "outcome", "ctrl"), "second": ("pmb", "spot", "ctrl")}
STATE_DIR = Path("/var/lib/rv4_stopev")
LOCK = Path("/var/lib/rv4_stopev.lock")             # permanent, never removed
RECORDS = Path("/home/ubuntu/rv4prod_records/stops")
HEALTH_DIR = Path("/home/ubuntu/rv4_quality/health")
RAW = Path("/srv/rv4prod/raw")
SB_DIR = Path("/var/lib/rv4_sessionboot")
PROC = Path("/proc")
CGROUP = Path("/sys/fs/cgroup/system.slice")
HEARTBEAT_S = 3600
SETTLE_S = 1800
FRESH_S = 60
SHOW = ("MainPID", "InvocationID", "ActiveState", "SubState", "ExecMainCode", "ExecMainStatus", "Result")
MSG_STOPPING = "de5b426a63be47a7b6ac3eaac82e2f6f"
MSG_DEACTIVATED = "7ad2d189f7e94e70a38c781354912448"
MSG_STOPPED = "9d1aaa27d60140bd96365438aad20286"
MSG_EXIT = "98e322203f7a4ed290d09fe03c09fe15"
MSG_FAILED = "d9b373ed55a64feb8242e02dbe79a49c"
SID_RE = re.compile(r"^[0-9]+_[0-9a-f]+$")


def run_cmd(args: list, timeout: float = 300) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True, timeout=timeout).stdout


def nodash(boot: str) -> str:
    return boot.replace("-", "").lower()


def sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def write_atomic(p: Path, data: bytes) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name("." + p.name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, p)


def dumps(x) -> bytes:
    return (json.dumps(x, indent=1, sort_keys=True, default=str) + "\n").encode()


# ---------------------------------------------------------------- L: lifecycle observation
def unit_show(unit: str, run: Callable = run_cmd) -> dict:
    kv = dict(x.split("=", 1) for x in run(["systemctl", "show", unit, "-p", ",".join(SHOW)]).splitlines() if "=" in x)
    return {"pid": int(kv["MainPID"]), "invocation": kv["InvocationID"], "active": kv["ActiveState"],
            "sub": kv["SubState"], "exec_main_code": int(kv["ExecMainCode"]),
            "exec_main_status": int(kv["ExecMainStatus"]), "result": kv["Result"]}


def start_ticks(proc: Path, pid: int) -> Optional[int]:
    if pid <= 0:
        return None
    try:
        return int((proc / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()[19])
    except (OSError, IndexError, ValueError):
        return None


def observe_once(run: Callable, proc: Path) -> dict:
    units = {}
    for u in UNITS:
        s = unit_show(u, run)
        s["start_ticks"] = start_ticks(proc, s["pid"])
        units[u] = s
    return {"boot_id": nodash((proc / "sys/kernel/random/boot_id").read_text().strip()), "units": units}


def observe(run: Callable = run_cmd, proc: Path = PROC) -> Optional[dict]:
    """One observation: two equal consecutive reads, else None (something changed meanwhile)."""
    a, b = observe_once(run, proc), observe_once(run, proc)
    return a if a == b else None


def record_lifecycle(obs: dict, state_dir: Path, health_dir: Optional[Path], now: float, force: bool = False) -> bool:
    st_p = state_dir / "state.json"
    try:
        st = json.loads(st_p.read_text())
    except (OSError, ValueError):
        st = {}
    if not force and st.get("last") == obs and now - st.get("last_t", 0) < HEARTBEAT_S:
        return False
    rec = {"format": 1, "t": now, **obs}
    day = state_dir / f"lifecycle_{time.strftime('%Y%m%d', time.gmtime(now))}.jsonl"
    with open(day, "ab") as fh:
        fh.write((json.dumps(rec, sort_keys=True) + "\n").encode())
        fh.flush()
        os.fsync(fh.fileno())
    write_atomic(st_p, dumps({"last": obs, "last_t": now}))
    if health_dir is not None and health_dir.is_dir():
        write_atomic(health_dir / day.name, day.read_bytes())
    return True


def lifecycle_records(state_dir: Path) -> list:
    out = []
    for p in sorted(state_dir.glob("lifecycle_*.jsonl")):
        for line in p.read_bytes().split(b"\n")[:-1]:          # a last line without its newline is not evidence
            out.append(json.loads(line))
    return out


# ---------------------------------------------------------------- inputs of a stopped session
def manifest_of(raw: Path, ns: str, sid: str) -> Optional[dict]:
    try:
        return json.loads((raw / ns / f"session_{sid}" / "session_manifest.json").read_text())
    except (OSError, ValueError):
        return None


def attribution(sb_dir: Path, ns: str, sid: str) -> dict:
    files = sorted(str(p) for p in sb_dir.glob("session_boot_*.jsonl"))
    a = SB.attribute(files)
    key = f"{ns}/session_{sid}"
    return {"session": key, "entry": a["sessions"].get(key), "conflicts": [c for c in a["conflicts"]
                                                                           if c["session"] == key]}


def tuple_of(attr: dict) -> Optional[tuple]:
    e = attr.get("entry")
    return None if not e else (nodash(e["boot_id"]), e["unit"], e["pid"], e["start_ticks"])


def lifecycle_of(recs: list, tup: tuple) -> list:
    boot, unit, pid, ticks = tup
    seen, out = set(), []
    for r in recs:
        u = (r.get("units") or {}).get(unit) or {}
        if r.get("boot_id") == boot and u.get("pid") == pid and u.get("start_ticks") == ticks:
            k = json.dumps(u, sort_keys=True)
            if k not in seen:
                seen.add(k)
                out.append({"t": r["t"], "boot_id": boot, "unit": unit, **u})
    return out


def journal_of(boot: str, inv: str, run: Callable = run_cmd) -> list:
    out = run(["journalctl", "-o", "json", "--no-pager", f"_BOOT_ID={boot}", f"INVOCATION_ID={inv}", "+",
               f"_BOOT_ID={boot}", f"_SYSTEMD_INVOCATION_ID={inv}"])
    return [json.loads(x) for x in out.splitlines() if x.strip()]


def ctrl_chunks(raw: Path, ns: str, sid: str) -> list:
    d = raw / ns / f"session_{sid}"
    gz = sorted(d.glob(f"ctrl_{sid}_*.jsonl.gz"))
    hours = sorted({p.name.split("_")[3] for p in gz})[-2:]
    return [p for p in gz if p.name.split("_")[3] in hours]


def cgroup_empty(cg: Path, unit: str) -> bool:
    procs = cg / f"{unit}.service" / "cgroup.procs"
    try:
        return procs.read_text().strip() == ""
    except FileNotFoundError:
        return True


# ---------------------------------------------------------------- G
def sink_problems(fs) -> list:
    if not isinstance(fs, dict):
        return ["final_sink_status absent"]
    bad = []
    if fs.get("state") != "closed":
        bad.append(f"state {fs.get('state')!r}")
    for k in ("failures", "unwritten", "dropped", "rejected_after_close"):
        if fs.get(k) != {}:
            bad.append(f"{k} {fs.get(k)!r}")
    for k in ("writer_alive", "compressor_alive"):
        if fs.get(k) is not False:
            bad.append(f"{k} {fs.get(k)!r}")
    for k in ("qsize", "inflight", "pending", "compress_backlog"):
        if fs.get(k) != 0 or isinstance(fs.get(k), bool):
            bad.append(f"{k} {fs.get(k)!r}")
    acc = fs.get("accounting")
    if not isinstance(acc, dict) or not acc or not all(isinstance(a, dict) and a.get("closes") is True
                                                       for a in acc.values()):
        bad.append("accounting does not close for every stream")
    return bad


def ctrl_events(d: Path) -> tuple:
    """(problems, events): the copied ctrl chunks against their manifests, and their status payload events."""
    problems, events = [], []
    gz = sorted((d / "ctrl").glob("*.jsonl.gz"))
    if not gz:
        return ["no ctrl chunk copied"], []
    for p in gz:
        try:
            man = json.loads(p.with_name(p.name[:-len(".jsonl.gz")] + ".manifest.json").read_text())
        except (OSError, ValueError):
            problems.append(f"{p.name}: no chunk manifest")
            continue
        b = p.read_bytes()
        if man.get("gz_sha256") != sha(b):
            problems.append(f"{p.name}: gz_sha256 differs from its manifest")
            continue
        for line in gzip.decompress(b).decode().splitlines():
            e = json.loads(line)
            if e.get("k") != "status":
                continue
            pl = json.loads(e["p"]) if isinstance(e.get("p"), str) else e.get("p")
            if isinstance(pl, dict) and isinstance(pl.get("event"), str):
                events.append(pl)
    return problems, events


def evaluate(d: Path, ns: str, sid: str, resize: bool = False) -> dict:
    """G over the collected copies in d (module docstring)."""
    def load(name):
        try:
            return json.loads((d / name).read_text())
        except (OSError, ValueError):
            return None
    attr, life, now_u = load("attribution.json"), load("lifecycle.json"), load("unit_now.json")
    man, sr, waiver = load("manifest.json"), load("stop_record.json"), load("waiver.json")
    journal = []
    try:
        journal = [json.loads(x) for x in (d / "journal.jsonl").read_text().splitlines() if x.strip()]
    except (OSError, ValueError):
        pass
    items, cond = {}, {}

    def item(name, ok, why=""):
        items[name] = {"pass": bool(ok), "why": "" if ok else why}

    unit = UNIT_OF[ns]
    tup = tuple_of(attr or {})
    item("attribution", tup is not None and not (attr or {}).get("conflicts") and tup[1] == unit,
         "no conflict-free session_boot attribution to this namespace's unit")
    invs = sorted({r.get("invocation") for r in (life or [])})
    X = invs[0] if len(invs) == 1 and invs[0] else None
    item("lifecycle", X is not None, f"the lifecycle tuple gives the invocations {invs}")
    pid1 = [j for j in journal if j.get("INVOCATION_ID") == X and j.get("_PID") == "1"]
    own = [j for j in journal if j.get("_SYSTEMD_INVOCATION_ID") == X and tup and j.get("_PID") == str(tup[2])]
    item("boot", X is not None and journal and all(j.get("_BOOT_ID") == tup[0] for j in journal),
         "journal records of another boot, or none")

    def of(mid):
        return [j for j in pid1 if j.get("MESSAGE_ID") == mid]
    deact, pexit, failed, stopped = of(MSG_DEACTIVATED), of(MSG_EXIT), of(MSG_FAILED), of(MSG_STOPPED)
    stopping = of(MSG_STOPPING)
    opr = load("operation.json")                               # an operation that stopped the unit (#181r1-R3) ...
    op_stopped = isinstance(opr, dict) and any(s.get("stage") == "stop_issued" for s in opr.get("stages") or [])

    def sr_is(status):                                         # ... must have its own post-stop, pre-start status
        if sr is None:
            return not op_stopped
        return (sr.get("invocation") == X and sr.get("exec_main_code") == 1 and sr.get("exec_main_status") == status
                and (status != 0 or sr.get("result") == "success"))
    item("exit", X is not None and len(deact) == 1 and not pexit and not failed and sr_is(0),
         f"deactivated {len(deact)}, process-exit {[j.get('EXIT_STATUS') for j in pexit]}, failed "
         f"{[j.get('UNIT_RESULT') for j in failed]}, stop record {sr}"
         + (" (the operation's stop status is missing: exit unknown)" if op_stopped and sr is None else ""))
    alive = (now_u or {}).get("old_process_alive")
    item("ended", X is not None and len(stopped) == 1 and alive is False,
         f"stopped records {len(stopped)}, old process alive {alive}")
    if resize:
        u, ce = (now_u or {}).get("unit") or {}, (now_u or {}).get("cgroup_empty")
        item("units_stopped", u.get("active") == "inactive" and u.get("sub") == "dead" and ce is True,
             f"unit {u}, cgroup empty {ce}")
    m = man or {}
    item("manifest_clean", m.get("clean") is True, f"clean {m.get('clean')!r}")
    item("cleanup_errors", m.get("cleanup_errors") == {}, f"cleanup_errors {m.get('cleanup_errors')!r}")
    sp = sink_problems(m.get("final_sink_status"))
    item("sink", not sp, "; ".join(sp))
    cp, ev = ctrl_events(d)
    item("ctrl_chunks", not cp, "; ".join(cp))
    item("session_stop", any(e.get("event") == "session_stop" and e.get("session") == sid for e in ev),
         "no session_stop event of the session")
    pst = [e for e in ev if e.get("event") == "producer_stop_timeout"]
    item("no_producer_stop_timeout", not pst, f"{len(pst)} producer_stop_timeout events")
    waived = []
    if waiver is not None and waiver.get("session") == f"{ns}/{sid}":
        nc = []
        for j in own:
            try:
                x = json.loads(j.get("MESSAGE") or "")
            except (TypeError, ValueError):
                continue
            if isinstance(x, dict) and x.get("recorder_v4") == "RAW SESSION NOT CLEAN":
                nc.append(x)
        ps = nc[0].get("producers_stopped") if len(nc) == 1 else None
        cond["one_not_clean_record"] = len(nc) == 1
        cond["producers_stopped_typed"] = (isinstance(ps, dict) and bool(ps)
                                           and all(isinstance(v, bool) for v in ps.values()))
        cond["producers_true"] = cond["producers_stopped_typed"] and ps.get("producers") is True
        falses = [k for k, v in (ps or {}).items() if v is False] if cond["producers_stopped_typed"] else []
        cond["only_feed_stops_false"] = bool(falses) and all(k.startswith("stop ") for k in falses)
        cond["errors_empty"] = len(nc) == 1 and nc[0].get("errors") == {}
        cond["exit_3"] = (len(pexit) == 1 and pexit[0].get("EXIT_CODE") == "exited"
                          and pexit[0].get("EXIT_STATUS") == "3" and len(failed) == 1
                          and failed[0].get("UNIT_RESULT") == "exit-code" and not deact and sr_is(3))
        cond["one_matching_ctrl_event"] = (len(pst) == 1 and pst[0].get("stopped") == ps
                                           and pst[0].get("errors") == {})
        if all(cond.values()):
            for k in ("exit", "manifest_clean", "no_producer_stop_timeout"):
                if not items[k]["pass"]:
                    waived.append(k)
    ok = all(v["pass"] for k, v in items.items() if k not in waived)
    return {"tool": "stop_evidence.py", "tool_sha256": sha(Path(__file__).read_bytes()), "namespace": ns,
            "session": sid, "unit": unit, "resize": resize, "invocation": X, "items": items, "waived": waived,
            "waiver_conditions": cond or None, "pass": ok,
            "stop_command_t": int(stopping[0]["__REALTIME_TIMESTAMP"]) / 1e6 if len(stopping) == 1 else None,
            "stopped_t": int(stopped[0]["__REALTIME_TIMESTAMP"]) / 1e6 if len(stopped) == 1 else None,
            "files": {str(p.relative_to(d)): sha(p.read_bytes()) for p in sorted(d.rglob("*"))
                      if p.is_file() and p.name != "gate.json"}}


# ---------------------------------------------------------------- collection
class Ctx:
    def __init__(self, raw=RAW, sb_dir=SB_DIR, state_dir=STATE_DIR, records=RECORDS, health_dir=HEALTH_DIR,
                 proc=PROC, cgroup=CGROUP, run: Callable = run_cmd, now: Callable = time.time,
                 sleep: Callable = time.sleep):
        self.raw, self.sb_dir, self.state_dir, self.records = Path(raw), Path(sb_dir), Path(state_dir), Path(records)
        self.health_dir = Path(health_dir) if health_dir else None
        self.proc, self.cgroup, self.run, self.now, self.sleep = Path(proc), Path(cgroup), run, now, sleep
        self.release: Optional[Callable] = None                  # an operation's lock release (main sets it)


def jload(p: Path, default=None):
    try:
        return json.loads(p.read_text())
    except (OSError, ValueError):
        return default


def note_pending(c: Ctx, key: str, why: str, **kw) -> None:
    """Queue a stop (key NS/SESSION) or an ended lifecycle (NS/lifecycle:INVOCATION) durably, with the time it was
    first seen: the settle timer survives a collector restart (#181-R2)."""
    p = c.state_dir / "pending.json"
    q = jload(p, {})
    if key not in q:
        q[key] = {"since": c.now(), "why": why, **kw}
        write_atomic(p, dumps(q))


def drop_pending(c: Ctx, key: str) -> None:
    p = c.state_dir / "pending.json"
    q = jload(p, {})
    if key in q:
        del q[key]
        write_atomic(p, dumps(q))


def op_for(c: Ctx, ns: str, sid: str) -> Optional[dict]:
    """The newest operation record whose old session is this one (its stop record, waiver and mode)."""
    best = None
    for p in sorted((c.state_dir / "operations").glob("*.json")):
        op = jload(p)
        if op and op.get("namespace") == ns and op.get("old_session") == sid:
            best = op
    return best


def collect(c: Ctx, ns: str, sid: str) -> Optional[dict]:
    """The session's evidence and gate.json, or None while its lifecycle has not visibly ended and it has not
    settled (retry).  An operation's persisted stop record, waiver and resize mode are used whoever collects."""
    out = c.records / ns / f"session_{sid}"
    if (out / "gate.json").exists():
        publish(c, ns, sid)
        return json.loads((out / "gate.json").read_text())
    op = op_for(c, ns, sid)
    stop_record = (op or {}).get("stop_record")
    waiver = {"session": op["waiver"]} if op and op.get("waiver") else None
    resize = bool((op or {}).get("resize"))
    man = manifest_of(c.raw, ns, sid)
    attr = attribution(c.sb_dir, ns, sid)
    tup = tuple_of(attr)
    life = lifecycle_of(lifecycle_records(c.state_dir), tup) if tup else []
    invs = {r["invocation"] for r in life}
    journal = journal_of(tup[0], next(iter(invs)), c.run) if tup and len(invs) == 1 else []
    ended = any(j.get("MESSAGE_ID") == MSG_STOPPED for j in journal)
    alive = tup is not None and start_ticks(c.proc, tup[2]) == tup[3]
    q = jload(c.state_dir / "pending.json", {})
    since = (q.get(f"{ns}/{sid}") or {}).get("since") or (man or {}).get("stopped_wall")
    if since is None:
        note_pending(c, f"{ns}/{sid}", "collect")
        since = c.now()
    if (not ended or alive) and c.now() - since < SETTLE_S:
        return None
    unit = UNIT_OF[ns]
    tmp = c.records / ns / f".session_{sid}.tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    (tmp / "ctrl").mkdir(parents=True)
    src = c.raw / ns / f"session_{sid}" / "session_manifest.json"
    if src.exists():
        shutil.copyfile(src, tmp / "manifest.json")
    for p in ctrl_chunks(c.raw, ns, sid):
        shutil.copyfile(p, tmp / "ctrl" / p.name)
        mp = p.with_name(p.name[:-len(".jsonl.gz")] + ".manifest.json")
        if mp.exists():
            shutil.copyfile(mp, tmp / "ctrl" / mp.name)
    write_atomic(tmp / "journal.jsonl", "".join(json.dumps(j, sort_keys=True) + "\n" for j in journal).encode())
    write_atomic(tmp / "attribution.json", dumps(attr))
    write_atomic(tmp / "lifecycle.json", dumps(life))
    write_atomic(tmp / "unit_now.json", dumps({"t": c.now(), "unit": unit_show(unit, c.run),
                                               "old_process_alive": alive,
                                               "cgroup_empty": cgroup_empty(c.cgroup, unit)}))
    if op is not None:
        write_atomic(tmp / "operation.json", dumps(op))
    if stop_record is not None:
        write_atomic(tmp / "stop_record.json", dumps(stop_record))
    if waiver is not None:
        write_atomic(tmp / "waiver.json", dumps(waiver))
    g = evaluate(tmp, ns, sid, resize)
    write_atomic(tmp / "gate.json", dumps(g))
    os.replace(tmp, out)
    drop_pending(c, f"{ns}/{sid}")
    publish(c, ns, sid)
    return g


def tar_of(d: Path, prefix: str) -> bytes:
    """A reproducible tar.gz of d's files (sorted names, fixed times and owners)."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for p in sorted(d.rglob("*")):
            if p.is_file():
                ti = tf.gettarinfo(str(p), arcname=f"{prefix}/{p.relative_to(d).as_posix()}")
                ti.mtime, ti.uid, ti.gid, ti.uname, ti.gname, ti.mode = 0, 0, 0, "", "", 0o644
                with open(p, "rb") as fh:
                    tf.addfile(ti, fh)
    return gzip.compress(buf.getvalue(), mtime=0)


def publish(c: Ctx, ns: str, sid: str) -> bool:
    """The flat health copies of a committed evidence directory (#181-R5): retried every run until both files exist,
    then marked.  The gate's existence never stands in for its publication."""
    mark = c.state_dir / "published" / f"{ns}_session_{sid}"
    if mark.exists():
        return True
    out = c.records / ns / f"session_{sid}"
    if c.health_dir is None or not c.health_dir.is_dir() or not (out / "gate.json").exists():
        return False
    write_atomic(c.health_dir / f"stop_{ns}_session_{sid}.tar.gz", tar_of(out, f"session_{sid}"))
    write_atomic(c.health_dir / f"gate_{ns}_session_{sid}.json", (out / "gate.json").read_bytes())
    write_atomic(mark, dumps({"t": c.now()}))
    return True


def sessions_of(c: Ctx, tup: tuple) -> list:
    """The (namespace, session) pairs session_boot attributes to a lifecycle tuple."""
    files = sorted(str(p) for p in c.sb_dir.glob("session_boot_*.jsonl"))
    a = SB.attribute(files)
    out = []
    for key, e in a["sessions"].items():
        if (nodash(e["boot_id"]), e["unit"], e["pid"], e["start_ticks"]) == tuple(tup[:4]):
            ns, s = key.split("/", 1)
            out.append((ns, s[len("session_"):]))
    return sorted(out)


def ended_lifecycles(prev: Optional[dict], obs: dict) -> list:
    """The lifecycles of the previous observation that the new one no longer shows: (boot, unit, pid, ticks, inv)."""
    out = []
    for unit, u in ((prev or {}).get("units") or {}).items():
        if not isinstance(u, dict) or not u.get("pid") or u.get("start_ticks") is None:
            continue
        v = (obs.get("units") or {}).get(unit) or {}
        if prev.get("boot_id") != obs.get("boot_id") or any(v.get(k) != u.get(k)
                                                            for k in ("pid", "start_ticks", "invocation")):
            out.append((prev["boot_id"], unit, u["pid"], u["start_ticks"], u.get("invocation")))
    return out


def queue_ended(c: Ctx, prev: Optional[dict], obs: dict) -> None:
    """#181-R2: every observed lifecycle that ended is reconciled, whether or not its session wrote a final manifest:
    its sessions are queued, or the lifecycle itself when no session is attributed (yet)."""
    for tup in ended_lifecycles(prev, obs):
        ss = sessions_of(c, tup)
        for ns, sid in ss:
            if not (c.records / ns / f"session_{sid}" / "gate.json").exists():
                note_pending(c, f"{ns}/{sid}", "lifecycle ended")
        if not ss:
            note_pending(c, f"{UNITS[tup[1]]}/lifecycle:{tup[4]}", "lifecycle ended without an attributed session",
                         tuple=list(tup))


def advance(c: Ctx, obs: dict, force: bool = False) -> bool:
    """EVERY advancement of the observation baseline (cron and both operation-path writes) first queues the
    lifecycles it ends (#181r1-R2).  The queue is written before state.json moves, so an interruption between the two
    only repeats the idempotent queueing."""
    queue_ended(c, (jload(c.state_dir / "state.json", {}) or {}).get("last"), obs)
    return record_lifecycle(obs, c.state_dir, c.health_dir, c.now(), force=force)


def resolve_lifecycle(c: Ctx, key: str, entry: dict) -> Optional[dict]:
    """A queued lifecycle: its sessions once attributed, or after SETTLE_S a durable FAILED record of a lifecycle
    without a session."""
    tup = entry.get("tuple") or []
    ss = sessions_of(c, tup) if len(tup) == 5 else []
    if ss:
        for ns, sid in ss:
            note_pending(c, f"{ns}/{sid}", "lifecycle ended")
        drop_pending(c, key)
        return None
    if c.now() - entry["since"] < SETTLE_S:
        return None
    ns, inv = key.split("/lifecycle:", 1)
    rec = {"tool": "stop_evidence.py", "namespace": ns, "lifecycle": tup, "pass": False,
           "why": "an observed lifecycle ended with no session attributed to it within SETTLE_S", "t": c.now()}
    write_atomic(c.records / ns / f"lifecycle_{inv}.json", dumps(rec))
    drop_pending(c, key)
    publish_lifecycle(c, ns, inv)
    return rec


def publish_lifecycle(c: Ctx, ns: str, inv: str) -> bool:
    """The health copy of a lifecycle failure record, retried every run until done (as publish())."""
    mark = c.state_dir / "published" / f"{ns}_lifecycle_{inv}"
    src = c.records / ns / f"lifecycle_{inv}.json"
    if mark.exists():
        return True
    if c.health_dir is None or not c.health_dir.is_dir() or not src.exists():
        return False
    write_atomic(c.health_dir / f"gate_{ns}_lifecycle_{inv}.json", src.read_bytes())
    write_atomic(mark, dumps({"t": c.now()}))
    return True


def pending_stops(c: Ctx) -> list:
    """The stops to collect: queued ones (pending.json) and every session stopped after the installation without a
    record; each new one is queued (its settle timer starts)."""
    try:
        since = float((c.state_dir / "installed_at").read_text())
    except (OSError, ValueError):
        return []
    for ns in UNIT_OF:
        for d in sorted((c.raw / ns).glob("session_*")):
            sid = d.name[len("session_"):]
            if not SID_RE.match(sid) or (c.records / ns / d.name / "gate.json").exists():
                continue
            m = manifest_of(c.raw, ns, sid)
            if m and isinstance(m.get("stopped_wall"), (int, float)) and m["stopped_wall"] >= since:
                note_pending(c, f"{ns}/{sid}", "final manifest")
    return sorted(k for k in jload(c.state_dir / "pending.json", {}) if "/lifecycle:" not in k)


# ---------------------------------------------------------------- restart operation
def newest_sb(sb_dir: Path) -> Optional[dict]:
    files = sorted(sb_dir.glob("session_boot_*.jsonl"))
    if not files:
        return None
    lines = files[-1].read_bytes().split(b"\n")[:-1]
    return json.loads(lines[-1]) if lines else None


TAIL_BYTES = 1 << 16


def last_envelope(path: Path) -> Optional[dict]:
    """The last complete envelope of a part file (.jsonl.part: its tail only) or a chunk (.jsonl.gz: streamed, so a
    chunk of hundreds of MB never sits in memory)."""
    try:
        if path.name.endswith(".part"):
            with open(path, "rb") as fh:
                fh.seek(0, 2)
                fh.seek(max(0, fh.tell() - TAIL_BYTES))
                lines = fh.read().split(b"\n")
        else:
            last = b""
            with gzip.open(path, "rb") as fh:
                for line in fh:
                    last = line
            lines = [last]
    except (OSError, EOFError, gzip.BadGzipFile):
        return None
    for line in reversed(lines):
        if line.strip().endswith(b"}"):                          # a partial last line is skipped
            try:
                return json.loads(line)
            except ValueError:
                continue
    return None


def first_envelope(path: Path) -> Optional[dict]:
    """The first complete envelope of a chunk or a part file, streamed."""
    try:
        with (gzip.open(path, "rb") if path.name.endswith(".gz") else open(path, "rb")) as fh:
            for line in fh:
                if not line.endswith(b"\n"):
                    return None                                  # still being written
                try:
                    return json.loads(line)
                except ValueError:
                    continue
    except (OSError, EOFError, gzip.BadGzipFile):
        return None
    return None


def stream_files(raw: Path, ns: str, sid: str, stream: str) -> list:
    d = raw / ns / f"session_{sid}"
    return sorted(list(d.glob(f"{stream}_{sid}_*.jsonl.gz")) + list(d.glob(f"{stream}_{sid}_*.jsonl.part")),
                  key=lambda p: (p.name.split("_")[3], p.name.split("_")[4].split(".")[0], p.name.endswith(".part")))


def capturing(c: Ctx, unit: str, sid: str) -> dict:
    """Per capture stream of the unit: the newest envelope's wall time and whether it is within FRESH_S."""
    out = {}
    for s in CAPTURE_STREAMS[unit]:
        fs = stream_files(c.raw, UNITS[unit], sid, s)
        e = last_envelope(fs[-1]) if fs else None
        t = e.get("t") if e else None
        out[s] = {"t": t, "fresh": isinstance(t, (int, float)) and c.now() - t <= FRESH_S}
    return out


def boundaries(c: Ctx, unit: str, old: str, new: str) -> dict:
    """Per stream of the namespace: the old session's last envelope and the new one's first (m and wall t)."""
    out = {}
    for s in STREAMS[UNITS[unit]]:
        fo, fn = stream_files(c.raw, UNITS[unit], old, s), stream_files(c.raw, UNITS[unit], new, s)
        a = last_envelope(fo[-1]) if fo else None
        b = first_envelope(fn[0]) if fn else None
        out[s] = {"old_last": {"m": a.get("m"), "t": a.get("t")} if a else None,
                  "new_first": {"m": b.get("m"), "t": b.get("t")} if b else None}
        if a and b and isinstance(a.get("m"), int) and isinstance(b.get("m"), int):
            out[s]["gap_m_ns"] = b["m"] - a["m"]
            out[s]["gap_wall_s"] = b["t"] - a["t"]
    return out


def observed_session(rec: Optional[dict], unit: str, pid: int, ticks: int, boot: str) -> Optional[str]:
    """The one session session_boot's record lists for this unit's process in this boot, else None (#181-R1)."""
    u = ((rec or {}).get("units") or {}).get(unit) or {}
    if nodash((rec or {}).get("boot_id") or "") != boot or u.get("status") != "observed" or u.get("pid") != pid \
            or u.get("start_ticks") != ticks:
        return None
    ss = [s for s in u.get("sessions") or [] if s.startswith(f"{UNITS[unit]}/session_")]
    return ss[0][len(f"{UNITS[unit]}/session_"):] if len(ss) == 1 else None


def last_coverage(c: Ctx, cov_dir: Path, ns: str, sid: str) -> dict:
    """The session's status in the newest coverage hour of its namespace; ok only for an hour that ended at most 2 h
    ago."""
    files = sorted(cov_dir.glob(f"coverage_{ns}_[0-9]*.json"))
    if not files:
        return {"ok": False, "why": "no coverage file"}
    h = files[-1].name[len(f"coverage_{ns}_"):-len(".json")]
    try:
        end = calendar.timegm(time.strptime(h, "%Y%m%d%H")) + 3600
    except ValueError:
        return {"ok": False, "why": f"unparsable {files[-1].name}"}
    st = (((jload(files[-1], {}) or {}).get("sessions") or {}).get(f"session_{sid}") or {}).get("status")
    return {"hour": h, "status": st, "ok": st == "ok" and c.now() - end <= 7200}


def prechecks(c: Ctx, a, old_sid: str, unit: str, obs: dict) -> list:
    bad = []
    t = time.gmtime(c.now())
    if a.expect_session and a.expect_session != f"{UNITS[unit]}/{old_sid}":
        bad.append(f"the unit's session is {UNITS[unit]}/{old_sid}, not {a.expect_session}")
    if a.window_min:
        lo, hi = (int(x) for x in a.window_min.split("-"))
        if not lo <= t.tm_min % 15 <= hi:
            bad.append(f"minute {t.tm_min} is outside {lo}-{hi} of its window")
    if a.avoid:
        lo, hi = ((int(x[:2]) * 60 + int(x[3:])) for x in a.avoid.split("-"))
        if lo <= t.tm_hour * 60 + t.tm_min < hi:
            bad.append(f"inside {a.avoid} UTC")
    if a.min_free_bytes and shutil.disk_usage("/").free < a.min_free_bytes:
        bad.append("free space below the margin")
    if a.aux_session:                                           # the aux's LIVE lifecycle (#181-R1)
        ux = obs["units"]["recorder_v4_aux"]
        sid = observed_session(newest_sb(c.sb_dir), "recorder_v4_aux", ux["pid"], ux["start_ticks"], obs["boot_id"])
        if ux["active"] != "active" or sid != a.aux_session:
            bad.append(f"the aux is not active in its observed session {a.aux_session} (now {ux['active']}, {sid})")
        else:
            cap = capturing(c, "recorder_v4_aux", sid)
            if not all(v["fresh"] for v in cap.values()):
                bad.append(f"the aux is not capturing: {cap}")
            if a.coverage_dir:
                cov = last_coverage(c, Path(a.coverage_dir), "second", sid)
                if not cov["ok"]:
                    bad.append(f"the aux's last coverage hour is not ok: {cov}")
    return bad


class Interrupted(Exception):
    """A catchable TERM, HUP or INT during an operation (#181-R3)."""


def op_stage(c: Ctx, op: dict, report: Optional[str], name: str, **kw) -> None:
    """Record a stage durably (the operation's file in STATE_DIR/operations, and the caller's report)."""
    op["stages"].append({"stage": name, "t": c.now(), **kw})
    op.update(kw)
    data = dumps(op)
    write_atomic(c.state_dir / "operations" / f"{op['id']}.json", data)
    if report:
        write_atomic(Path(report), data)


def same_lifecycles(a: Optional[dict], b: Optional[dict]) -> bool:
    return a is not None and b is not None and a["boot_id"] == b["boot_id"] and all(
        a["units"][u][k] == b["units"][u][k] for u in UNITS for k in ("pid", "start_ticks", "invocation", "active"))


def operate(c: Ctx, a) -> tuple:
    """--restart / --stop: (exit code, the operation record).  Every stage is persisted before the next step: the
    intent before the stop, the stop status before the start (#181-R3)."""
    import signal
    unit = a.restart or a.stop
    ns = UNITS[unit]
    op = {"id": f"{int(c.now() * 1000)}_{unit}", "unit": unit, "namespace": ns,
          "mode": "restart" if a.restart else "stop", "resize": bool(a.resize), "waiver": a.waiver, "stages": []}
    obs = observe(c.run, c.proc)
    old = None
    if obs is not None:
        u = obs["units"][unit]
        old = observed_session(newest_sb(c.sb_dir), unit, u["pid"], u["start_ticks"], obs["boot_id"])
    if obs is None or obs["units"][unit]["active"] != "active" or old is None:
        op_stage(c, op, a.report, "precheck_failed", precheck=[f"{unit} is not active in one observed session"])
        return 3, op
    op.update(old_session=old, old=obs["units"][unit], boot_id=obs["boot_id"])
    bad = prechecks(c, a, old, unit, obs)
    if bad:
        op_stage(c, op, a.report, "precheck_failed", precheck=bad)
        return 3, op
    advance(c, obs, force=True)
    if not same_lifecycles(obs, observe(c.run, c.proc)):          # immediately before the stop: nothing changed
        op_stage(c, op, a.report, "precheck_failed", precheck=["a unit's lifecycle changed just before the stop"])
        return 3, op
    op_stage(c, op, a.report, "stop_issued", stop_command_wall=c.now())
    note_pending(c, f"{ns}/{old}", "operation", operation=op["id"])

    def interrupted(signum, frame):
        raise Interrupted(signum)
    sigs = [s for s in (getattr(signal, n, None) for n in ("SIGTERM", "SIGHUP", "SIGINT")) if s is not None]
    saved = {s: signal.signal(s, interrupted) for s in sigs}
    try:
        op_stage(c, op, a.report, "stopped", stop_rc=try_run(c, ["systemctl", "stop", unit], 300))
        sr = unit_show(unit, c.run)
        sr["t"] = c.now()
        op_stage(c, op, a.report, "stop_record", stop_record=sr)
    finally:
        if a.restart:                                           # once the stop is issued, --restart always starts
            for s in sigs:
                signal.signal(s, signal.SIG_IGN)
            op["start_reference"] = c.now()                    # #181r1-R1: before the start command
            try:
                op_stage(c, op, a.report, "start_issued", start_reference=op["start_reference"])
            except Exception:  # noqa: BLE001  (a failed record never prevents the start)
                pass
            rc = try_run(c, ["systemctl", "start", unit], 120)
            try:
                op_stage(c, op, a.report, "started", start_rc=rc, start_command_wall=c.now())
            except Exception:  # noqa: BLE001
                pass
        for s, h in saved.items():
            signal.signal(s, h)
    errs = []
    if op.get("stop_rc"):
        errs.append(f"systemctl stop {op['stop_rc']!r}")
    if (op.get("stop_record") or {}).get("invocation") != op["old"]["invocation"]:
        errs.append("no stop record, or the unit's invocation changed during the stop")
    if a.restart and op.get("start_rc"):
        errs.append(f"systemctl start {op['start_rc']!r}")
    o2 = observe(c.run, c.proc)
    if o2 is not None:
        advance(c, o2)
    g = None
    for _ in range(60):
        g = collect(c, ns, old)
        if g is not None:
            break
        c.sleep(2)
    op_stage(c, op, a.report, "gated", gate_pass=None if g is None else g["pass"], errors=errs,
             gate_waived=None if g is None else g["waived"])
    if c.release is not None:                                   # the wait below needs no lock: L runs meanwhile
        c.release()
    rc = 0 if g is not None and g["pass"] and not errs else 2
    if a.restart:
        new = wait_new(c, unit, old, a.wait_new_s, op)
        op_stage(c, op, a.report, "new_session", new_session=new)
        if rc == 0 and new is None:
            rc = 4
    op_stage(c, op, a.report, "done", rc=rc)
    return rc, op


def recover_ops(c: Ctx) -> list:
    """Operations that ended between the stop and a successful start (#181-R3/R4).  The caller holds the lock, so
    none is running.  A restart operation's unit is started if it is not active; a stop operation (RZ) is never
    started here, only noted.  Each outcome is a durable stage; a recovery runs once per operation."""
    out = []
    for p in sorted((c.state_dir / "operations").glob("*.json")):
        op = jload(p)
        if not op:
            continue
        names = [s["stage"] for s in op.get("stages", [])]
        if "stop_issued" not in names or "recovered" in names or "noted_incomplete" in names:
            continue
        if op.get("mode") == "restart" and "started" in names and op.get("start_rc") == 0:
            continue
        if op.get("mode") == "stop":
            if "stop_record" not in names:
                op_stage(c, op, None, "noted_incomplete")
                out.append(op)
            continue
        st = unit_show(op["unit"], c.run)
        if st["active"] in ("active", "activating", "reloading"):
            op_stage(c, op, None, "recovered", found=st["active"], by="recovery")
        else:
            op_stage(c, op, None, "recovered", by="recovery", found=st["active"],
                     recovery_start_rc=try_run(c, ["systemctl", "start", op["unit"]], 120))
        out.append(op)
    return out


def try_run(c: Ctx, args: list, timeout: float):
    """0, or the command's failure (exit status or exception name): recorded, never raised."""
    try:
        c.run(args, timeout=timeout)
        return 0
    except subprocess.CalledProcessError as e:
        return e.returncode
    except Interrupted:
        raise
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


def first_observation(c: Ctx, unit: str, sid: str, pid: int, ticks: int, boot: str) -> Optional[dict]:
    """The earliest session_boot record that lists this session under this unit's process in this boot: its own t
    and its identity (file, offset, sha256 of the line)."""
    for p in sorted(c.sb_dir.glob("session_boot_*.jsonl")):
        off = 0
        for raw in p.read_bytes().split(b"\n")[:-1]:
            line_off, off = off, off + len(raw) + 1
            rec = json.loads(raw)
            if observed_session(rec, unit, pid, ticks, boot) == sid:
                return {"t": rec.get("t"), "file": p.name, "offset": line_off, "sha256": sha(raw + b"\n")}
    return None


def wait_new(c: Ctx, unit: str, old: str, wait_s: float, op: dict) -> Optional[str]:
    """The new session once session_boot observes it in this boot and it is capturing (within wait_s).  For the
    session RETURNED, its first session_boot observation is found afterwards and measured from the start reference
    persisted before the start command (E0's five-minute criterion, #181r1-R1), independently of the collection and
    capture waits; a candidate that is not returned leaves no timing."""
    deadline = c.now() + wait_s
    while c.now() < deadline:
        o3 = observe(c.run, c.proc)
        if o3 is not None:
            v = o3["units"][unit]
            new = observed_session(newest_sb(c.sb_dir), unit, v["pid"], v["start_ticks"], o3["boot_id"])
            if new and new != old:
                cap = capturing(c, unit, new)
                if all(x["fresh"] for x in cap.values()):
                    fo = first_observation(c, unit, new, v["pid"], v["start_ticks"], o3["boot_id"])
                    ref = op.get("start_reference")
                    op.update(new=v, capturing=cap, boundaries=boundaries(c, unit, old, new),
                              new_first_observation=fo,
                              new_observed_after_s=(fo["t"] - ref) if fo and isinstance(fo.get("t"), (int, float))
                              and isinstance(ref, (int, float)) else None)
                    return new
        c.sleep(10)
    op["new_session_error"] = f"no new session observed capturing within {wait_s} s"
    return None


def main(argv: Optional[list] = None, c: Optional[Ctx] = None) -> int:
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--cron", action="store_true")
    g.add_argument("--restart", choices=sorted(UNITS))
    g.add_argument("--stop", choices=sorted(UNITS))
    g.add_argument("--recover", action="store_true")
    ap.add_argument("--resize", action="store_true")
    ap.add_argument("--waiver")
    ap.add_argument("--expect-session")
    ap.add_argument("--aux-session")
    ap.add_argument("--coverage-dir")
    ap.add_argument("--window-min")
    ap.add_argument("--avoid")
    ap.add_argument("--min-free-bytes", type=int)
    ap.add_argument("--wait-new-s", type=int, default=600)
    ap.add_argument("--report")
    a = ap.parse_args(argv)
    c = c or Ctx()
    if a.resize and not a.stop or a.waiver and not a.restart:
        print("stop_evidence: --resize goes with --stop, --waiver with --restart")
        return 1
    if not c.state_dir.is_dir():
        print("stop_evidence: not installed (no state directory); nothing done")
        return 0
    import fcntl                                               # Linux only; the module itself imports anywhere
    with open(LOCK if c.state_dir == STATE_DIR else c.state_dir / ".lock", "a") as lk:
        if a.restart or a.stop or a.recover:
            fcntl.flock(lk, fcntl.LOCK_EX)                      # it waits for a cron run to finish
            c.release = lambda: fcntl.flock(lk, fcntl.LOCK_UN)
            if a.recover:
                ops = recover_ops(c)
                print(dumps([{k: o.get(k) for k in ("id", "unit", "mode", "stages")} for o in ops]).decode())
                return 0
            rc, op = operate(c, a)
            sys.stdout.write(dumps(op).decode())
            return rc
        try:
            fcntl.flock(lk, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print("stop_evidence: an operation or a previous run holds the lock; skipped")
            return 0
        obs = observe(c.run, c.proc)
        if obs is not None:
            advance(c, obs)
        for op in recover_ops(c):
            print(f"stop_evidence: operation {op['id']}: {op['stages'][-1]}")
        for key, entry in sorted(jload(c.state_dir / "pending.json", {}).items()):
            if "/lifecycle:" in key:
                r = resolve_lifecycle(c, key, entry)
                if r is not None:
                    print(f"stop_evidence: {key}: FAILED (no session attributed)")
        for key in pending_stops(c):
            ns, sid = key.split("/", 1)
            g = collect(c, ns, sid)
            if g is not None:
                print(f"stop_evidence: {ns}/session_{sid}: G {'PASS' if g['pass'] else 'FAIL'} "
                      f"{[k for k, v in g['items'].items() if not v['pass']]}")
        for ns in UNIT_OF:                                      # gated but not yet published (#181-R5)
            for d in sorted((c.records / ns).glob("session_*")):
                if (d / "gate.json").exists():
                    publish(c, ns, d.name[len("session_"):])
            for f in sorted((c.records / ns).glob("lifecycle_*.json")):
                publish_lifecycle(c, ns, f.name[len("lifecycle_"):-len(".json")])
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:  # noqa: BLE001
        print(f"stop_evidence: ERROR {type(e).__name__}: {e}")
        sys.exit(1)
