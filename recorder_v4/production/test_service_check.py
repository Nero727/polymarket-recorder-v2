"""Tests of service_check.py (QMS #147): the baseline, drift (new running, transient, new enabled, failed, expected
not active), the first run after a boot, the storage margin and its warning.
Run: python -m pytest -q test_service_check.py
"""
import json
import sys
from pathlib import Path
from types import SimpleNamespace

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import service_check as S  # noqa: E402
import pytest  # noqa: E402

T = 1792346400.0                                       # 2026-10-18 18:00 UTC


class Box:
    def __init__(self):
        self.running = ["cron.service", "recorder_v4.service", "recorder_v4_aux.service", "ssh.service",
                        "chrony.service", "trades_sidecar.service"]
        self.enabled = ["cron.service", "recorder_v4.service", "rv4prod-watch.timer"]
        self.failed, self.inactive, self.since = [], set(), {}

    def run(self, cmd, **kw):
        if cmd[:2] == ["systemctl", "list-units"] and "--state=running" in cmd:
            out = "".join(f"{u}  loaded active running x\n" for u in self.running)
        elif cmd[:2] == ["systemctl", "list-unit-files"]:
            out = "".join(f"{u}  enabled enabled\n" for u in self.enabled)
        elif cmd[:2] == ["systemctl", "list-units"] and "--state=failed" in cmd:
            out = "".join(f"{u}  loaded failed failed x\n" for u in self.failed)
        elif cmd[:2] == ["systemctl", "is-active"]:
            return SimpleNamespace(stdout="inactive\n" if cmd[2] in self.inactive else "active\n",
                                   returncode=3 if cmd[2] in self.inactive else 0)
        elif cmd[:2] == ["systemctl", "show"]:
            out = f"@{int(self.since.get(cmd[2], T - 86400))}\n"
        else:
            raise AssertionError(cmd)
        return SimpleNamespace(stdout=out, returncode=0)


def stamp(t):
    import time
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


def quality(tmp, t=T, mindex="done", union="done", attention=0, raised=()):
    """The research pipeline's status files under a QUALITY directory."""
    q = tmp / "q"
    for d in ("mindex/.status", "union/.status", "union/.attempts"):
        (q / d).mkdir(parents=True, exist_ok=True)
    (q / "mindex/.status/ledger.json").write_text(json.dumps({"needs_attention": [{"x": i} for i in range(attention)]}))
    (q / "mindex/.status/last_run.json").write_text(json.dumps({"outcome": mindex, "at_utc": stamp(t - 600),
                                                                "detail": "d"}))
    (q / "union/.status/last_run.json").write_text(json.dumps({"outcome": union, "at_utc": stamp(t - 600),
                                                               "detail": ""}))
    for r in raised:
        (q / "union/.attempts" / f"{r}.json").write_text(json.dumps({"outcome": "error"}))
    (q / "union/.attempts/ok_2026101800.json").write_text(json.dumps({"outcome": "written"}))
    return q


def go(tmp, box, t=T, free=13_000_000_000, boot=T - 86400, q=None):
    return S.check(run=box.run, now=lambda: t, health=tmp, free=lambda: free, btime=lambda: boot,
                   mem=lambda: {"mem_available_mib": 1200, "swap_used_mib": 70},
                   quality=q if q is not None else quality(tmp, t))


def test_the_baseline_is_written_once(tmp_path):
    box = Box()
    b = S.baseline(run=box.run, now=lambda: T, health=tmp_path)
    assert b["running"] == sorted(box.running) and "rv4prod-watch.timer" in b["enabled"]
    with pytest.raises(SystemExit):
        S.baseline(run=box.run, now=lambda: T, health=tmp_path)


def test_drift_is_reported_and_transient_units_are_not_warned(tmp_path):
    box = Box()
    S.baseline(run=box.run, now=lambda: T - 3600, health=tmp_path)
    rec, warns = go(tmp_path, box)
    assert warns == [] and rec["first_since_boot"] is True
    box.running += ["recorder_v2.service", "apt-daily.service"]
    box.since["apt-daily.service"] = T + 3600 - 60                                  # a oneshot that just started
    box.enabled += ["recorder_v2.service"]
    box.failed = ["fwupd-refresh.service"]
    box.inactive = {"recorder_v4_aux.service"}
    rec, warns = go(tmp_path, box, t=T + 3600)
    assert rec["new_running"] == ["recorder_v2.service"] and rec["transient"] == ["apt-daily.service"]
    assert rec["new_enabled"] == ["recorder_v2.service"] and rec["failed"] == ["fwupd-refresh.service"]
    assert rec["expected_not_active"] == ["recorder_v4_aux.service"] and len(warns) == 4
    assert rec["first_since_boot"] is False
    assert len((tmp_path / "service_check.jsonl").read_text().splitlines()) == 2


def test_the_storage_margin_and_its_warning(tmp_path):
    box = Box()
    S.baseline(run=box.run, now=lambda: T - 10 * 3600, health=tmp_path)
    for h, f in ((4, 15_000_000_000), (3, 14_500_000_000), (2, 14_000_000_000)):
        go(tmp_path, box, t=T - h * 3600, free=f)                                    # -0.5 GB/h
    rec, warns = go(tmp_path, box, t=T, free=13_000_000_000)
    assert rec["rate_b_per_h"] == 500_000_000 and rec["hours_to_aux_guard"] == 14.0
    assert rec["hours_to_main_guard"] == 23.0 and any("local margin 23.0 h" in w for w in warns)
    night = S.margin([{"t": T - 2.5 * 3600, "free_b": 15_000_000_000}], T - 17 * 3600, 9_000_000_000)
    assert night["rate_b_per_h"] is None                                           # 01:00: the delete window


def test_the_research_pipeline_status_is_reported(tmp_path):
    box = Box()
    S.baseline(run=box.run, now=lambda: T - 3600, health=tmp_path)
    rec, warns = go(tmp_path, box)
    assert warns == [] and (rec["mindex_last_run"], rec["union_last_run"]) == ("done", "done")
    for kw, frag in ((dict(attention=2), "2 record(s) need attention"), (dict(mindex="failed"), "m-index: last run failed"),
                     (dict(union="errors"), "union: last run errors"), (dict(raised=("a_2026101800",)), "raised")):
        import shutil
        shutil.rmtree(tmp_path / "q", ignore_errors=True)
        rec, warns = go(tmp_path, box, q=quality(tmp_path, **kw))
        assert any(frag in w for w in warns), (kw, warns)


def test_a_runner_that_stopped_running_is_warned(tmp_path):
    box = Box()
    S.baseline(run=box.run, now=lambda: T - 3600, health=tmp_path)
    q = quality(tmp_path, t=T - 5 * 3600)
    rec, warns = go(tmp_path, box, q=q)
    assert any("m-index: last run" in w and "h ago" in w for w in warns)
    assert any("union: last run" in w and "h ago" in w for w in warns)
    import shutil
    shutil.rmtree(q / "union")
    rec, warns = go(tmp_path, box, q=q)
    assert "union: no last-run status" in warns


def test_190_a_retired_union_producer_is_not_warned_as_stale(tmp_path):
    box = Box()
    S.baseline(run=box.run, now=lambda: T - 3600, health=tmp_path)
    q = quality(tmp_path, t=T - 30 * 3600, union="retired")               # install_r190.sh's final status, 30 h old
    rec, warns = go(tmp_path, box, q=q)
    assert rec["union_last_run"] == "retired" and not any(w.startswith("union") for w in warns)
    assert any("m-index: last run" in w and "h ago" in w for w in warns)  # the m-index runner is still watched
    q = quality(tmp_path, t=T - 30 * 3600, union="deferred")
    rec, warns = go(tmp_path, box, q=q)
    assert any("union: last run" in w and "h ago" in w for w in warns)    # only the explicit retired status
