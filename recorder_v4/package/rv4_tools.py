"""rv4_tools.py -- pinned helpers for the AWS Phase-A handover (QMS #102r1 H1-H5).  Standard library only.

Every helper reports counts, lengths, paths, categories and PASS/FAIL -- never a credential value -- and returns a
nonzero exit code on failure.  Credentials are read only from files, in-process; they are never passed to another
process, put on a command line or interpreted by a shell.

  provision-creds --source ENV --target ENV [--replace]   root: copy exactly CLOB_API_KEY / CLOB_SECRET /
                                                           CLOB_PASS_PHRASE as POLY_API_* into a new root-only
                                                           systemd EnvironmentFile (values outside a safe character
                                                           set are refused, so no quoting is ever needed)
  canary-env --target ENV                                  write the PUBLIC dummy canary values (pinned here, never
                                                           in a step script) as a new mode-600 EnvironmentFile
  selftest-creds [--systemd]                               dummy values only: parser/encoder fixtures; with
                                                           --systemd also a real EnvironmentFile round trip
  unit-info UNIT                                           root: allowlisted, sanitised view of a production unit
                                                           (user, cwd, main PID, five recorder settings, out-dir)
  pid-check PID...                                         alive + start time of each PID (for probe conclusiveness)
  probe [--deny PATH] [--deny-pid PID] [--writable DIR] [--readonly DIR] [--import MOD] [--tls HOST:PORT]
        [--forbid-uid UID] [--expect-no-env PREFIX]        run INSIDE the sandbox as the service user: open-attempts
                                                           that never read content; a successful open of a denied
                                                           path is a FAIL
  scan --env-file ENV PATH...                              root: in-process secret scan of files, directories, gzip,
                                                           tar members, JSON, raw1 envelopes (text/base64) and
                                                           every decoded JSON string; 1 = hit, 2 = scan error
  selftest-scan                                            dummy fixtures: partial escape, binary envelope, stderr
                                                           leak, tar-member leak, forced read/decompression failure
  health --duration S [--out-dir DIR] [--expect-active UNIT] [--expect-inactive UNIT] [--expect-pid PID]
         [--interval S] [--stop-unit UNIT] [--max-heartbeat-age S] [--min-free-gb G] [--min-mem-mb M] [--watch-dir DIR]
         [--until-done UNIT [--grace S]]
                                                           production health monitor against the operator-authorised
                                                           baseline (revision 6b, QMS #104 H1): --out-dir checks a
                                                           RUNNING recorder's log growth + heartbeat; --expect-active /
                                                           --expect-inactive check unit states (a stopped recorder must
                                                           stay stopped); --expect-pid checks a live process keeps its
                                                           start time (vanished or recycled = breach); on a breach it
                                                           stops ONLY the named private unit and exits 1;
                                                           --until-done ends the watch (OK, ended="unit_done") once that
                                                           private unit's main process has ended (a RemainAfterExit
                                                           unit then shows active/exited), checked after --grace
                                                           seconds, otherwise at --duration (QMS #104 H3)
  select-session NAMESPACE_DIR                             exactly one session_* directory, else exit 1
  sync --raw-root DIR --namespace NS --remote REMOTE [--prune --retain-days D] [--dry-run] [--rclone PATH]
                                                           revision 6 (Phase B ONLY; not approved for use, QMS #104
                                                           D1): upload finalised raw artifacts to the Drive folder
                                                           (default "drive:Recorder v4 raw"); chunks are uploaded
                                                           --immutable and every chunk + manifest is verified by Drive's
                                                           md5; the mutable session manifest and registry are uploaded
                                                           but NOT verified; nothing to sync = exit 2, never PASS; with
                                                           --prune a local chunk + manifest older than D days is deleted
                                                           ONLY when both are verified identical on Drive
"""
from __future__ import annotations

import argparse
import base64
import binascii
import gzip
import io
import json
import os
import re
import shutil
import socket
import ssl
import subprocess
import sys
import tarfile
import tempfile
import time
import zlib
from pathlib import Path

SOURCE_KEYS = {"CLOB_API_KEY": "POLY_API_KEY", "CLOB_SECRET": "POLY_API_SECRET", "CLOB_PASS_PHRASE": "POLY_API_PASSPHRASE"}
TARGET_KEYS = tuple(SOURCE_KEYS.values())
# Revision 6b (QMS #104r2 F3): the PUBLIC dummy canary values live only in this pinned file, never in a step script,
# log or archive, so the dummy-canary scan of runtime evidence needs no exception.  They are not secrets.
CANARY_ENV = {"POLY_API_KEY": "CANARY-KEY-7f3a", "POLY_API_SECRET": "CANARY+/SECRET==9q",
              "POLY_API_PASSPHRASE": "canary_pass.2c"}
SAFE_VALUE = re.compile(r"^[A-Za-z0-9+/=_.:-]{8,512}$")      # uuid, hex, base64, base64url: no quoting needed
RECORDER_KEYS = {"--out-dir": "REC_OUT_DIR", "--pm-throttle-ms": "REC_PM_THROTTLE_MS",
                 "--spot-throttle-ms": "REC_SPOT_THROTTLE_MS", "--depth-n": "REC_DEPTH_N",
                 "--book-keepalive-s": "REC_BOOK_KEEPALIVE_S"}
RECORDER_DEFAULTS = {"--pm-throttle-ms": "0", "--spot-throttle-ms": "0", "--depth-n": "15", "--book-keepalive-s": "1.0"}


def out(obj: dict, code: int = 0) -> int:
    print(json.dumps(obj, indent=1, sort_keys=True))
    return code


# ============================================================================ credentials
class CredError(ValueError):
    """A refusal reason that never contains a value."""


def parse_env_text(text: str, wanted: tuple) -> dict:
    """Parse `[export ]KEY=VALUE` lines (VALUE optionally wrapped in one pair of matching quotes) for the wanted keys
    only.  Refuses duplicates, missing or empty values, and any value outside the safe character set."""
    found: dict = {}
    for n, line in enumerate(text.splitlines(), 1):
        m = re.match(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$", line)
        if not m or m.group(1) not in wanted:
            continue
        key, raw = m.group(1), m.group(2).strip()
        if key in found:
            raise CredError(f"duplicate {key} (line {n})")
        if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in "\"'":
            raw = raw[1:-1]
        if not raw:
            raise CredError(f"empty {key} (line {n})")
        if not SAFE_VALUE.match(raw):
            raise CredError(f"{key} (line {n}) has characters outside [A-Za-z0-9+/=_.:-] or an unusual length; refused")
        found[key] = raw
    missing = [k for k in wanted if k not in found]
    if missing:
        raise CredError(f"missing {missing}")
    return found


def encode_env(values: dict) -> str:
    """systemd EnvironmentFile text; every value is in the safe set, so no quoting or escaping is involved."""
    for k, v in values.items():
        if not SAFE_VALUE.match(v):
            raise CredError(f"{k} not encodable safely")
    return "".join(f"{k}={values[k]}\n" for k in sorted(values))


def read_target_env(path: str) -> dict:
    return parse_env_text(Path(path).read_text(encoding="utf-8"), TARGET_KEYS)


def write_private(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, text.encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    if hasattr(os, "chown") and os.geteuid() == 0:
        os.chown(path, 0, 0)
    os.chmod(path, 0o600)


def cmd_provision(a) -> int:
    if hasattr(os, "geteuid") and os.geteuid() != 0:
        return out({"result": "FAIL", "reason": "must run as root"}, 1)
    try:
        src = parse_env_text(Path(a.source).read_text(encoding="utf-8"), tuple(SOURCE_KEYS))
    except (OSError, CredError) as e:
        return out({"result": "FAIL", "reason": f"source: {type(e).__name__}: {e}"}, 1)
    target = Path(a.target)
    rollback = None
    if target.exists():
        if not a.replace:
            return out({"result": "FAIL", "reason": "target exists; refusing to overwrite (use --replace)"}, 1)
        try:
            read_target_env(str(target))
        except (OSError, CredError) as e:
            return out({"result": "FAIL", "reason": f"existing target unreadable/invalid: {e}"}, 1)
        rollback = target.with_name(target.name + f".rollback-{int(time.time())}")
        write_private(rollback, target.read_text(encoding="utf-8"))
    values = {SOURCE_KEYS[k]: v for k, v in src.items()}
    write_private(target, encode_env(values))
    back = read_target_env(str(target))
    ok = back == values
    st = target.stat()
    return out({"result": "PASS" if ok else "FAIL", "fields": len(back),
                "lengths": {k: len(back[k]) for k in sorted(back)}, "mode": oct(st.st_mode & 0o777),
                "owner_uid": getattr(st, "st_uid", None), "rollback_copy": str(rollback) if rollback else None},
               0 if ok else 1)


def cmd_canary_env(a) -> int:
    """Write the public dummy canary values as a new mode-600 EnvironmentFile; an identical existing file is left
    as it is, a different one is refused.  Prints counts and lengths only."""
    text = "".join(f"{k}={v}\n" for k, v in CANARY_ENV.items())
    target = Path(a.target)
    info = {"fields": len(CANARY_ENV), "lengths": [len(v) for v in CANARY_ENV.values()], "target": str(target),
            "note": "public dummy canary values (not credentials)"}
    if target.exists():
        try:
            same = target.read_text(encoding="utf-8") == text
        except OSError as e:
            return out({"result": "FAIL", "reason": f"existing target unreadable: {type(e).__name__}", **info}, 1)
        return out({"result": "PASS" if same else "FAIL", "existing": True,
                    **({} if same else {"reason": "a different file already exists"}), **info}, 0 if same else 1)
    try:
        write_private(target, text)
    except OSError as e:
        return out({"result": "FAIL", "reason": f"{type(e).__name__}", **info}, 1)
    return out({"result": "PASS", "existing": False, **info})


def cmd_selftest_creds(a) -> int:
    results = {}
    good = "CLOB_API_KEY=11111111-2222-3333-4444-555555555555\nexport CLOB_SECRET='QUJDRA-_+/=='\n" \
           "CLOB_PASS_PHRASE=\"a1b2c3d4e5f6a1b2c3d4\"\nOTHER=ignored value with spaces\n"
    try:
        v = parse_env_text(good, tuple(SOURCE_KEYS))
        enc = encode_env({SOURCE_KEYS[k]: x for k, x in v.items()})
        results["good_values_round_trip"] = parse_env_text(enc, TARGET_KEYS) == {SOURCE_KEYS[k]: x for k, x in v.items()}
    except CredError:
        results["good_values_round_trip"] = False
    bad = {"double_quote_inside": 'CLOB_SECRET=ab"cdefgh', "backslash": "CLOB_SECRET=abcd\\efgh",
           "dollar": "CLOB_SECRET=abc$defgh", "space": "CLOB_SECRET=abcd efgh", "single_quote_inside": "CLOB_SECRET=ab'cdefgh",
           "empty": "CLOB_SECRET=", "duplicate": "CLOB_SECRET=abcdefgh\nCLOB_SECRET=abcdefgh"}
    base = "CLOB_API_KEY=11111111-2222-3333-4444-555555555555\nCLOB_PASS_PHRASE=a1b2c3d4e5f6a1b2\n"
    for name, line in bad.items():
        try:
            parse_env_text(base + line + "\n", tuple(SOURCE_KEYS))
            results["refuses_" + name] = False
        except CredError:
            results["refuses_" + name] = True
    try:
        parse_env_text(base, tuple(SOURCE_KEYS))
        results["refuses_missing"] = False
    except CredError:
        results["refuses_missing"] = True
    if a.systemd:                                   # real systemd round trip with dummy values only
        d = tempfile.mkdtemp(prefix="rv4_selftest_")
        env = Path(d) / "dummy.env"
        dummy = {"POLY_API_KEY": "DUMMY-KEY-123456", "POLY_API_SECRET": "DUMMY+/SECRET==", "POLY_API_PASSPHRASE": "dummy_pass.42"}
        write_private(env, encode_env(dummy))
        check = ("import os,sys; e={'POLY_API_KEY':'DUMMY-KEY-123456','POLY_API_SECRET':'DUMMY+/SECRET==',"
                 "'POLY_API_PASSPHRASE':'dummy_pass.42'}; sys.exit(0 if all(os.environ.get(k)==v for k,v in e.items()) else 3)")
        r = subprocess.run(["systemd-run", "--wait", "--quiet", "--collect", "-p", f"EnvironmentFile={env}",
                            sys.executable, "-c", check], capture_output=True, text=True)
        results["systemd_environmentfile_round_trip"] = r.returncode == 0
        shutil.rmtree(d, ignore_errors=True)
    ok = all(results.values())
    return out({"result": "PASS" if ok else "FAIL", "checks": results}, 0 if ok else 1)


# ============================================================================ production facts (sanitised)
def _show(unit: str, props: list) -> dict:
    r = subprocess.run(["systemctl", "show", unit, "--no-pager"] + [f"-p{p}" for p in props],
                       capture_output=True, text=True)
    vals = {"_rc": r.returncode}
    for line in r.stdout.splitlines():
        k, _, v = line.partition("=")
        vals[k] = v
    return vals


def sanitise_unit(props: dict, env_files_text: list) -> dict:
    """Allowlisted projection: unit identity and the five recorder settings; everything else is dropped."""
    argv_m = re.search(r"argv\[\]=([^;]*)", props.get("ExecStart", ""))
    argv = argv_m.group(1).split() if argv_m else []
    env = {}
    for item in re.findall(r"(\S+?)=(\S*)", props.get("Environment", "")):
        env[item[0]] = item[1]
    # systemd precedence: EnvironmentFile= settings override Environment= settings, and a later file overrides an
    # earlier one (files in the order systemd lists them).  QMS #102r2: revision 5 had this reversed.
    for text in env_files_text:
        for line in text.splitlines():
            m = re.match(r"^\s*(?:export\s+)?(REC_[A-Z_]+)\s*=\s*(.*?)\s*$", line)
            if m:
                env[m.group(1)] = m.group(2).strip("\"'")
    settings, sources = {}, {}
    for flag, ev in RECORDER_KEYS.items():
        val, src = None, None
        if flag in argv:
            i = argv.index(flag)
            val, src = (argv[i + 1] if i + 1 < len(argv) else None), "argument"
        else:
            for x in argv:
                if x.startswith(flag + "="):
                    val, src = x.split("=", 1)[1], "argument"
        if val is None and ev in env:
            val, src = env[ev], "environment"
        if val is None and flag in RECORDER_DEFAULTS:
            val, src = RECORDER_DEFAULTS[flag], "default"
        settings[flag], sources[flag] = val, src
    program = [x for x in argv if x.endswith(".py")][:1]
    interp = argv[0] if argv and "python" in Path(argv[0]).name else None
    return {"unit": props.get("Id"), "user": props.get("User") or "root", "working_directory": props.get("WorkingDirectory"),
            "interpreter": interp,
            "main_pid": props.get("MainPID"), "active": props.get("ActiveState"), "program": program[0] if program else None,
            "recorder_settings": settings, "setting_sources": sources,
            "also_m5": "--also-m5" in argv, "span_min": (argv[argv.index("--span-min") + 1] if "--span-min" in argv else "15")}


def unit_info_problems(props: dict, unreadable: list, info: dict) -> list:
    """Revision 6b (QMS #104 H1): unit-info fails closed instead of qualifying defaults."""
    problems = []
    if props.get("_rc", 0) != 0:
        problems.append("systemctl show failed")
    if props.get("LoadState") not in ("loaded",):
        problems.append(f"unit not loaded ({props.get('LoadState')})")
    if unreadable:
        problems.append(f"{len(unreadable)} required EnvironmentFile(s) unreadable")
    if not info.get("interpreter") or not info.get("program"):
        problems.append("interpreter or program not parseable from ExecStart")
    return problems


def cmd_unit_info(a) -> int:
    props = _show(a.unit, ["Id", "LoadState", "User", "WorkingDirectory", "ExecStart", "Environment",
                           "EnvironmentFiles", "MainPID", "ActiveState"])
    texts, unreadable = [], []
    for f, opts in re.findall(r"(/\S+)(?:\s*\(([^)]*)\))?", props.get("EnvironmentFiles", "")):
        try:
            texts.append(Path(f).read_text(encoding="utf-8", errors="replace"))
        except OSError:
            if "ignore_errors=yes" not in (opts or ""):
                unreadable.append(f)
    info = sanitise_unit(props, texts)
    problems = unit_info_problems(props, unreadable, info)
    info["problems"] = problems
    info["result"] = "FAIL" if problems else "PASS"
    return out(info, 1 if problems else 0)


def _start_time(pid: int):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def cmd_pid_check(a) -> int:
    res = {str(p): {"alive": _start_time(p) is not None, "start_time": _start_time(p)} for p in a.pids}
    ok = all(v["alive"] for v in res.values())
    return out({"result": "PASS" if ok else "FAIL", "pids": res}, 0 if ok else 1)


# ============================================================================ sandbox probe (runs as the service user)
def _try_open(path: str) -> str:
    """'opened' (an isolation failure), or the errno name; nothing is ever read."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError as e:
        return __import__("errno").errorcode.get(e.errno, str(e.errno))
    os.close(fd)
    return "opened"


def cmd_probe(a) -> int:
    checks = {}
    for p in a.deny:
        checks[f"deny {p}"] = (r := _try_open(p)) != "opened", r
    for pid in a.deny_pid:
        for sub in ("environ", "root/home/ubuntu/V3-6/.env", "cwd", "mem"):
            path = f"/proc/{pid}/{sub}"
            r = _try_open(path)
            checks[f"deny {path}"] = r != "opened", r
    for d in a.writable:
        try:
            fd, tmp = tempfile.mkstemp(dir=d, prefix=".rv4probe_")
            os.close(fd)
            os.unlink(tmp)
            checks[f"writable {d}"] = True, "created+removed"
        except OSError as e:
            checks[f"writable {d}"] = False, type(e).__name__
    for d in a.readonly:
        try:
            fd, tmp = tempfile.mkstemp(dir=d, prefix=".rv4probe_")
            os.close(fd)
            os.unlink(tmp)
            checks[f"readonly {d}"] = False, "write succeeded"
        except OSError as e:
            checks[f"readonly {d}"] = True, type(e).__name__
    for m in a.import_:
        try:
            __import__(m)
            checks[f"import {m}"] = True, "ok"
        except Exception as e:  # noqa: BLE001
            checks[f"import {m}"] = False, type(e).__name__
    for hp in a.tls:
        host, port = hp.rsplit(":", 1)
        try:
            with socket.create_connection((host, int(port)), timeout=10) as sock:
                with ssl.create_default_context().wrap_socket(sock, server_hostname=host):
                    checks[f"tls {hp}"] = True, "handshake ok"
        except Exception as e:  # noqa: BLE001
            checks[f"tls {hp}"] = False, type(e).__name__
    uid = os.geteuid() if hasattr(os, "geteuid") else None
    for u in a.forbid_uid:
        checks[f"uid differs from {u}"] = uid != int(u), f"euid {uid}"
    for prefix in a.expect_no_env:
        n = sum(1 for k in os.environ if k.startswith(prefix))
        checks[f"no env {prefix}*"] = n == 0, f"{n} present"
    ok = all(v[0] for v in checks.values())
    return out({"result": "PASS" if ok else "FAIL", "euid": uid,
                "checks": {k: {"pass": v[0], "detail": v[1]} for k, v in checks.items()}}, 0 if ok else 1)


# ============================================================================ in-process secret scan
def secret_forms(values: list) -> list:
    bs = chr(92)
    forms = set()
    for v in values:
        j = json.dumps(v)[1:-1]
        forms.update({v, j, j.replace("/", bs + "/"), v.replace("/", bs + "/"), "".join(bs + "u%04x" % ord(c) for c in v)})
    return sorted(forms, key=len, reverse=True)


def holds_any(obj, vals: list) -> bool:
    if isinstance(obj, str):
        return any(v in obj for v in vals)
    if isinstance(obj, dict):
        return any(holds_any(k, vals) or holds_any(v, vals) for k, v in obj.items())
    if isinstance(obj, list):
        return any(holds_any(v, vals) for v in obj)
    return False


WHOLE_LIMIT = 16 * 2 ** 20      # revision 6b: larger (decompressed) contents are streamed line by line
LINE_LIMIT = 16 * 2 ** 20       # a longer line in streaming mode is a scan error (fail closed)
READ_CHUNK = 2 ** 20


class Scanner:
    def __init__(self, values: list, whole_limit: int = WHOLE_LIMIT, line_limit: int = LINE_LIMIT) -> None:
        self.vals, self.forms = values, secret_forms(values)
        self.files, self.hits, self.errors = 0, [], []
        self.whole_limit, self.line_limit = whole_limit, line_limit

    def _doc_hit(self, d) -> bool:
        if holds_any(d, self.vals):
            return True
        if isinstance(d, dict) and d.get("v") == "raw1" and "pt" in d and "p" in d:
            p = d["p"]
            if d["pt"] == "b64":
                try:
                    p = base64.b64decode(p, validate=True).decode("utf-8", "replace")
                except (binascii.Error, ValueError):
                    raise ValueError("undecodable base64 envelope payload")
            if isinstance(p, str):
                if any(f in p for f in self.forms):
                    return True
                try:
                    return holds_any(json.loads(p), self.vals)
                except ValueError:
                    return False                   # ordinary non-JSON public payload: scanned as text above
        return False

    def _text_hit(self, text: str) -> bool:
        """Textual forms over the whole text; then the whole text as one JSON document, else every line as one
        (each decoded and checked immediately, nothing accumulated)."""
        if any(f in text for f in self.forms):
            return True
        try:
            return self._doc_hit(json.loads(text))
        except ValueError as e:
            if "base64" in str(e):
                raise
        for line in text.splitlines():
            try:
                d = json.loads(line)
            except ValueError:
                continue
            if self._doc_hit(d):
                return True
        return False

    def _lines(self, buf: bytes, fh):
        """Newline-delimited lines of buf followed by the rest of fh, read in bounded chunks."""
        pos = 0
        while True:
            i = buf.find(b"\n", pos)
            end = i if i >= 0 else len(buf)
            if end - pos > self.line_limit:                  # every line, the last one included
                raise ValueError("line longer than the streaming limit")
            if i >= 0:
                yield buf[pos:i]
                pos = i + 1
                continue
            rest, more = buf[pos:], fh.read(READ_CHUNK)
            if not more:
                if rest:
                    yield rest
                return
            buf, pos = rest + more, 0

    def _stream_hit(self, buf: bytes, fh) -> bool:
        """Revision 6b: the bounded-memory form of _text_hit for contents above whole_limit.  The secret forms never
        contain a line break, so checking every line finds every textual occurrence; each line is decoded (and
        split) exactly as splitlines() splits the whole text.  Only one multi-line JSON document cannot be decoded
        line by line: such a file is a scan error, never a silent pass."""
        seen = False                                # a non-blank line has been seen
        for raw in self._lines(buf, fh):
            for line in raw.decode("utf-8", "replace").splitlines():
                if any(f in line for f in self.forms):
                    return True
                s = line.strip()
                try:
                    d = json.loads(line)
                except ValueError:
                    if not seen and s[:1] in ("{", "["):
                        raise ValueError("multi-line JSON document above the whole-document limit")
                    seen = seen or bool(s)
                    continue
                seen = seen or bool(s)
                if self._doc_hit(d):
                    return True
        return False

    def _scan_stream(self, name: str, opener) -> None:
        """opener() returns a fresh binary file object of the member's bytes (decompressed for .gz).  Contents up to
        whole_limit are scanned exactly as before (one text, whole-document JSON); larger ones line by line."""
        self.files += 1
        try:
            with opener() as fh:
                head = fh.read(self.whole_limit + 1)
                if len(head) <= self.whole_limit:
                    hit = self._text_hit(head.decode("utf-8", "replace"))
                else:
                    hit = self._stream_hit(head, fh)
            if hit:
                self.hits.append(name)
        except (OSError, EOFError, ValueError, gzip.BadGzipFile, tarfile.TarError, zlib.error) as e:
            self.errors.append({"path": name, "error": type(e).__name__})

    @staticmethod
    def _gz(name: str) -> bool:
        return name.endswith(".gz") and not name.endswith((".tar.gz", ".tgz"))

    def _scan_member_data(self, name: str, data: bytes) -> None:
        if self._gz(name):
            self._scan_stream(name, lambda: gzip.GzipFile(fileobj=io.BytesIO(data)))
        else:
            self._scan_stream(name, lambda: io.BytesIO(data))

    def _scan_tar(self, name: str, fileobj=None, path: str = None) -> None:
        self.files += 1
        try:
            with tarfile.open(name=path, fileobj=fileobj, mode="r:*") as tar:
                for m in tar:
                    if not m.isfile():
                        continue
                    mname = f"{name}!{m.name}"
                    if m.name.endswith((".tar.gz", ".tgz", ".tar")):
                        self._scan_tar(mname, fileobj=tar.extractfile(m))     # seekable member, never read whole
                    elif self._gz(m.name):
                        self._scan_stream(mname, lambda m=m: gzip.GzipFile(fileobj=tar.extractfile(m)))
                    else:
                        self._scan_stream(mname, lambda m=m: tar.extractfile(m))
        except (OSError, EOFError, tarfile.TarError) as e:
            self.errors.append({"path": name, "error": type(e).__name__})

    def scan_bytes(self, name: str, data: bytes) -> None:
        if name.endswith((".tar.gz", ".tgz", ".tar")):
            self._scan_tar(name, fileobj=io.BytesIO(data))
        else:
            self._scan_member_data(name, data)

    def scan_path(self, path: str) -> None:
        p = Path(path)
        if p.is_dir():
            for f in sorted(p.rglob("*")):
                if f.is_file():
                    self.scan_path(str(f))
            return
        if p.name.endswith((".tar.gz", ".tgz", ".tar")):
            if not p.exists():
                self.files += 1
                self.errors.append({"path": str(p), "error": "FileNotFoundError"})
                return
            self._scan_tar(str(p), path=str(p))        # streamed from disk, one member at a time
            return
        if self._gz(p.name):
            self._scan_stream(str(p), lambda: gzip.open(p, "rb"))      # revision 6b: never decompressed whole
        else:
            self._scan_stream(str(p), lambda: open(p, "rb"))

    def result(self) -> tuple:
        code = 1 if self.hits else (2 if self.errors else 0)
        return {"result": {0: "PASS", 1: "FAIL_HIT", 2: "FAIL_SCAN_ERROR"}[code], "values_checked": len(self.vals),
                "files_scanned": self.files, "files_with_hits": len(self.hits), "hit_paths": self.hits,
                "errors": self.errors}, code


def cmd_scan(a) -> int:
    try:
        vals = list(read_target_env(a.env_file).values())
    except (OSError, CredError) as e:
        return out({"result": "FAIL_SCAN_ERROR", "reason": f"env file: {type(e).__name__}"}, 2)
    sc = Scanner(vals)
    for path in a.paths:
        sc.scan_path(path)
    res, code = sc.result()
    return out(res, code)


def cmd_selftest_scan(a) -> int:
    canary = 'QMS102_DUMMY_"quoted/secret'
    bs = chr(92)
    d = Path(tempfile.mkdtemp(prefix="rv4_scan_selftest_"))
    try:
        cases = {}

        def case(name: str, build, expect: int, **limits):
            sub = d / name
            sub.mkdir()
            build(sub)
            sc = Scanner([canary], **limits)
            sc.scan_path(str(sub))
            cases[name] = {"expected": expect, "got": sc.result()[1]}
        partial = '{"op": "pong", "echo": "' + bs + 'u0051MS102_DUMMY_' + bs + '"quoted/secret"}'
        case("clean", lambda s: (s / "a.jsonl").write_text('{"v":"raw1","pt":"text","p":"public"}\n'), 0)
        case("partial_escape_raw_text", lambda s: (s / "a.jsonl").write_text(
            json.dumps({"v": "raw1", "pt": "text", "p": partial}) + "\n"), 1)
        case("binary_envelope", lambda s: (s / "a.jsonl").write_text(json.dumps(
            {"v": "raw1", "pt": "b64", "p": base64.b64encode(json.dumps({"echo": canary}).encode()).decode()}) + "\n"), 1)
        case("stderr_only", lambda s: (s / "stderr.txt").write_text("Traceback: echo " + canary + "\n"), 1)

        def tar_member(s):
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w:gz") as tar:
                data = ("x " + canary).encode()
                ti = tarfile.TarInfo("inner/leak.txt")
                ti.size = len(data)
                tar.addfile(ti, io.BytesIO(data))
            (s / "evidence.tgz").write_bytes(buf.getvalue())
        case("tar_member_only", tar_member, 1)
        case("gzip_member_only", lambda s: (s / "a.jsonl.gz").write_bytes(gzip.compress(canary.encode())), 1)
        case("corrupt_gzip", lambda s: (s / "bad.jsonl.gz").write_bytes(b"\x1f\x8bnot gzip"), 2)
        case("bad_base64_envelope", lambda s: (s / "a.jsonl").write_text(
            json.dumps({"v": "raw1", "pt": "b64", "p": "!!!"}) + "\n"), 2)
        # revision 6b: the bounded-memory streaming path, forced on small fixtures by a 64-byte whole-document limit
        pad = "".join(json.dumps({"v": "raw1", "pt": "text", "p": f"public {i}"}) + "\n" for i in range(20))
        small = {"whole_limit": 64, "line_limit": 4096}
        case("streamed_clean", lambda s: (s / "a.jsonl").write_text(pad), 0, **small)
        case("streamed_partial_escape", lambda s: (s / "a.jsonl").write_text(
            pad + json.dumps({"v": "raw1", "pt": "text", "p": partial}) + "\n" + pad), 1, **small)
        case("streamed_binary_envelope_gzip", lambda s: (s / "a.jsonl.gz").write_bytes(gzip.compress((pad + json.dumps(
            {"v": "raw1", "pt": "b64", "p": base64.b64encode(json.dumps({"echo": canary}).encode()).decode()})
            + "\n").encode())), 1, **small)
        case("streamed_multiline_json_document", lambda s: (s / "a.json").write_text(
            json.dumps({"rows": [{"echo": "public"}] * 20}, indent=1)), 2, **small)
        case("streamed_line_too_long", lambda s: (s / "a.txt").write_text("x" * 10000), 2, **small)
        sc = Scanner([canary])
        sc.scan_path(str(d / "does_not_exist"))
        cases["unreadable_path"] = {"expected": 2, "got": sc.result()[1]}
        ok = all(c["expected"] == c["got"] for c in cases.values())
        return out({"result": "PASS" if ok else "FAIL", "cases": cases}, 0 if ok else 1)
    finally:
        shutil.rmtree(d, ignore_errors=True)


# ============================================================================ production health monitor
def _mem_available_mb():
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) // 1024
    except OSError:
        return None
    return None


def _newest(d: Path):
    files = [f for f in d.glob("recorder_*.jsonl") if f.is_file()]
    return max(files, key=lambda f: f.stat().st_mtime) if files else None


def _last_heartbeat_age(f: Path, max_tail: int = 64 * 2 ** 20):
    """Age of the newest heartbeat row: search growing tails (256 KB, 1 MB, 4 MB, 16 MB, 64 MB, or the whole file)
    so a busy log between heartbeats cannot hide one (QMS #102r2: a fixed 256 KB tail could)."""
    with open(f, "rb") as fh:
        fh.seek(0, 2)
        size = fh.tell()
        window = 262144
        while True:
            fh.seek(max(0, size - window))
            tail = fh.read().decode("utf-8", "replace").splitlines()
            for line in reversed(tail):
                if '"heartbeat"' in line:
                    try:
                        return round(time.time() - json.loads(line)["t"], 1)
                    except (ValueError, KeyError):
                        continue
            if window >= size or window >= max_tail:
                return None
            window *= 4


def grew(prev, name, size):
    """Production log growth between two samples; a new UTC-day file (rotation) counts as growth."""
    if prev is None or size is None or name is None:
        return None
    return (name != prev[0] and size > 0) or size > prev[1]


def _unit_active(unit: str) -> str:
    r = subprocess.run(["systemctl", "is-active", unit], capture_output=True, text=True)
    return (r.stdout or "").strip() or "unknown"


def _unit_running(unit: str):
    """Revision 6b: True while the unit's main process runs, False once it has positively ended, None when the query
    failed or was incomplete (QMS #104r2 F5: an unknown state is never 'ended').  A RemainAfterExit unit reports
    ActiveState=active with SubState=exited after its process has ended, so ActiveState alone cannot tell."""
    try:
        r = subprocess.run(["systemctl", "show", unit, "--no-pager", "-pActiveState", "-pSubState"],
                           capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    v = dict(line.partition("=")[::2] for line in (r.stdout or "").splitlines())
    if r.returncode != 0 or not v.get("ActiveState") or not v.get("SubState"):
        return None
    return v["ActiveState"] in ("active", "activating", "deactivating", "reloading") and \
        v["SubState"] not in ("exited", "dead", "failed")


def baseline_problems(active: dict, inactive: dict, pids: dict, start_times: dict) -> list:
    """Revision 6b (QMS #104 H1): the operator-authorised baseline -- units that must stay active, units that must
    stay stopped (never started to satisfy a test), and live processes that must keep their start time."""
    problems = []
    for u, st in active.items():
        if st != "active":
            problems.append(f"{u} is {st}, expected active")
    for u, st in inactive.items():
        if st != "inactive":                        # QMS #104r2 F5: an unknown or failed state is not "stopped"
            problems.append(f"{u} is {st}, expected to stay stopped (inactive)")
    for pid, st in pids.items():
        if st is None:
            problems.append(f"process {pid} vanished")
        elif start_times.get(pid) is not None and st != start_times[pid]:
            problems.append(f"process {pid} was replaced (start time changed)")
    return problems


def cmd_health(a) -> int:
    od = Path(a.out_dir) if a.out_dir else None
    end = time.monotonic() + a.duration
    prev = None                                     # (file name, size) of the previous sample
    log = open(a.log, "a", encoding="utf-8") if a.log else None
    breach = None
    start_times = {p: _start_time(p) for p in a.expect_pid}
    t0, ended, query_errors = time.monotonic(), "duration", 0
    while True:
        f = _newest(od) if od else None
        size = f.stat().st_size if f else None
        hb = _last_heartbeat_age(f) if f else None
        roots = ([od] if od else []) + [Path(w) for w in a.watch_dir] + ([] if (od or a.watch_dir) else [Path("/")])
        free = {str(p): round(shutil.disk_usage(p).free / 2 ** 30, 2) for p in roots}
        mem = _mem_available_mb()
        active = {u: _unit_active(u) for u in a.expect_active}
        inactive = {u: _unit_active(u) for u in a.expect_inactive}
        pids = {p: _start_time(p) for p in a.expect_pid}
        row = {"t": time.time(), "file": f.name if f else None, "size": size,
               "grew": grew(prev, f.name if f else None, size),
               "heartbeat_age_s": hb, "free_gb": free, "mem_available_mb": mem,
               "units_expected_active": active, "units_expected_stopped": inactive,
               "pids_alive": {str(p): v is not None for p, v in pids.items()}}
        prev = (f.name, size) if f else None
        problems = baseline_problems(active, inactive, pids, start_times)
        if od is not None:                          # only for a recorder that is RUNNING in the baseline
            if f is None or hb is None or hb > a.max_heartbeat_age:
                problems.append("production heartbeat missing or too old")
            if row["grew"] is False:
                problems.append("production log did not grow")
        if any(v < a.min_free_gb for v in free.values()):
            problems.append("free disk below threshold")
        if mem is not None and mem < a.min_mem_mb:
            problems.append("MemAvailable below threshold")
        row["problems"] = problems
        if log:
            log.write(json.dumps(row) + "\n")
            log.flush()
        if problems:
            breach = row
            break
        if a.until_done and time.monotonic() - t0 >= a.grace:
            running = _unit_running(a.until_done)
            if running is None:                     # QMS #104r2 F5: an unknown state is never "ended"
                query_errors += 1
            elif not running:
                ended = "unit_done"                 # revision 6b (QMS #104 H3): watch exactly the private run
                break
        if time.monotonic() >= end:
            break
        time.sleep(a.interval)
    if breach and a.stop_unit:
        subprocess.run(["systemctl", "stop", a.stop_unit], check=False)
    if breach:
        result, code = "BREACH", 1
    elif a.until_done and ended != "unit_done" and query_errors:
        result, code = "INCONCLUSIVE", 2            # the private run's end was never positively established
    else:
        result, code = "OK", 0
    return out({"result": result, "last": breach or row, "ended": "breach" if breach else ended,
                "unit_query_errors": query_errors,
                "stopped_unit": a.stop_unit if breach and a.stop_unit else None}, code)


def cmd_select_session(a) -> int:
    ss = sorted(p for p in Path(a.namespace_dir).glob("session_*") if p.is_dir())
    if len(ss) != 1:
        return out({"result": "FAIL", "sessions": len(ss)}, 1)
    print(str(ss[0]))
    return 0


# ============================================================================ revision 6: Drive sync (Phase B)
class RcloneRemote:
    """A Drive folder through rclone; argument vectors only (no shell), the token stays in rclone's own config."""

    def __init__(self, base: str, rclone: str = "rclone") -> None:
        self.base, self.rclone = base.rstrip("/"), rclone

    def _run(self, args: list, timeout: float = 3600.0) -> subprocess.CompletedProcess:
        return subprocess.run([self.rclone] + args, capture_output=True, text=True, timeout=timeout)

    def upload(self, src: Path, names: list, dest: str, immutable: bool) -> tuple:
        if not names:
            return True, ""
        fd, lst = tempfile.mkstemp(suffix=".lst")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write("\n".join(names) + "\n")
            args = ["copy", str(src), f"{self.base}/{dest}", "--files-from", lst, "--transfers", "3"]
            if immutable:
                args.append("--immutable")                   # never modify an existing remote file
            r = self._run(args)
            return r.returncode == 0, (r.stderr or "")[-400:]
        finally:
            os.unlink(lst)

    def md5s(self, dest: str):
        r = self._run(["md5sum", f"{self.base}/{dest}"], timeout=900.0)
        if r.returncode != 0:
            return None
        res = {}
        for line in r.stdout.splitlines():
            h, _, name = line.partition("  ")
            if name:
                res[name] = h.strip()
        return res


class LocalRemote:
    """A local directory standing in for the remote (tests and offline use: --remote local:/path)."""

    def __init__(self, base: str) -> None:
        self.base = Path(base)

    def upload(self, src: Path, names: list, dest: str, immutable: bool) -> tuple:
        d = self.base / dest
        d.mkdir(parents=True, exist_ok=True)
        for n in names:
            target = d / n
            if immutable and target.exists() and target.read_bytes() != (src / n).read_bytes():
                return False, f"immutable: {n} differs on the remote"
            shutil.copyfile(src / n, target)
        return True, ""

    def md5s(self, dest: str):
        import hashlib
        d = self.base / dest
        return {p.name: hashlib.md5(p.read_bytes()).hexdigest() for p in d.iterdir() if p.is_file()} if d.exists() else {}


def _md5(path: Path) -> str:
    import hashlib
    h = hashlib.md5()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def cmd_sync(a) -> int:
    """Upload finalised artifacts (chunk .jsonl.gz + its manifest, incl. recovered and failed manifests), then the
    mutable session_manifest.json and the namespace's market_registry.json; never *.part, *.tmp, *.orphan-*,
    .writer.lock or outcome_ledger.json.  Verify every uploaded file by Drive's md5.  --prune deletes a local chunk
    and its manifest only when BOTH are verified identical on the remote and the chunk's last record is older than
    --retain-days; session manifests always stay.  Each deletion is appended to <namespace>/sync_pruned.jsonl."""
    root = Path(a.raw_root) / a.namespace
    remote = LocalRemote(a.remote[len("local:"):]) if a.remote.startswith("local:") else RcloneRemote(a.remote, a.rclone)
    now = time.time()
    rep = {"remote": a.remote, "namespace": a.namespace, "sessions": {}, "uploaded_ok": True, "verified": 0,
           "unverified": [], "pruned_files": 0, "pruned_bytes": 0, "dry_run": bool(a.dry_run)}
    if not root.is_dir():
        return out({**rep, "result": "FAIL", "error": "namespace directory not found"}, 1)
    for sd in sorted(p for p in root.glob("session_*") if p.is_dir()):
        chunks = []
        for man in sorted(sd.glob("*.manifest.json")):
            try:
                m = json.loads(man.read_text(encoding="utf-8"))
            except ValueError:
                rep["unverified"].append(f"{sd.name}/{man.name}: unreadable manifest")
                continue
            gz = m.get("gz")
            names = [man.name] + ([gz] if gz and (sd / gz).is_file() else [])
            chunks.append((names, m))
        files = [n for names, _ in chunks for n in names]
        dest = f"{a.namespace}/{sd.name}"
        srep = {"artifacts": len(files), "verified": 0, "pruned": 0}
        if not a.dry_run:
            ok1, e1 = remote.upload(sd, files, dest, immutable=True)
            ok2, e2 = remote.upload(sd, ["session_manifest.json"] if (sd / "session_manifest.json").is_file() else [],
                                    dest, immutable=False)
            if not (ok1 and ok2):
                rep["uploaded_ok"] = False
                srep["upload_error"] = (e1 or e2)[-300:]
        rmd5 = (remote.md5s(dest) if not a.dry_run else {}) or {}
        verified = set()
        for n in files:
            if rmd5.get(n) and rmd5[n] == _md5(sd / n):
                verified.add(n)
            elif not a.dry_run:
                rep["unverified"].append(f"{sd.name}/{n}")
        srep["verified"] = len(verified)
        rep["verified"] += len(verified)
        if a.prune:
            for names, m in chunks:
                last = m.get("last_recv_wall") or m.get("finalised_wall") or now
                if len(names) < 2 or not all(n in verified for n in names) or now - float(last) < a.retain_days * 86400:
                    continue
                size = sum((sd / n).stat().st_size for n in names)
                if not a.dry_run:
                    for n in names[::-1]:                       # the chunk first, its manifest last
                        (sd / n).unlink()
                    with open(root / "sync_pruned.jsonl", "a", encoding="utf-8") as fh:
                        fh.write(json.dumps({"t": now, "session": sd.name, "files": names, "bytes": size,
                                             "remote": a.remote, "verified_md5": True}) + "\n")
                srep["pruned"] += 1
                rep["pruned_files"] += len(names)
                rep["pruned_bytes"] += size
        rep["sessions"][sd.name] = srep
    reg = root / "market_registry.json"
    if reg.is_file() and not a.dry_run:
        ok, e = remote.upload(root, [reg.name], f"{a.namespace}", immutable=False)
        rep["registry_uploaded"] = ok
        rep["uploaded_ok"] = rep["uploaded_ok"] and ok
    try:
        rep["free_gb_after"] = round(shutil.disk_usage(root).free / 1e9, 2)
    except OSError:
        pass
    rep["mutable_objects_not_verified"] = ["session_manifest.json", "market_registry.json"]   # QMS #104 D1
    good = rep["uploaded_ok"] and not rep["unverified"]
    if good and rep["verified"] == 0:
        rep["result"] = "NOTHING_VERIFIED"           # an empty namespace or remote is never a PASS
        return out(rep, 2)
    rep["result"] = "PASS" if good else "FAIL"
    return out(rep, 0 if good else 1)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("provision-creds")
    p.add_argument("--source", required=True)
    p.add_argument("--target", required=True)
    p.add_argument("--replace", action="store_true")
    p = sub.add_parser("selftest-creds")
    p.add_argument("--systemd", action="store_true")
    p = sub.add_parser("canary-env")
    p.add_argument("--target", required=True)
    p = sub.add_parser("unit-info")
    p.add_argument("unit")
    p = sub.add_parser("pid-check")
    p.add_argument("pids", nargs="+", type=int)
    p = sub.add_parser("probe")
    p.add_argument("--deny", action="append", default=[])
    p.add_argument("--deny-pid", action="append", default=[], type=int)
    p.add_argument("--writable", action="append", default=[])
    p.add_argument("--readonly", action="append", default=[])
    p.add_argument("--import", dest="import_", action="append", default=[])
    p.add_argument("--tls", action="append", default=[])
    p.add_argument("--forbid-uid", action="append", default=[])
    p.add_argument("--expect-no-env", action="append", default=[])
    p = sub.add_parser("scan")
    p.add_argument("--env-file", required=True)
    p.add_argument("paths", nargs="+")
    sub.add_parser("selftest-scan")
    p = sub.add_parser("health")
    p.add_argument("--out-dir", default=None)
    p.add_argument("--expect-active", action="append", default=[])
    p.add_argument("--expect-inactive", action="append", default=[])
    p.add_argument("--expect-pid", action="append", default=[], type=int)
    p.add_argument("--duration", type=float, required=True)
    p.add_argument("--interval", type=float, default=60.0)
    p.add_argument("--stop-unit", default=None)
    p.add_argument("--max-heartbeat-age", type=float, default=90.0)
    p.add_argument("--min-free-gb", type=float, default=3.0)
    p.add_argument("--min-mem-mb", type=float, default=300.0)
    p.add_argument("--watch-dir", action="append", default=[])
    p.add_argument("--log", default=None)
    p.add_argument("--until-done", default=None)
    p.add_argument("--grace", type=float, default=30.0)
    p = sub.add_parser("select-session")
    p.add_argument("namespace_dir")
    p = sub.add_parser("sync")
    p.add_argument("--raw-root", required=True)
    p.add_argument("--namespace", default="dev")
    p.add_argument("--remote", default="drive:Recorder v4 raw")
    p.add_argument("--rclone", default="rclone")
    p.add_argument("--prune", action="store_true")
    p.add_argument("--retain-days", type=float, default=3.0)
    p.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    return {"provision-creds": cmd_provision, "selftest-creds": cmd_selftest_creds, "canary-env": cmd_canary_env,
            "unit-info": cmd_unit_info,
            "pid-check": cmd_pid_check, "probe": cmd_probe, "scan": cmd_scan, "selftest-scan": cmd_selftest_scan,
            "health": cmd_health, "select-session": cmd_select_session, "sync": cmd_sync}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
