#!/usr/bin/env python3
"""QMS #80 r12 Linux helpers; never install production files.

The five-case fault-injection suite is diagnostic, not a mandatory r12 cutover gate.
See ONBOX_ACCEPTANCE_PROCEDURE.md for the evidence-based r12 authorization.

Subcommands: tests; capture FILE VERIFY_CAPTURE_PY; effective [PROFILE]; empty CGROUP;
profile-save FILE; profile-compare FILE. Profile files use exclusive creation.
Missing evidence fails. All reports and captures are preserved.
"""
import collections
from decimal import Decimal
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid

HERE = Path(__file__).resolve().parent
PY = '/opt/recorder_v2/venv/bin/python3'
REC_HASH = '7ecf436beab48094ae7fc2087daca9e641101a7598afb324b118be4bf64418e6'
VERIFY_HASH = '6b10d5f5d7ab3fdd4ee3d225f7ed2cf96c4135d897a57fe2688e642d651f4e42'
CHECK_HASH = 'c90de12e7990e95cc28b2b079b624e92c6ff407c2c1ba6866a22d9a058d209b8'
CAP_HASH = 'c09e5631af1d4134b93f5a50f21ff50803f5b58634299499939ac104f522b435'
REPORT = None
PROPERTY_FIELDS = ('LoadState,ActiveState,SubState,MainPID,NRestarts,ExecMainStatus,ExecMainCode,Result,'
                   'ControlGroup,ExecMainStartTimestampMonotonic,InactiveEnterTimestampMonotonic,'
                   'Type,User,WorkingDirectory,Environment,Restart,RestartUSec,KillMode,TimeoutStopUSec,'
                   'StartLimitIntervalUSec,StandardOutput,StandardError,KillSignal,DropInPaths,'
                   'ExecStart,FragmentPath,ExecStartPre,ExecStartPost,ExecStop,ExecStopPost,EnvironmentFiles')


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def log(value):
    line = json.dumps({'utc': time.time(), 'evidence': value}, sort_keys=True)
    print(line, flush=True)
    if REPORT:
        with REPORT.open('a', encoding='utf-8') as f:
            f.write(line + '\n')


def run(*args, allowed=(0,)):
    p = subprocess.run(args, text=True, stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, timeout=120)
    log({'command': list(args), 'rc': p.returncode, 'output': p.stdout})
    require(p.returncode in allowed, 'Command failed: ' + shlex.join(args))
    return p.stdout


def props(unit):
    p = dict(line.split('=', 1) for line in
             run('systemctl', 'show', unit, '--no-pager', '--all', '-p', PROPERTY_FIELDS,
                 allowed=(0, 1)).splitlines() if '=' in line)
    require(p.get('LoadState') in ('loaded', 'not-found'), 'Cannot inspect unit '+unit)
    return p


def process_identity(pid):
    require(int(pid) > 0, 'Missing process PID')
    # PID plus kernel start ticks avoids mistaking PID reuse for continuity.
    stat = Path('/proc', pid, 'stat').read_text().rsplit(')', 1)[1].split()
    return [pid, stat[19]]


def empty(group):
    require(group.startswith('/system.slice/') and '..' not in group,
            'Refuse missing/unexpected saved cgroup identity')
    base = Path('/sys/fs/cgroup')
    require((base / 'cgroup.controllers').is_file(), 'Unified cgroup v2 required')
    target = base / group.lstrip('/')
    parent_names = os.listdir(target.parent)  # Successful inspection, not error-as-empty.
    if target.name not in parent_names:
        log({'cgroup_removed': group})
        return
    found = []
    def walk_error(error):
        raise error
    for root, dirs, files in os.walk(target, onerror=walk_error):
        require('cgroup.procs' in files, 'Missing cgroup.procs: ' + root)
        found += (Path(root) / 'cgroup.procs').read_text().split()
    require(not found, 'Cgroup not empty: ' + str(found))
    log({'cgroup_verified_empty': group})


def matching(script):
    result = []
    for p in Path('/proc').iterdir():
        if not p.name.isdigit():
            continue
        try:
            argv = (p / 'cmdline').read_bytes().split(b'\0')
            if os.fsencode(str(script)) in argv:
                result.append(int(p.name))
        except (FileNotFoundError, ProcessLookupError):
            continue
    return result


def records(directory):
    for path in sorted(directory.glob('recorder_*.jsonl*')):
        op = gzip.open if path.suffix == '.gz' else open
        with op(path, 'rt', encoding='utf-8') as f:
            for line in f:
                yield json.loads(line)


def stopped(unit, group, script):
    p = props(unit)
    validate_stopped(p)
    empty(group)
    require(not matching(script), 'Recorder/stub process remains')
    return p


def validate_stopped(p):
    require(p.get('ActiveState') in ('inactive', 'failed') and p.get('MainPID') == '0',
            'Unit not demonstrably stopped')


def test_group(name, p):
    require(re.fullmatch(r'rv3audit-[0-9a-f]+-[1-5]\.service', name), 'Invalid owned test unit')
    expected = '/system.slice/' + name
    value = p.get('ControlGroup')
    require(value in (None, '', expected), 'Unexpected test cgroup')
    return expected  # Save identity even after systemd clears ControlGroup on stop.


def seconds(value):
    """Known equivalent systemctl time renderings; missing/unknown is never zero."""
    require(isinstance(value, str), 'Missing time property')
    if value == '0':
        return Decimal(0)
    m = re.fullmatch(r'(\d+(?:\.\d+)?)\s*(us|usec|ms|msec|s|sec|min|h)', value)
    require(m, 'Unsupported time property: '+value)
    scale = {'us': '.000001', 'usec': '.000001', 'ms': '.001', 'msec': '.001',
             's': '1', 'sec': '1', 'min': '60', 'h': '3600'}
    return Decimal(m[1]) * Decimal(scale[m[2]])


def manager_rows(rows, unit):
    # Do not let recorder/stub messages masquerade as systemd evidence.
    return [r for r in rows if r.get('_PID') == '1' and
            (r.get('UNIT') == unit or str(r.get('MESSAGE', '')).startswith(unit+':'))]


def journal_rows(unit):
    run('sudo', '-n', 'journalctl', '--sync')
    text = run('sudo', '-n', 'journalctl', '-b', '-u', unit, '--no-pager', '-o', 'json')
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def exits(rows):
    result = []
    for r in rows:
        msg = str(r.get('MESSAGE', ''))
        m = re.search(r'Main process exited, code=(\w+), status=(\d+)(?:/|\b)', msg, re.I)
        if m:
            result.append((m[1].lower(), int(m[2])))
    return result


def result_is(p, expected, rows):
    value = p.get('Result')
    if value not in (None, ''):
        require(value == expected, 'Unexpected unit result: '+str(value))
        return
    if expected == 'success':
        proof = any('Deactivated successfully.' in str(r.get('MESSAGE', '')) for r in rows)
    else:
        proof = any(r.get('UNIT_RESULT') == expected or
                    "Failed with result '"+expected+"'." in str(r.get('MESSAGE', '')) for r in rows)
    require(proof, 'Missing unit result and corresponding manager journal evidence')


def clean_exit(p, elapsed, counts, rows, sessions=1, bound=5):
    result_is(p, 'success', rows)
    require(p.get('ExecMainStatus') in (None, '', '0'), 'Nonzero/invalid clean-stop status')
    require(not any(code != 'exited' or status != 0 for code, status in exits(rows)),
            'Manager journal reports an abnormal exit')
    require(not any(r.get('UNIT_RESULT') not in (None, '', 'success') for r in rows),
            'Manager journal reports unit failure')
    require(0 <= elapsed <= bound and counts['session_start'] == counts['session_stop'] == sessions,
            'Clean-stop time/session evidence failed')
    # ExecMainCode is diagnostic only. Result + tape + containment establishes the gate.


def startup_stop(p, elapsed, counts, rows):
    result_is(p, 'success', rows)
    require(p.get('ExecMainStatus') in (None, '', '0', '2'), 'Unexpected startup-stop status')
    require(all((code, status) in (('exited', 0), ('killed', 2)) for code, status in exits(rows)),
            'Startup interruption was not clean exit/SIGINT')
    require(not any(r.get('UNIT_RESULT') not in (None, '', 'success') for r in rows),
            'Startup unit failure')
    require(0 <= elapsed < 30, 'Startup stop time failed')
    if counts is not None:
        require(0 <= counts['session_stop'] <= counts['session_start'] <= 1,
                'Contradictory startup session evidence')
    # No claim of fully initialized clean exit; partial startup tape is preserved.


def transition_times(rows, message_id):
    selected = [r for r in rows if r.get('MESSAGE_ID') == message_id]
    values = [r.get('__MONOTONIC_TIMESTAMP') for r in selected]
    require(all(isinstance(v, str) and v.isdigit() and int(v) > 0 for v in values),
            'Missing/invalid journal transition timestamp')
    return sorted({int(v) for v in values})


def restart_order(rows):
    starts = transition_times(rows, '39f53479d3a045ac8e11786248231fbf')
    stops = transition_times(rows, '9d1aaa27d60140bd96365438aad20286')
    require(len(starts) == 2 and stops and starts[0] < stops[0] <= starts[1],
            'Restart transition evidence missing/out of order')


def in_backoff(p):
    return (p.get('SubState') == 'auto-restart' and p.get('ActiveState') == 'activating'
            and p.get('MainPID') == '0')


def restart_census_ready(rows):
    """A partial journal snapshot is pending, not a failed restart assertion."""
    starts = transition_times(rows, '39f53479d3a045ac8e11786248231fbf')
    failures = [(code, status) for code, status in exits(rows) if code == 'exited' and status != 0]
    return len(starts) >= 4 and len(failures) >= 4


def repeated_failures(p, rows):
    require(in_backoff(p), 'Stop-during-backoff state not observed')
    require(restart_census_ready(rows),
            'Need four actual starts and four nonzero exits (three restarts)')
    # NRestarts/ExecMainCode/ExecMainStatus are retained in reports, not inferred exit evidence.


def escalation(p, elapsed, rows, pid):
    result_is(p, 'timeout', rows)
    messages = [str(r.get('MESSAGE', '')) for r in rows]
    timeout = any('stop-sigterm' in m and 'timed out' in m for m in messages)
    killed = any(re.search(r'Killing process\s+'+re.escape(str(pid))+r'\s+.*\bSIGKILL\b', m)
                 for m in messages)
    require(timeout and killed and 9 <= elapsed <= 20,
            'Missing timed SIGKILL escalation against the ready stub PID')
    require(all((code, status) == ('killed', 9) for code, status in exits(rows)),
            'Contradictory main-process exit in escalation journal')
    # ExecMainStatus may be reset too. PID-targeted manager log + emptiness is authoritative.


def operative(p, working, desired, timeout='30s'):
    expected = dict(Type='simple', User='ubuntu', WorkingDirectory=working,
                    Environment='PYTHONUNBUFFERED=1', Restart='always', RestartUSec='5s',
                    KillMode='control-group', TimeoutStopUSec=timeout,
                    StartLimitIntervalUSec='0', StandardOutput='journal', StandardError='journal',
                    ExecStartPre='', ExecStartPost='', ExecStop='', ExecStopPost='', EnvironmentFiles='')
    for key, value in expected.items():
        # systemd 255 may omit unset list properties. Only these explicitly
        # empty lists accept omission; required scalar values never default.
        actual_value = p.get(key, '') if key in {
            'ExecStartPre', 'ExecStartPost', 'ExecStop', 'ExecStopPost', 'EnvironmentFiles'
        } else p.get(key)
        if key in ('RestartUSec', 'TimeoutStopUSec', 'StartLimitIntervalUSec'):
            require(seconds(actual_value) == seconds(value), 'Effective time mismatch: '+key)
        elif key == 'Environment':
            require(isinstance(actual_value, str) and shlex.split(actual_value) == [value],
                    'Effective environment mismatch')
        else:
            require(actual_value == value, f'Effective {key}: {p.get(key)!r} != {value!r}')
    require(p.get('KillSignal') in ('2', 'SIGINT'), 'KillSignal mismatch')
    require(not p.get('DropInPaths'), 'Drop-ins must be reviewed separately; HOLD')
    actual = p.get('ExecStart', '')
    m = re.search(r'argv\[\]=(.*?) ;', actual)
    require(actual.count('{') == 1 and m and shlex.split(m[1]) == shlex.split(desired),
            'Effective ExecStart mismatch')
    require('path=' + PY + ' ;' in actual and 'ignore_errors=no' in actual,
            'ExecStart executable/ignore_errors mismatch')


def desired_argv():
    return shlex.split(next(x.split('=', 1)[1] for x in
                           (HERE / 'recorder_v3.service').read_text().splitlines()
                           if x.startswith('ExecStart=')))


def read_profile(path):
    saved = json.loads(Path(path).read_text())
    require(saved.get('argv') == desired_argv(), 'Saved live argv differs from proposed unit')
    require(saved.get('unit_sha256') == digest(HERE / 'recorder_v3.service'), 'Profile unit pin changed')
    require(saved.get('old_recorder_sha256') ==
            'da118e1c7de35dd49e22a5c6feb3037950c0a455dce5884f4680fcfe261065ed',
            'Profile was not captured against the approved old build')
    return saved


def live_profile():
    script = '/opt/recorder_v2/recorder.py'
    pids = matching(script)
    require(len(pids) == 1, 'Require exactly one live production recorder')
    pid = str(pids[0])
    identity = process_identity(pid)
    argv = [os.fsdecode(x) for x in Path('/proc', pid, 'cmdline').read_bytes().split(b'\0') if x]
    p = props('recorder_v2.service')
    require(p['ActiveState'] == 'active', 'Production service not active')
    group = p['ControlGroup']
    require(group.startswith('/system.slice/'), 'Missing production cgroup')
    require(('0::'+group) in Path('/proc', pid, 'cgroup').read_text().splitlines(),
            'Live recorder is not in the production service cgroup')
    require(argv == desired_argv(), 'Live argv does not exactly equal proposed unit argv; HOLD')
    require(identity == process_identity(pid), 'Process changed during snapshot')
    return dict(argv=argv, process_identity=identity, unit_sha256=digest(HERE/'recorder_v3.service'),
                effective_before=p, utc=time.time())


def profile_save(path):
    snapshot = live_profile()
    snapshot['old_recorder_sha256'] = digest('/opt/recorder_v2/recorder.py')
    require(snapshot['old_recorder_sha256'] ==
            'da118e1c7de35dd49e22a5c6feb3037950c0a455dce5884f4680fcfe261065ed', 'Old build mismatch')
    with Path(path).open('x', encoding='utf-8') as f:
        json.dump(snapshot, f, indent=2)
        f.write('\n')
    log({'verdict': 'PASS live profile equals proposed unit', 'profile': path, 'sha256': digest(path)})


def profile_compare(path):
    saved = read_profile(path)
    current = live_profile()
    require(current['argv'] == saved['argv'], 'Live profile changed at cutover')
    require(digest('/opt/recorder_v2/recorder.py') == REC_HASH, 'Deployed recorder hash mismatch')
    log({'verdict': 'PASS new process argv equals saved old process argv', 'current': current})


def effective(profile=None):
    p = props('recorder_v2.service')
    desired = next(x.split('=', 1)[1] for x in (HERE / 'recorder_v3.service').read_text().splitlines()
                   if x.startswith('ExecStart='))
    operative(p, '/opt/recorder_v2', desired)
    require(p.get('FragmentPath') == '/etc/systemd/system/recorder_v2.service',
            'Unexpected effective fragment')
    if profile:
        read_profile(profile)  # desired argv == saved old argv == effective ExecStart argv
    log('PASS effective configuration; this does not start the service')


def capture(path, verifier):
    global REPORT
    path, verifier = Path(path).resolve(), Path(verifier).resolve()
    out = Path(tempfile.mkdtemp(prefix='rv3-capture-', dir='/tmp'))
    REPORT = out / 'commands.jsonl'
    require(digest(verifier) == VERIFY_HASH, 'verify_capture pin mismatch')
    require(digest(HERE / 'smoke_check_pm_trade.py') == CHECK_HASH, 'checker pin mismatch')
    op = gzip.open if path.suffix == '.gz' else open
    with op(path, 'rb') as f:
        data = f.read()
    require(len(data) == 48916234 and hashlib.sha256(data).hexdigest() == CAP_HASH,
            'Historical capture byte pin/size mismatch')
    starts = [r for r in map(json.loads, data.splitlines()) if r.get('ev') == 'session_start']
    require(len(starts) == 1, 'Exactly one session required')
    expected = dict(also_m5=False, book_keepalive_s=1.0, depth_n=999, discovery_poll_s=8.0,
                    drop_test_s=420.0, duration_s=1500.0, gzip_rotate=True, heartbeat_s=30.0,
                    linger_s=10.0, out_dir='/tmp/rv3/smoke', pm_throttle_ms=100.0,
                    prefetch_lead_s=120.0, series='Bitcoin Up or Down', span_min=15,
                    spot_throttle_ms=50.0, staleness_s=30.0)
    require(starts[0].get('args') == expected, 'Recorded launch arguments mismatch')
    log({'session_start': starts[0], 'capture': str(path), 'sha256': CAP_HASH})
    run(PY, '--version')
    run(PY, '-m', 'pip', 'show', 'websocket-client')
    a = run(PY, str(verifier), '--in', str(path))
    report, _ = json.JSONDecoder().raw_decode(a.lstrip())
    require(all(report[k]['PASS'] is True for k in
                ('acceptance_1_sub_second', 'acceptance_2_reconnect', 'acceptance_3_rollover')),
            'verify_capture acceptance boolean failed')
    b = run(PY, str(HERE / 'smoke_check_pm_trade.py'), '--in', str(path))
    checks, _ = json.JSONDecoder().raw_decode(b[b.index('{\n'):])
    require(len(checks['checks']) == 18 and all(v['PASS'] is True for v in checks['checks'].values()),
            'Smoke checker requires all 18 booleans')
    (out / 'PASS.json').write_text(json.dumps({'capture_sha256': CAP_HASH,
        'checker_sha256': CHECK_HASH, 'verify_sha256': VERIFY_HASH, 'utc': time.time()}, indent=2)+'\n')
    log({'verdict': 'PASS capture recheck', 'report_directory': str(out)})


def tests():
    import fcntl
    import pwd
    global REPORT
    require(pwd.getpwuid(os.getuid()).pw_name == 'ubuntu', 'Run as ubuntu, not root')
    for command in ('sudo', 'systemctl', 'journalctl', 'systemd-analyze'):
        require(shutil.which(command), 'Missing command ' + command)
    run('sudo', '-n', 'true')
    require(Path('/sys/fs/cgroup/cgroup.controllers').is_file(), 'cgroup v2 required')
    # Retain the lock file: unlinking a flock file introduces a race.
    lock = os.open('/tmp/rv3-acceptance-ubuntu.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    require(os.fstat(lock).st_uid == os.getuid(), 'Lock owner mismatch')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    root = Path(tempfile.mkdtemp(prefix='rv3-test-', dir='/tmp'))
    REPORT = root / 'commands.jsonl'
    log({'test_directory': str(root), 'note': 'Preserve this directory on all outcomes'})
    token = 'rv3audit-' + uuid.uuid4().hex
    template = (HERE / 'recorder_v3.service').read_text()
    require(digest(HERE / 'recorder_v3_proposed.py') == REC_HASH, 'Recorder pin mismatch')
    script = root / 'recorder_test.py'
    shutil.copyfile(HERE / 'recorder_v3_proposed.py', script)
    stub = root / 'stubborn.py'
    stub.write_text('import signal,time\nsignal.signal(signal.SIGINT,signal.SIG_IGN)\n'
                    'signal.signal(signal.SIGTERM,signal.SIG_IGN)\nprint("READY",flush=True)\n'
                    'while True: time.sleep(1)\n')
    units = {}
    errors = []
    event = threading.Event()
    sampler_errors = []
    samples = []
    before = {u: process_identity(props(u)['MainPID']) for u in
              ('recorder_v2.service', 'trades_sidecar.service')}

    def interrupted(signum, frame):
        raise RuntimeError('Interrupted by signal ' + str(signum))

    def sample():
        try:
            signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT, signal.SIGTERM})
            with (root / 'overlap.jsonl').open('x') as f:
                while not event.is_set():
                    pids = matching(script)
                    samples.append(len(pids))
                    f.write(json.dumps({'mono': time.monotonic(), 'pids': pids})+'\n')
                    f.flush()
                    event.wait(0.5)
        except Exception as e:
            sampler_errors.append(repr(e))

    def make(n, target, output=None):
        name = token + '-' + str(n) + '.service'
        dest = Path('/run/systemd/system') / name
        require(not os.path.lexists(dest) and props(name)['LoadState'] == 'not-found', 'Unit collision')
        text = template.replace('WorkingDirectory=/opt/recorder_v2', 'WorkingDirectory='+str(root))
        old = next(x for x in text.splitlines() if x.startswith('ExecStart='))
        command = PY + ' ' + str(target)
        if output is not None:
            command += ' --out-dir ' + str(output) + ' --pm-throttle-ms 100 --spot-throttle-ms 50 --depth-n 999 --book-keepalive-s 1 --staleness-s 30 --gzip-rotate'
        text = text.replace(old, 'ExecStart='+command)
        if n == 5:
            text = text.replace('TimeoutStopSec=30', 'TimeoutStopSec=10')
        local = root / name
        local.write_text(text)
        # Defer INT/TERM through publication and ownership registration. A pending
        # signal is delivered after the finally block, when cleanup knows the unit.
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT, signal.SIGTERM})
        try:
            run('sudo', '-n', PY, '-c',
                'import pathlib,sys,os; p=pathlib.Path(sys.argv[1]); f=p.open("xb"); os.fchmod(f.fileno(),0o644); f.write(pathlib.Path(sys.argv[2]).read_bytes()); f.close()',
                str(dest), str(local))
        finally:
            if dest.is_file():
                # Unique name and prechecked absence; a partial file is owned too.
                units[name] = (dest, digest(dest), target)
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        run('sudo', '-n', 'systemctl', 'daemon-reload')
        run('systemd-analyze', 'verify', str(dest))
        operative(props(name), str(root), command, '10s' if n == 5 else '30s')
        run('sudo', '-n', 'systemctl', 'start', name)
        return name

    def stop(name, target, timeout_expected=False, backoff_required=False):
        before_stop = props(name)
        if backoff_required:
            require(in_backoff(before_stop), 'T4 no longer in backoff; HOLD')
        group = test_group(name, before_stop)
        t = time.monotonic()
        run('sudo', '-n', 'systemctl', 'stop', name, allowed=(0, 1) if timeout_expected else (0,))
        elapsed = time.monotonic()-t
        p = stopped(name, group, target)
        log({'stop_elapsed': elapsed, 'unit': name})
        return p, elapsed, manager_rows(journal_rows(name), name)

    worker = threading.Thread(target=sample, daemon=True)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, interrupted)
    worker.start()
    try:
        run('systemctl', '--version')
        run(PY, '--version')
        run(PY, '-m', 'pip', 'show', 'websocket-client')
        n = make(1, script, root/'t1')
        time.sleep(90)
        p, elapsed, rows = stop(n, script)
        counts = collections.Counter(r.get('ev') for r in records(root/'t1'))
        clean_exit(p, elapsed, counts, rows)
        n = make(2, script, root/'t2')
        time.sleep(1)
        p, elapsed, rows = stop(n, script)
        startup_stop(p, elapsed, None, rows)
        log('T2 startup tape preserved; no claim of a complete capture or clean application initialization')
        n = make(3, script, root/'t3')
        time.sleep(30)
        old = props(n)
        require(int(old['MainPID']) > 0, 'T3 old PID missing')
        run('sudo', '-n', 'systemctl', 'restart', n)
        new = props(n)
        require(int(new['MainPID']) > 0 and new['MainPID'] != old['MainPID'], 'T3 replacement missing')
        require(not Path('/proc', old['MainPID']).exists(), 'T3 old process still exists')
        members = Path('/sys/fs/cgroup'+test_group(n, new), 'cgroup.procs').read_text().split()
        require(members == [new['MainPID']], 'T3 replacement cgroup has unexpected members')
        time.sleep(15)
        p, elapsed, rows = stop(n, script)
        clean_exit(p, elapsed, collections.Counter(r.get('ev') for r in records(root/'t3')),
                   rows, sessions=2, bound=30)
        restart_order(rows)
        n = make(4, script, Path('/proc')/token/'impossible')
        deadline = time.monotonic()+50
        while time.monotonic() < deadline:
            p = props(n)
            if in_backoff(p):
                rows = manager_rows(journal_rows(n), n)
                if restart_census_ready(rows):
                    # show and journal are separate snapshots. Recheck state rather
                    # than treating a new start without its later exit as failure.
                    current = props(n)
                    if in_backoff(current):
                        repeated_failures(current, rows)
                        p = current
                        break
            time.sleep(0.2)
        else:
            raise RuntimeError('T4 auto-restart with three restarts never observed')
        log({'T4_before_stop': p})
        stop(n, script, backoff_required=True)
        time.sleep(6)
        stopped(n, '/system.slice/'+n, script)
        n = make(5, stub)
        time.sleep(3)
        require('READY' in run('sudo', '-n', 'journalctl', '-u', n, '--no-pager'), 'T5 stub not ready')
        stub_pid = props(n).get('MainPID')
        require(stub_pid and stub_pid.isdigit() and int(stub_pid) > 0, 'T5 ready PID missing')
        p, elapsed, rows = stop(n, stub, True)
        escalation(p, elapsed, rows, stub_pid)
    except BaseException as e:
        errors.append(repr(e))
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, signal.SIG_IGN)
        saved_groups = {}
        for name, (dest, pin, target) in units.items():
            try:
                p = props(name)
                saved_groups[name] = test_group(name, p)
                run('sudo', '-n', 'systemctl', 'stop', name)
            except BaseException as e:
                errors.append('CLEANUP stop '+name+': '+repr(e))
        for name, (dest, pin, target) in units.items():
            try:
                state = stopped(name, saved_groups[name], target)
                if state['ActiveState'] == 'failed':
                    run('sudo', '-n', 'systemctl', 'reset-failed', name)
                require(digest(dest) == pin, 'Owned unit changed; refuse removal')
                run('sudo', '-n', 'rm', '--', str(dest))
                require(not os.path.lexists(dest), 'Unit file removal not confirmed')
            except BaseException as e:
                errors.append('CLEANUP '+name+': '+repr(e))
        try:
            run('sudo', '-n', 'systemctl', 'daemon-reload')
        except BaseException as e:
            errors.append('CLEANUP reload: '+repr(e))
        event.set()
        worker.join(timeout=5)
        if worker.is_alive() or sampler_errors or not samples or max(samples) != 1:
            errors.append('Sampler failed/overlap observed: '+str(sampler_errors))
        try:
            after = {u: process_identity(props(u)['MainPID']) for u in before}
            require(before == after, 'Production PID changed during tests')
        except BaseException as e:
            errors.append(repr(e))
        result = dict(verdict='FAIL' if errors else 'PASS', errors=errors,
                      report_directory=str(root), recorder_sha256=REC_HASH,
                      unit_sha256=digest(HERE/'recorder_v3.service'),
                      driver_sha256=digest(__file__), overlap='No overlap observed at sampled times' if samples and max(samples)==1 else 'FAILED')
        (root/'verdict.json').write_text(json.dumps(result, indent=2)+'\n')
        log(result)
        os.close(lock)
    require(not errors, 'Isolated tests failed; preserve directory and HOLD')


if __name__ == '__main__':
    try:
        require(sys.platform == 'linux', 'This helper is for the AWS Linux box only')
        command = sys.argv[1]
        if command == 'tests':
            tests()
        elif command == 'capture':
            capture(*sys.argv[2:])
        elif command == 'effective':
            effective(*sys.argv[2:])
        elif command == 'profile-save':
            profile_save(*sys.argv[2:])
        elif command == 'profile-compare':
            profile_compare(*sys.argv[2:])
        elif command == 'empty':
            empty(*sys.argv[2:])
        else:
            raise RuntimeError('Unknown subcommand')
    except BaseException as e:
        log({'verdict': 'FAIL', 'error': repr(e)})
        sys.exit(1)
