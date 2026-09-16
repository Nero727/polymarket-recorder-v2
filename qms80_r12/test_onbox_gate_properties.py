#!/usr/bin/env python3
"""Pure r12 property/lifecycle fixtures: no systemctl, network, production access or writes."""
import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location('onbox_gate', Path(__file__).with_name('onbox_gate.py'))
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)

EMPTY_LISTS = ('ExecStartPre', 'ExecStartPost', 'ExecStop', 'ExecStopPost', 'EnvironmentFiles')
WORK = '/opt/recorder_v2'
COMMAND = gate.PY + ' /opt/recorder_v2/recorder.py --depth-n 999'


def baseline():
    return dict(Type='simple', User='ubuntu', WorkingDirectory=WORK,
                Environment='PYTHONUNBUFFERED=1', Restart='always', RestartUSec='5s',
                KillMode='control-group', TimeoutStopUSec='30s', StartLimitIntervalUSec='0',
                StandardOutput='journal', StandardError='journal', KillSignal='2', DropInPaths='',
                ExecStartPre='', ExecStartPost='', ExecStop='', ExecStopPost='', EnvironmentFiles='',
                ExecStart='{ path=' + gate.PY + ' ; argv[]=' + COMMAND + ' ; ignore_errors=no ; }')


class PropertyTests(unittest.TestCase):
    def setUp(self):
        # Even an accidental future subprocess call must fail this pure suite.
        guard = patch.object(gate.subprocess, 'run', side_effect=AssertionError('Subprocess forbidden'))
        guard.start()
        self.addCleanup(guard.stop)

    def check(self, properties, timeout='30s'):
        gate.operative(properties, WORK, COMMAND, timeout)

    def test_explicit_empty_lists_pass(self):
        self.check(baseline())

    def test_each_absent_list_passes(self):
        for key in EMPTY_LISTS:
            with self.subTest(key=key):
                p = baseline()
                del p[key]
                self.check(p)

    def test_all_absent_lists_pass(self):
        p = baseline()
        for key in EMPTY_LISTS:
            del p[key]
        self.check(p)

    def test_each_nonempty_list_fails(self):
        for key in EMPTY_LISTS:
            with self.subTest(key=key):
                p = baseline()
                p[key] = '/unexpected'
                with self.assertRaises(RuntimeError):
                    self.check(p)

    def test_required_properties_cannot_be_absent(self):
        for key in set(baseline()) - set(EMPTY_LISTS) - {'DropInPaths'}:
            with self.subTest(key=key):
                p = baseline()
                del p[key]
                with self.assertRaises(RuntimeError):
                    self.check(p)

    def test_required_properties_cannot_be_empty(self):
        for key in set(baseline()) - set(EMPTY_LISTS) - {'DropInPaths'}:
            with self.subTest(key=key):
                p = baseline()
                p[key] = ''
                with self.assertRaises(RuntimeError):
                    self.check(p)

    def test_dropin_omission_empty_and_nonempty(self):
        p = baseline()
        del p['DropInPaths']
        self.check(p)
        p['DropInPaths'] = ''
        self.check(p)
        p['DropInPaths'] = '/etc/systemd/system/recorder_v2.service.d/profile.conf'
        with self.assertRaises(RuntimeError):
            self.check(p)

    def test_kill_signal_spellings(self):
        for value in ('2', 'SIGINT'):
            p = baseline()
            p['KillSignal'] = value
            self.check(p)
        p['KillSignal'] = 'SIGTERM'
        with self.assertRaises(RuntimeError):
            self.check(p)

    def test_time_formats_fail_closed_and_test_timeout_is_explicit(self):
        for key, value in (('RestartUSec', '5000000'), ('TimeoutStopUSec', '31s'),
                           ('StartLimitIntervalUSec', '1us')):
            p = baseline()
            p[key] = value
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                self.check(p)
        p = baseline()
        p['TimeoutStopUSec'] = '10s'
        self.check(p, timeout='10s')
        with self.assertRaises(RuntimeError):
            self.check(p)

    def test_changed_argv_and_ignored_errors_fail(self):
        for old, new in (('999', '10'), ('ignore_errors=no', 'ignore_errors=yes')):
            p = baseline()
            p['ExecStart'] = p['ExecStart'].replace(old, new)
            with self.subTest(change=new), self.assertRaises(RuntimeError):
                self.check(p)

    def test_props_requests_all_without_executing_systemctl(self):
        with patch.object(gate, 'run', return_value='LoadState=loaded\nExecStartPre=\n') as fake:
            p = gate.props('fixture.service')
        self.assertIn('--all', fake.call_args.args)
        self.assertEqual(p['ExecStartPre'], '')


UNIT = 'rv3audit-a-1.service'
START_ID = '39f53479d3a045ac8e11786248231fbf'
STOP_ID = '9d1aaa27d60140bd96365438aad20286'


def row(message='', tick=1, **extra):
    return dict(_PID='1', UNIT=UNIT, MESSAGE=UNIT+': '+message,
                __MONOTONIC_TIMESTAMP=str(tick), **extra)


def success_rows():
    return [row('Deactivated successfully.')]


def runtime():
    return dict(baseline(), LoadState='loaded', ActiveState='inactive', SubState='dead',
                MainPID='0', NRestarts='0', ExecMainCode='0', ExecMainStatus='0',
                Result='success', ControlGroup='', ExecMainStartTimestampMonotonic='0',
                InactiveEnterTimestampMonotonic='0',
                FragmentPath='/etc/systemd/system/recorder_v2.service')


def counts(n=1):
    return gate.collections.Counter(session_start=n, session_stop=n)


def failure_rows(n=4, status=1):
    result = []
    for i in range(n):
        result += [row(tick=i*10+1, MESSAGE_ID=START_ID),
                   row('Main process exited, code=exited, status=%d/FAILURE' % status, tick=i*10+2)]
    return result


def kill_rows(pid='123'):
    return [row("State 'stop-sigterm' timed out. Killing."),
            row('Killing process '+pid+' (python3) with signal SIGKILL.', tick=2),
            row('Main process exited, code=killed, status=9/KILL', tick=3),
            row("Failed with result 'timeout'.", tick=4, UNIT_RESULT='timeout')]


class LifecycleTests(unittest.TestCase):
    setUp = PropertyTests.setUp
    check = PropertyTests.check
    # Inherit the subprocess prohibition; original property tests run only in their own class.
    def test_t1_observed_systemd255_shape(self):
        gate.clean_exit(runtime(), .463, counts(), success_rows())
        gate.validate_stopped(runtime())
        self.assertEqual(gate.test_group(UNIT, runtime()), '/system.slice/'+UNIT)

    def test_recorded_onbox_t1_evidence(self):
        root = Path(__file__).parent / 'fixtures/onbox_runs_2026-09-16/r9_session/isolated-tests-FAILED'
        entries = [gate.json.loads(line)['evidence'] for line in
                   (root/'commands.jsonl').read_text().splitlines()]
        i = next(i for i,e in enumerate(entries) if isinstance(e,dict) and 'stop_elapsed' in e)
        stop = entries[i]
        sample = next(e for e in reversed(entries[:i]) if isinstance(e,dict) and
                      e.get('command', [])[:3] == ['systemctl', 'show', stop['unit']])
        p = dict(line.split('=',1) for line in sample['output'].splitlines() if '=' in line)
        self.assertEqual(p['ExecMainCode'], '0')
        tape = gate.collections.Counter(r.get('ev') for r in gate.records(root/'t1'))
        gate.validate_stopped(p)
        gate.clean_exit(p, stop['stop_elapsed'], tape, [])
        self.assertEqual(tape['session_start'], 1)
        self.assertEqual(tape['session_stop'], 1)

    def test_t1_rejects_bad_tape_time_and_cleanup_failure(self):
        for elapsed, tape, rows in [(6, counts(), success_rows()),
                                     (.4, counts(0), success_rows()),
                                     (.4, counts(), [row('Main process exited, code=exited, status=120/EXIT')])]:
            with self.assertRaises(RuntimeError):
                gate.clean_exit(runtime(), elapsed, tape, rows)

    def test_missing_result_requires_journal_proof(self):
        p = runtime()
        del p['Result']
        gate.clean_exit(p, .4, counts(), success_rows())
        with self.assertRaises(RuntimeError):
            gate.clean_exit(p, .4, counts(), [])

    def test_startup_accepts_zero_code_and_preserves_partial_startup(self):
        p = runtime()
        for code in (None, '', '0', 'unexpected'):
            p['ExecMainCode'] = code
            gate.startup_stop(p, .4, gate.collections.Counter(session_start=1), success_rows())
        p['ExecMainStatus'] = '2'
        gate.startup_stop(p, .4, counts(0), success_rows())

    def test_startup_rejects_timeout_kill_and_failed_result(self):
        for key, value in [('Result', 'timeout'), ('ExecMainStatus', '9')]:
            p = runtime(); p[key] = value
            with self.assertRaises(RuntimeError):
                gate.startup_stop(p, .4, counts(0), success_rows())
        with self.assertRaises(RuntimeError):
            gate.startup_stop(runtime(), .4, counts(0), kill_rows())

    def test_restart_uses_journal_not_reset_timestamp_properties(self):
        rows = [row(tick=1, MESSAGE_ID=START_ID), row(tick=2, MESSAGE_ID=STOP_ID),
                row(tick=3, MESSAGE_ID=START_ID)]
        gate.restart_order(rows)
        for bad in [rows[:1]+rows[2:], [rows[0], dict(rows[1], __MONOTONIC_TIMESTAMP='4'), rows[2]]]:
            with self.assertRaises(RuntimeError):
                gate.restart_order(bad)
        for value in (None, '', 'unknown'):
            bad = [dict(rows[0], __MONOTONIC_TIMESTAMP=value)] + rows[1:]
            with self.assertRaises(RuntimeError):
                gate.restart_order(bad)

    def test_failure_journal_replaces_code_status_and_restart_count(self):
        for value in (None, '', '0', 'unexpected'):
            p = dict(runtime(), ActiveState='activating', SubState='auto-restart',
                     ExecMainCode=value, ExecMainStatus=value, NRestarts=value)
            gate.repeated_failures(p, failure_rows())

    def test_failure_journal_rejects_false_restarts_zero_exit_and_wrong_state(self):
        p = dict(runtime(), ActiveState='activating', SubState='auto-restart')
        for rows in (failure_rows(3), failure_rows(status=0), []):
            with self.assertRaises(RuntimeError):
                gate.repeated_failures(p, rows)
        for key in ('SubState', 'ActiveState', 'MainPID'):
            for value in (None, '', 'unexpected'):
                bad = dict(p); bad[key] = value
                with self.assertRaises(RuntimeError):
                    gate.repeated_failures(bad, failure_rows())

    def test_fourth_start_without_its_exit_is_pending(self):
        rows = failure_rows(3) + [row(tick=31, MESSAGE_ID=START_ID)]
        self.assertFalse(gate.restart_census_ready(rows))
        rows.append(row('Main process exited, code=exited, status=1/FAILURE', tick=32))
        self.assertTrue(gate.restart_census_ready(rows))

    def test_census_requires_both_counts_without_assuming_snapshot_atomicity(self):
        self.assertFalse(gate.restart_census_ready(failure_rows(3)))
        self.assertFalse(gate.restart_census_ready(failure_rows(4, status=0)))
        self.assertTrue(gate.restart_census_ready(failure_rows(4)))

    def test_sigkill_does_not_depend_on_reset_wait_status_properties(self):
        for value in (None, '', '0', 'unexpected'):
            p = dict(runtime(), Result='timeout', ExecMainCode=value, ExecMainStatus=value)
            gate.escalation(p, 10.1, kill_rows(), '123')
        p.pop('Result')
        gate.escalation(p, 10.1, kill_rows(), '123')

    def test_sigkill_requires_targeted_escalation_within_bound(self):
        p = dict(runtime(), Result='timeout')
        for rows, elapsed, pid in [(kill_rows()[1:],10,'123'),
                                    (kill_rows()[:1]+kill_rows()[2:],10,'123'),
                                    (kill_rows(),10,'999'), (kill_rows(),2,'123')]:
            with self.assertRaises(RuntimeError):
                gate.escalation(p, elapsed, rows, pid)

    def test_process_messages_cannot_spoof_manager_evidence(self):
        rows = [dict(r, _PID='123') for r in kill_rows()]
        self.assertEqual(gate.manager_rows(rows, UNIT), [])
        self.assertEqual(gate.manager_rows(kill_rows(), 'other.service'), [])
        with self.assertRaises(RuntimeError):
            gate.escalation(dict(runtime(), Result='timeout'), 10, gate.manager_rows(rows, UNIT), '123')

    def test_equivalent_time_and_environment_renderings(self):
        p = baseline()
        p.update(RestartUSec='5000ms', TimeoutStopUSec='30sec', StartLimitIntervalUSec='0us',
                 Environment='"PYTHONUNBUFFERED=1"')
        self.check(p)
        for value in (None, '', 'infinity', 'nonsense'):
            with self.assertRaises(RuntimeError):
                gate.seconds(value)


# One separately counted test for each absent/empty/unexpected property shape.
# Every property the driver requests is classified; adding a field requires a fixture policy.
DIAGNOSTIC = {'ExecMainCode', 'NRestarts', 'ExecMainStartTimestampMonotonic',
              'InactiveEnterTimestampMonotonic'}
SPECIAL = {'LoadState', 'ActiveState', 'SubState', 'MainPID', 'ExecMainStatus', 'Result',
           'ControlGroup', 'FragmentPath'}
assert set(gate.PROPERTY_FIELDS.split(',')) == set(baseline()) | DIAGNOSTIC | SPECIAL


class PropertyShapeMatrix(unittest.TestCase):
    setUp = PropertyTests.setUp
    check = PropertyTests.check


def matrix_case(key, shape):
    def case(self):
        p = runtime()
        if shape == 'absent':
            del p[key]
        else:
            p[key] = '' if shape == 'empty' else 'unexpected'
        accepted = (key in DIAGNOSTIC or
                    (shape != 'unexpected' and key in set(EMPTY_LISTS) |
                     {'DropInPaths', 'ControlGroup', 'Result', 'ExecMainStatus'}))
        def evaluate():
            if key in DIAGNOSTIC or key in {'Result', 'ExecMainStatus'}:
                gate.clean_exit(p, .463, counts(), success_rows())
            elif key == 'ControlGroup':
                gate.test_group(UNIT, p)
            elif key in {'ActiveState', 'MainPID'}:
                gate.validate_stopped(p)
            elif key == 'SubState':
                gate.require(gate.in_backoff(dict(p, ActiveState='activating')), 'Backoff missing')
            elif key == 'LoadState':
                text = '\n'.join(k+'='+v for k,v in p.items())+'\n'
                with patch.object(gate, 'run', return_value=text):
                    gate.props(UNIT)
            elif key == 'FragmentPath':
                with patch.object(gate, 'props', return_value=p), patch.object(gate, 'operative'):
                    gate.effective()
            else:
                self.check(p)
        if accepted:
            evaluate()
        else:
            with self.assertRaises(RuntimeError):
                evaluate()
    return case


for field in sorted(gate.PROPERTY_FIELDS.split(',')):
    for shape in ('absent', 'empty', 'unexpected'):
        setattr(PropertyShapeMatrix, 'test_shape_'+field+'_'+shape, matrix_case(field, shape))


if __name__ == '__main__':
    unittest.main(verbosity=1)
