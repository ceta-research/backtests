#!/usr/bin/env python3
"""Run the offline tests and static gates in parallel, with a time limit per process."""
import argparse
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time
from collections import deque

from shares import SHARES, part_slice

SCRIPTS = pathlib.Path(__file__).resolve().parent
GRACE = 5   # seconds a stopped test and its children have to clean up


def plan(parser, tests):
    names = {p.stem for p in SCRIPTS.glob("test_*.py") if p.is_file()}
    names.add("verify_floor_guard")
    aliases = {alias: name for name in names for alias in (name, f"{name}.py", f"scripts/{name}.py")}
    selected = set()
    for test in tests:
        if test not in aliases:
            parser.error(f"unknown test: {test!r}")
        selected.add(aliases[test])
    if not tests:
        selected = names
    for name in selected | SHARES.keys():
        if name not in names or not (SCRIPTS / f"{name}.py").is_file():
            parser.error(f"no test file for {name!r}")

    pending = deque()
    for name, n in SHARES.items():
        if name in selected:
            pending.extend((name, f"{i}/{n}" if n > 1 else None) for i in range(1, n + 1))
    pending.extend((name, None) for name in sorted(selected - SHARES.keys()))
    return pending


def launch(name, share, output):
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0", PYTHONUNBUFFERED="1")   # unbuffered: a killed test's output is kept
    env.pop("TEST_SHARE", None)
    if share:
        env["TEST_SHARE"] = share
    return subprocess.Popen([sys.executable, SCRIPTS / f"{name}.py"], cwd=SCRIPTS.parent, env=env,
                            stdout=output, stderr=subprocess.STDOUT, start_new_session=True)


def exited(proc):
    # Leave the leader's pid reserved until killpg where the OS supports it.
    if hasattr(os, "waitid"):
        return os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None
    return proc.poll() is not None


def signal_group(proc, sig):
    """Signal the test's group; False when nobody is left in it."""
    try:
        os.killpg(proc.pid, sig)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def group_left(proc):
    proc.poll()   # an ended leader counts as left until it is collected
    return signal_group(proc, 0)


def kill_group(proc):
    signal_group(proc, signal.SIGKILL)
    return proc.wait()


def stop_groups(procs):
    """End tests that still run: SIGTERM first, so that they and their children can end what they started in sessions
    of their own, then SIGKILL to each group that isn't empty by then."""
    for proc in procs:
        signal_group(proc, signal.SIGTERM)
    end, left = time.monotonic() + GRACE, list(procs)
    while (left := list(filter(group_left, left))) and time.monotonic() < end:
        time.sleep(0.05)
    for proc in left:
        kill_group(proc)


def failure(code):
    if code < 0:
        try:
            return signal.Signals(-code).name
        except ValueError:
            return f"signal {-code}"
    if code:
        return f"exit code {code}"


def report(label, start, reason, output=None):
    seconds = time.monotonic() - start
    print(f"{'FAIL' if reason else 'ok':4} {seconds:6.1f}s  {label}", flush=True)
    if reason:
        print(f"  {reason}", flush=True)
        if output:
            output.seek(0)
            tail = b"".join(deque(output, 200)).decode(errors="replace")
            print(tail.removesuffix("\n"), flush=True)
    return seconds, label, reason


def run(pending, jobs, timeout):
    stopped = False

    def stop(signum, frame):
        # A signal during Popen must let us register the new group before cleanup.
        nonlocal stopped
        stopped = True

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        if sig != signal.SIGHUP or signal.getsignal(sig) != signal.SIG_IGN:   # nohup ignores it: go on
            signal.signal(sig, stop)
    running, results = {}, []
    ending = {}   # {a test over its time: when its group gets SIGKILL}
    try:
        while (pending or running) and not stopped:
            while pending and len(running) < jobs and not stopped:
                name, share = pending.popleft()
                label = f"{name} {share}" if share else name
                start = time.monotonic()
                output = None
                try:
                    output = tempfile.TemporaryFile()
                    if stopped:
                        output.close()
                        break
                    proc = launch(name, share, output)
                except OSError as exc:
                    if output:
                        output.close()
                    results.append(report(label, start, f"couldn't start: {exc}"))
                else:
                    running[proc] = label, start, output

            for proc, (label, start, output) in list(running.items()):
                if stopped:
                    break
                now = time.monotonic()
                if proc in ending:
                    if group_left(proc):
                        if now < ending[proc]:
                            continue
                        kill_group(proc)
                    reason = f"timed out after {timeout}s"
                elif exited(proc):
                    reason = failure(kill_group(proc))
                else:
                    if now - start >= timeout:
                        signal_group(proc, signal.SIGTERM)
                        ending[proc] = now + GRACE
                    continue
                del running[proc]
                with output:
                    results.append(report(label, start, reason, output))
            if running and not stopped and (not pending or len(running) == jobs):
                time.sleep(0.05)
    finally:
        stop_groups(running)
        for _, _, output in running.values():
            output.close()
    return results, stopped


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 1))
    parser.add_argument("--timeout", type=float, default=3600)
    parser.add_argument("--part", type=part_slice, metavar="i/n", help="run every n-th process from the i-th")
    parser.add_argument("tests", nargs="*")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be at least 1")
    if not args.timeout > 0:   # nan too
        parser.error("--timeout must be over 0")
    pending = plan(parser, args.tests)
    if args.part:
        every = list(pending)
        pending = deque(every[args.part])
        print(f"Part: {len(pending)} of {len(every)} processes")
    sys.stdout.reconfigure(errors="replace")   # a failed test's output may hold what this terminal can't show
    start = time.monotonic()
    results, stopped = run(pending, args.jobs, args.timeout)
    if stopped:
        print("Stopped before the end: not every test ran")
    print(f"Wall time: {time.monotonic() - start:.1f}s")
    print("Slowest:")
    for elapsed, label, _ in sorted(results, reverse=True)[:10]:
        print(f"  {elapsed:6.1f}s  {label}")
    failed = [label for _, label, reason in results if reason]
    if failed:
        print("Failed:", ", ".join(failed))
    return int(stopped or bool(failed))


if __name__ == "__main__":
    sys.exit(main())
