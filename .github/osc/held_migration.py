"""Whether procrastinate 3.11 workers live through the queue migration's lock.

A 3.11 fetch that waits inside its function while the migration adds a column
to the jobs table fails when it wakes up, and its worker exits. Three probes:

  held        the migration, made to sleep after its index swap and again before
              its transaction ends, under one worker that keeps fetching: it must
              live, and so must every job
  full-speed  the migration as written under several workers fetching as fast
              as they can: the same
  control     ``held`` on a migration known to be unsafe: a worker must die, or
              the workload would prove nothing

Each trial has its own copy of the POSTGRES_DB database, which is at the old
schema. It runs under the old tree's interpreter.
"""

import argparse
import ast
import asyncio
import collections
import datetime
import os
import re
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import NamedTuple

import blocked_fetch
import rolling_queue


class Load(NamedTuple):
    trials: int
    workers: int
    polling: float  # seconds between a worker's fetches of an empty queue
    batch: int  # jobs deferred at once
    pause: float  # seconds between two batches
    backlog: int  # defer only while fewer jobs wait; 0 defers regardless
    hold: bool  # whether the migration sleeps, once before it takes the lock


# A fetch that finds no job returns NULL, whose columns PostgreSQL never compares,
# so it survives the lock unguarded. Jobs therefore have to be waiting all the
# time, and few enough of them to be done soon after the trial.
HELD = Load(
    trials=10,
    workers=1,
    polling=0.02,
    batch=20,
    pause=0.01,
    backlog=40,
    hold=True,
)
LOADS = {
    "held": HELD,
    "full-speed": Load(
        trials=5,
        workers=4,
        polling=0.001,
        batch=3,
        pause=0.02,
        backlog=0,
        hold=False,
    ),
    "control": HELD._replace(trials=6),
}
CONCURRENCY = 20
FETCH = blocked_fetch.FUNCTIONS["fetch_job"]
ADDS_LOCK_MODE = re.compile(
    r"ALTER TABLE\b.*\bprocrastinate_jobs\b.*\bADD\b.*\block_mode\b", re.IGNORECASE
)


# --- the processes under test -------------------------------------------------


async def defer_steadily(load, journal):
    app, work, _ = rolling_queue.build_app(journal, periodic=False)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with app.open_async():
        journal.write("ready")
        while not stop.is_set():
            if load.backlog:
                queues = await app.job_manager.list_queues_async(
                    queue=rolling_queue.QUEUE
                )
                if sum(queue["todo"] for queue in queues) >= load.backlog:
                    await asyncio.sleep(load.pause)
                    continue
            ids = await work.batch_defer_async(*[{"seconds": 0}] * load.batch)
            journal.write("deferred", ids=ids)
            await asyncio.sleep(load.pause)


def child(probe, role, label, out):
    load = LOADS[probe]
    journal = rolling_queue.open_journal(role, label, out)
    if role == "deferrer":
        asyncio.run(defer_steadily(load, journal))
    else:
        asyncio.run(
            rolling_queue.work_queue(
                label,
                journal,
                drain=role == "drain",
                concurrency=CONCURRENCY,
                polling=load.polling,
            )
        )


# --- the migration ------------------------------------------------------------


def assigned(tree, name):
    """The constant a module assigns to a name, or None."""
    for node in tree.body:
        targets = (
            node.targets
            if isinstance(node, ast.Assign)
            else [node.target]
            if isinstance(node, ast.AnnAssign)
            else []
        )
        if any(isinstance(t, ast.Name) and t.id == name for t in targets):
            return node.value.value if isinstance(node.value, ast.Constant) else None
    return None


def migration_after(revision, versions):
    found = [
        path
        for path in sorted(versions.glob("*.py"))
        if assigned(ast.parse(path.read_text()), "down_revision") == revision
    ]
    if len(found) != 1:
        raise SystemExit(f"{len(found)} migrations revise {revision}, expected one")
    return found[0]


def is_autocommit_block(node):
    return isinstance(node, ast.With) and any(
        isinstance(item.context_expr, ast.Call)
        and isinstance(item.context_expr.func, ast.Attribute)
        and item.context_expr.func.attr == "autocommit_block"
        for item in node.items
    )


def add_sleeps(source):
    """Make a migration's upgrade() sleep after its autocommit block and at its end.

    The first lets every connection fetch between the index swap and the lock,
    the second holds the lock.
    """
    found = [
        node
        for node in ast.parse(source).body
        if isinstance(node, ast.FunctionDef) and node.name == "upgrade"
    ]
    if len(found) != 1:
        raise SystemExit(f"the migration has {len(found)} upgrade(), expected one")
    body = found[0].body
    blocks = [node for node in body if is_autocommit_block(node)]
    if len(blocks) != 1:
        raise SystemExit(f"upgrade() has {len(blocks)} autocommit blocks, expected one")
    if isinstance(body[-1], ast.Return) or body[-1] is blocks[0]:
        raise SystemExit("upgrade() does not end in a statement that keeps the lock")
    lines = source.splitlines(keepends=True)
    for node, seconds in ((body[-1], 2), (blocks[0], 1)):  # the later line first
        sleep = f'{" " * node.col_offset}op.execute("SELECT pg_sleep({seconds})")\n'
        lines.insert(node.end_lineno, sleep)
    return "".join(lines)


# --- the trials ---------------------------------------------------------------


class Trial(rolling_queue.Probe):
    def __init__(self, probe, trees, out):
        super().__init__(trees, out)
        self.probe = probe

    def child_command(self, label, role):
        script = Path(__file__).resolve()
        return self.command(
            label, "python", script, "child", self.probe, role, label, self.out
        )


def epoch(logged):
    when = datetime.datetime.fromisoformat(logged)
    return when.replace(tzinfo=datetime.UTC).timestamp()


def read_server_log(log, database):
    """Return (lock taken, COMMIT issued, fetch times, errors) for one trial.

    A statement is logged when it starts, so the one after the ALTER TABLE shows
    that the lock was taken by then.
    """
    entries = [
        (epoch(at), pid, level, " ".join(message.split()))
        for at, pid, name, level, message in blocked_fetch.LOG_ENTRY.findall(log)
        if name == database
    ]
    migration = taken = commit = None
    fetches, errors = [], []
    for at, pid, level, message in entries:
        if level in ("ERROR", "FATAL", "PANIC"):
            errors.append((at, f"{level}: {message}"))
        match = blocked_fetch.STATEMENT.match(message) if level == "LOG" else None
        if not match:
            continue
        statement = match.group(1)
        if migration is None:
            if ADDS_LOCK_MODE.match(statement):
                migration = pid
        elif pid == migration and commit is None:
            taken = taken or at
            if statement.upper().startswith("COMMIT"):
                commit = at
        if FETCH in statement and statement.startswith("SELECT"):
            fetches.append(at)
    return taken, commit, fetches, errors


def migration_window(since, database):
    deadline = time.monotonic() + 15
    while True:
        found = read_server_log(blocked_fetch.server_log(since), database)
        if found[1] is not None:
            return found
        if time.monotonic() > deadline:
            raise rolling_queue.ProbeFailure("the migration is not in the server's log")
        time.sleep(1)


def job_failures(trial):
    """What was lost, left or run twice."""
    jobs = {
        job_id: status
        for job_id, status in trial.query(
            "SELECT id, status::text FROM catalog.procrastinate_jobs"
        )
    }
    deferred = [
        job_id
        for entry in trial.journal("old-deferrer")
        if entry["event"] == "deferred"
        for job_id in entry["ids"]
    ]
    runs = collections.Counter(
        entry["job_id"]
        for name in (*trial.processes, "old-drain")
        for entry in trial.journal(name)
        if entry["event"] == "run"
    )
    failures = []
    if not deferred:
        failures.append("nothing was deferred")
    if lost := set(deferred) - set(jobs):
        failures.append(f"{len(lost)} deferred jobs are not in the queue table")
    for status, count in collections.Counter(jobs.values()).items():
        if status != "succeeded":
            failures.append(f"{count} jobs ended {status}")
    if wrong := [job_id for job_id in jobs if runs[job_id] != 1]:
        failures.append(f"{len(wrong)} jobs ran twice or never, first {wrong[:5]}")
    return failures, len(jobs)


def run_trial(probe, number, trees, out):
    """Return (fetches while the lock was held, workers it killed, failures)."""
    load = LOADS[probe]
    workers = [f"old-worker-{n}" for n in range(1, load.workers + 1)]
    database = blocked_fetch.copy_database(f"trial_{number}")
    out.mkdir(parents=True)
    os.environ["POSTGRES_DB"] = database  # for the trial and all it starts
    since = f"{time.time():.3f}"
    trial = Trial(probe, trees, out)
    failures = []
    try:
        for name in workers:
            trial.start("old", name.removeprefix("old-"))
        trial.start("old", "deferrer")
        # Meet the jobs and the polling at a different point each time.
        trial.hold(3)
        time.sleep(number * 0.013)
        trial.migrate()
        trial.mark("migrated")
        _, has_lock_mode = trial.schema()
        if not has_lock_mode:
            raise rolling_queue.ProbeFailure("the migration did not add lock_mode")

        if probe == "control":
            time.sleep(5)
            died = [n for n in workers if trial.processes[n].poll() is not None]
            taken, commit, fetches, _ = migration_window(since, database)
            held = sum(taken <= at <= commit for at in fetches)
            codes = [trial.processes[name].returncode for name in died]
            blocked_fetch.fact(
                f"control trial {number}: {len(died)} of {len(workers)} workers died,"
                f" exit codes {codes}; lock held {commit - taken:.3f} s,"
                f" {held} fetches made meanwhile"
            )
            deaths = 0
            for name in died:
                text = (out / f"{name}.log").read_text(errors="replace")
                causes = re.findall(r"^psycopg\.errors\..*", text, re.MULTILINE)
                cause = " / ".join(dict.fromkeys(causes)) or "no psycopg error logged"
                blocked_fetch.fact(f"control trial {number}, {name}: {cause}")
                deaths += "DatatypeMismatch" in cause
            return held, deaths, []

        trial.hold(3)
        trial.mark("stop")
        trial.stop("old-deferrer")
        trial.drain()
        trial.stop(*workers)
        # A worker can defer one more tick of the periodic task as it stops.
        with open(out / "old-drain.log", "ab") as log:
            trial.exit_codes["old-drain"] = subprocess.run(
                **trial.child_command("old", "drain"),
                stdout=log,
                timeout=90,
                check=False,
            ).returncode

        failures, jobs = job_failures(trial)
        taken, commit, fetches, errors = migration_window(since, database)
        held = sum(taken <= at <= commit for at in fetches)
        # Stopping a process cancels what it waits for, which the server logs.
        errors = [text for at, text in errors if at < trial.marks["stop"]]
        if errors:
            failures.append(f"{len(errors)} errors in the server log: {errors[0]}")
        [(after, first)] = trial.query(
            "SELECT count(*), min(extract(epoch FROM at))::float8"
            " FROM catalog.procrastinate_events"
            f" WHERE type = 'started' AND extract(epoch FROM at) > {commit}"
            f" AND extract(epoch FROM at) < {trial.marks['stop']}"
        )
        if after:
            resumed = f"{after} jobs fetched after the commit, first {first - commit:.3f} s later"
        else:
            resumed = "no job fetched after the commit"
            failures.append(resumed)
        failures += trial.process_failures()
        blocked_fetch.fact(
            f"{probe} trial {number}: {'FAILED' if failures else 'ok'};"
            f" lock held {commit - taken:.3f} s, {held} fetches made meanwhile;"
            f" {resumed}; {jobs} jobs"
        )
        return held, 0, failures
    except (rolling_queue.ProbeFailure, subprocess.TimeoutExpired) as exc:
        trial.kill()
        return 0, 0, [str(exc), *trial.process_failures()]
    finally:
        trial.kill()
        trial.db.close()
        os.environ["POSTGRES_DB"] = blocked_fetch.SOURCE


def drive(probe, old, new, out):
    trees = {"old": old.resolve(), "new": new.resolve()}
    load = LOADS[probe]
    if load.hold:
        path = migration_after(
            rolling_queue.OLD_REVISION, trees["new"] / "alembic/versions"
        )
        path.write_text(add_sleeps(path.read_text()))
        print(f"{path.name} now sleeps after its autocommit block and at its end")
    blocked_fetch.log_statements(duration="off")

    held, died, failures = 0, 0, []
    for number in range(1, load.trials + 1):
        trial_out = out.resolve() / f"trial-{number}"
        try:
            fetches, deaths, found = run_trial(probe, number, trees, trial_out)
        except Exception as exc:  # broad: the other trials still count
            traceback.print_exc()
            fetches, deaths, found = 0, 0, [f"{type(exc).__name__}: {exc}"]
        held, died = held + fetches, died + deaths
        for failure in found:
            failures.append(f"trial {number}: {failure}")
            print(f"ASSERTION FAILED: {failures[-1]}", flush=True)
        if found:
            rolling_queue.print_tails(trial_out)

    if not held:
        failures.append("no fetch was made while the lock was held")
    if probe == "control" and not died:
        failures.append(
            "no worker died of the row mismatch: the workload misses the window"
        )
    blocked_fetch.fact(
        f"{probe} total: {load.trials} trials, {held} fetches made while the lock was"
        f" held, {died} workers died of the row mismatch, {len(failures)} failed assertions"
    )
    lines = [f"ASSERTION FAILED: {failure}" for failure in failures]
    print(*lines, sep="\n")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as file:
            file.write("\n".join(["```", *blocked_fetch.facts, *lines, "```", ""]))
    if failures:
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("probe", choices=LOADS)
    run.add_argument("--old", type=Path, required=True, help="the old tree's backend")
    run.add_argument("--new", type=Path, required=True, help="the new tree's backend")
    run.add_argument("--out", type=Path, required=True, help="a directory to create")
    process = commands.add_parser("child")
    process.add_argument("probe", choices=LOADS)
    process.add_argument("role")
    process.add_argument("label")
    process.add_argument("out", type=Path)
    args = parser.parse_args()
    if args.command == "run":
        drive(args.probe, args.old, args.new, args.out)
    else:
        child(args.probe, args.role, args.label, args.out)


if __name__ == "__main__":
    main()
