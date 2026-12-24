"""Run the previous release's queue code through a schema migration.

``run`` drives the probe. It starts itself again under each tree's own
interpreter as a worker or a deferring process ("old" is the previous release,
"new" the tree under test), and all queue work goes through procrastinate's
public API on the connector that tree builds:

  1. before     the old worker and deferrer work on the old schema
  2. migration  the new tree's ``alembic upgrade heads`` runs under them
  3. old only   they keep working on the new schema
  4. together   a new worker and deferrer join them on the same queue

Then the deferrers stop, the queue drains and the workers get SIGTERM. The
checks read the queue tables, the files the processes wrote and their logs.
"""

import argparse
import asyncio
import collections
import copy
import itertools
import json
import logging
import os
import re
import signal
import subprocess
import sys
import time
from importlib.metadata import version
from pathlib import Path

QUEUE = "rolling"
LOCKS = 3
PERIOD = 0.5
# The deferrers share the lock strings but not the moment they defer. Two jobs
# with one lock whose inserts commit out of id order can both be picked, and
# procrastinate 3.11 stops its worker on the unique violation that follows.
# That is true without any migration, so it must not decide this probe.
OFFSET = {"old": 0.0, "new": PERIOD / 2}
OLD_TREE = "previous (1.38.0 as prepared, procrastinate 3.11.0)"
OLD_REVISION = "0121_workspace_export_history"
PROCRASTINATE = {"old": r"3\.11\.0", "new": r"3\.12\.\d+"}

BEFORE, MIGRATION, OLD_ONLY, TOGETHER = "before", "migration", "old only", "together"
PHASES = (BEFORE, MIGRATION, OLD_ONLY, TOGETHER)


class ExpectedFailure(Exception):
    """The one failure of the task that is there to be retried."""


class ProbeFailure(Exception):
    """An assertion that ends the run early."""


# --- the processes under test -------------------------------------------------


class LogFormatter(logging.Formatter):
    """Leaves out the expected failure's traceback, so any other one stands out."""

    def format(self, record):
        if record.exc_info and isinstance(record.exc_info[1], ExpectedFailure):
            record = copy.copy(record)
            record.exc_info = record.exc_text = None
        return super().format(record)


class Journal:
    def __init__(self, path):
        self._file = open(path, "a", buffering=1)

    def write(self, event, **fields):
        fields |= {"event": event, "pid": os.getpid(), "at": time.time()}
        self._file.write(json.dumps(fields) + "\n")


def build_app(journal, *, periodic):
    import procrastinate

    from app.platform.jobs import queue_connector

    source = Path(queue_connector.__file__).resolve()
    if not source.is_relative_to(Path.cwd()):
        raise RuntimeError(f"queue_connector comes from {source}, not {Path.cwd()}")

    app = procrastinate.App(connector=queue_connector.make_queue_connector())

    async def run(context, seconds):
        start = time.time()
        await asyncio.sleep(seconds)
        journal.write(
            "run",
            job_id=context.job.id,
            task=context.job.task_name,
            lock=context.job.lock,
            attempt=context.job.attempts,
            start=start,
            end=time.time(),
        )

    @app.task(name="work", queue=QUEUE, pass_context=True)
    async def work(context, seconds=0.05):
        await run(context, seconds)

    @app.task(
        name="fails_once",
        queue=QUEUE,
        pass_context=True,
        retry=procrastinate.RetryStrategy(max_attempts=2, wait=1),
    )
    async def fails_once(context):
        await run(context, 0.05)
        if context.job.attempts == 0:
            raise ExpectedFailure

    @app.task(name="tick", queue=QUEUE, pass_context=True)
    async def tick(context, timestamp):
        await run(context, 0.01)

    if periodic:
        app.periodic(cron="* * * * * *")(tick)
    return app, work, fails_once


async def work_queue(label, journal, *, drain=False, concurrency=2, polling=1.0):
    # The drain takes what is there and leaves. Without the periodic task it
    # adds nothing of its own.
    app, _, _ = build_app(journal, periodic=not drain)
    async with app.open_async():
        journal.write("ready", procrastinate=version("procrastinate"))
        await app.run_worker_async(
            queues=[QUEUE],
            name=label,
            # The default is less than defer_jobs' bursts, so one worker can't
            # take them all.
            concurrency=concurrency,
            fetch_job_polling_interval=polling,
            wait=not drain,
        )


async def defer_jobs(label, journal):
    from procrastinate.exceptions import AlreadyEnqueued

    app, work, fails_once = build_app(journal, periodic=False)
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    locks = itertools.cycle(f"lock-{n}" for n in range(LOCKS))

    async with app.open_async():
        journal.write("ready", procrastinate=version("procrastinate"))
        for turn in itertools.count():
            try:
                await asyncio.wait_for(
                    stop.wait(), (OFFSET[label] - time.time()) % PERIOD
                )
                return
            except TimeoutError:
                pass

            journal.write("deferred", kind="single", ids=[await work.defer_async()])
            ids = await work.batch_defer_async({}, {}, {})
            journal.write("deferred", kind="batch", ids=ids)
            for _ in range(2):
                locked = work.configure(lock=next(locks))
                ids = [await locked.defer_async(seconds=0.1)]
                journal.write("deferred", kind="locked", ids=ids)
            if turn % 2:
                continue
            ids = await fails_once.batch_defer_async({}, {}, {})
            journal.write("deferred", kind="fails once", ids=ids)
            # The first job waits long enough for the second to collide with it.
            for _ in range(2):
                colliding = work.configure(
                    queueing_lock="collide", schedule_in={"milliseconds": 300}
                )
                try:
                    ids = [await colliding.defer_async()]
                except AlreadyEnqueued:
                    journal.write("already enqueued")
                else:
                    journal.write("deferred", kind="queueing lock", ids=ids)


def open_journal(role, label, out):
    """Set up a child's log and journal, once it has the right procrastinate."""
    handler = logging.StreamHandler()
    handler.setFormatter(
        LogFormatter("%(levelname)s %(asctime)s %(name)s: %(message)s")
    )
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    journal = Journal(out / f"{label}-{role}.jsonl")
    installed = version("procrastinate")
    if not re.fullmatch(PROCRASTINATE[label], installed):
        raise RuntimeError(f"the {label} tree runs procrastinate {installed}")
    return journal


def child(role, label, out):
    journal = open_journal(role, label, out)
    if role == "deferrer":
        asyncio.run(defer_jobs(label, journal))
    else:
        asyncio.run(work_queue(label, journal, drain=role == "drain"))


# --- the driver ---------------------------------------------------------------


class Probe:
    def __init__(self, trees, out):
        import psycopg

        self.trees, self.out = trees, out
        self.processes, self.exit_codes, self.marks = {}, {}, {}
        self.db = psycopg.connect(
            host=os.environ["POSTGRES_HOST"],
            port=os.environ["POSTGRES_PORT"],
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
            dbname=os.environ["POSTGRES_DB"],
            autocommit=True,
        )

    def query(self, sql):
        return self.db.execute(sql).fetchall()

    def mark(self, name):
        [(now,)] = self.query("SELECT extract(epoch FROM clock_timestamp())::float8")
        self.marks[name] = now
        print(f"{time.strftime('%H:%M:%S')} {name}", flush=True)

    def schema(self):
        """The Alembic revisions, and whether jobs have a lock mode."""
        revisions = self.query("SELECT version_num FROM catalog.alembic_version")
        columns = self.query(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = 'catalog'"
            " AND table_name = 'procrastinate_jobs' AND column_name = 'lock_mode'"
        )
        return ", ".join(sorted(r for (r,) in revisions)), bool(columns)

    def command(self, label, *args):
        """Popen arguments that run a program of one tree inside that tree."""
        tree = self.trees[label]
        return {
            "args": [str(tree / ".venv/bin" / args[0]), *map(str, args[1:])],
            "cwd": tree,
            "env": {**os.environ, "PYTHONPATH": str(tree), "PYTHONUNBUFFERED": "1"},
            "stderr": subprocess.STDOUT,
        }

    def child_command(self, label, role):
        script = Path(__file__).resolve()
        return self.command(label, "python", script, role, label, self.out)

    def start(self, label, role):
        name = f"{label}-{role}"
        with open(self.out / f"{name}.log", "ab") as log:
            self.processes[name] = subprocess.Popen(
                **self.child_command(label, role), stdout=log
            )
        deadline = time.monotonic() + 90
        while not any(e["event"] == "ready" for e in self.journal(name)):
            self.check_alive()
            if time.monotonic() > deadline:
                raise ProbeFailure(f"{name} was not ready within 90 s")
            time.sleep(0.2)

    def check_alive(self):
        for name, process in self.processes.items():
            if name not in self.exit_codes and process.poll() is not None:
                raise ProbeFailure(f"{name} ended early, exit {process.returncode}")

    def hold(self, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.check_alive()
            time.sleep(0.5)

    def stop(self, *names):
        self.check_alive()
        for name in names:
            self.processes[name].send_signal(signal.SIGTERM)
        for name in names:
            try:
                self.exit_codes[name] = self.processes[name].wait(timeout=60)
            except subprocess.TimeoutExpired:
                raise ProbeFailure(f"{name} ignored SIGTERM for 60 s") from None

    def journal(self, name):
        path = self.out / f"{name}.jsonl"
        lines = path.read_text().splitlines(keepends=True) if path.exists() else []
        # A line still being written has no newline yet.
        return [json.loads(line) for line in lines if line.endswith("\n")]

    def migrate(self):
        with open(self.out / "alembic.log", "ab") as log:
            result = subprocess.run(
                **self.command("new", "alembic", "upgrade", "heads"),
                stdout=log,
                timeout=300,
            )
        if result.returncode:
            raise ProbeFailure(f"alembic upgrade heads exited {result.returncode}")

    def drain(self):
        # The workers keep deferring the periodic task, so it is not waited for.
        deadline = time.monotonic() + 90
        while True:
            self.check_alive()
            [(left,)] = self.query(
                "SELECT count(*) FROM catalog.procrastinate_jobs"
                " WHERE status IN ('todo', 'doing') AND task_name <> 'tick'"
            )
            if not left:
                return
            if time.monotonic() > deadline:
                raise ProbeFailure(f"{left} jobs still waiting 90 s after the stop")
            time.sleep(0.5)

    def run(self):
        revision, has_lock_mode = self.schema()
        print(f"schema before: {revision}")
        if revision != OLD_REVISION or has_lock_mode:
            raise ProbeFailure(f"the schema does not start at {OLD_REVISION}")
        if self.query("SELECT 1 FROM catalog.procrastinate_jobs LIMIT 1"):
            raise ProbeFailure("the queue is not empty at the start")

        self.start("old", "worker")
        self.start("old", "deferrer")
        self.mark(BEFORE)
        self.hold(10)
        self.mark(MIGRATION)
        self.migrate()
        # Taken after alembic exited, so everything later is after its commit.
        self.mark(OLD_ONLY)
        revision, has_lock_mode = self.schema()
        print(f"schema after: {revision}")
        if not has_lock_mode:
            raise ProbeFailure("the migration did not add lock_mode")
        self.hold(20)
        self.mark(TOGETHER)
        self.start("new", "worker")
        self.start("new", "deferrer")
        self.hold(20)
        self.mark("stop")
        self.stop("old-deferrer", "new-deferrer")
        self.drain()
        self.stop("old-worker", "new-worker")
        # A worker can defer one more tick just before it stops.
        with open(self.out / "new-drain.log", "ab") as log:
            self.exit_codes["new-drain"] = subprocess.run(
                **self.child_command("new", "drain"), stdout=log, timeout=90
            ).returncode

    def kill(self):
        for process in self.processes.values():
            if process.poll() is None:
                process.kill()
                process.wait()

    def process_failures(self):
        failures = [
            f"{name} exited {code}" for name, code in self.exit_codes.items() if code
        ]
        for name, process in self.processes.items():
            pids = {entry["pid"] for entry in self.journal(name)}
            if pids != {process.pid}:
                failures.append(f"{name} started as {process.pid}, wrote as {pids}")
        for log in sorted(self.out.glob("*.log")):
            text = log.read_text(errors="replace")
            bad = re.findall(
                r"^(?:(?:ERROR|CRITICAL) |Traceback|Exception ignored).*",
                text,
                re.MULTILINE,
            )
            if bad:
                failures.append(f"{log.name} has {len(bad)} errors, first: {bad[0]}")
            warnings = re.findall(r"^WARN.*", text, re.MULTILINE)
            if warnings:
                print(f"{log.name}: {len(warnings)} warnings, first: {warnings[0]}")
        return failures

    def snapshot(self):
        return {
            "marks": self.marks,
            "jobs": self.query(
                "SELECT id, task_name, status::text, lock_mode::text"
                " FROM catalog.procrastinate_jobs"
            ),
            "events": self.query(
                "SELECT job_id, type::text, extract(epoch FROM at)::float8"
                " FROM catalog.procrastinate_events ORDER BY id"
            ),
            "journals": {
                name: self.journal(name) for name in (*self.processes, "new-drain")
            },
        }


def evaluate(snapshot):
    """Count each kind of work per phase and return (table, failures).

    A job's defer and fetch times are the queue's own events, whose time is the
    start of the transaction that wrote them. The journals say which process
    deferred or ran the job.
    """
    marks, journals = snapshot["marks"], snapshot["journals"]
    failures = []

    def phase(at):
        started = [name for name in (*PHASES, "stop") if marks[name] <= at]
        return started[-1] if started else None

    jobs = {job_id: rest for job_id, *rest in snapshot["jobs"]}
    succeeded = {
        job_id for job_id, (_, status, _) in jobs.items() if status == "succeeded"
    }
    deferred_at, started_at = {}, collections.defaultdict(list)
    for job_id, kind, at in snapshot["events"]:
        if kind == "deferred":
            deferred_at[job_id] = at
        elif kind == "started":
            started_at[job_id].append(at)

    table = collections.defaultdict(collections.Counter)
    deferred_by = {}
    for label in ("old", "new"):
        for entry in journals[f"{label}-deferrer"]:
            if entry["event"] == "already enqueued":
                table[f"AlreadyEnqueued raised to {label}"][phase(entry["at"])] += 1
            elif entry["event"] == "deferred":
                for job_id in entry["ids"]:
                    deferred_by[job_id] = label
                    if job_id in succeeded:
                        row = f"{label} deferred, succeeded: {entry['kind']}"
                        table[row][phase(deferred_at[job_id])] += 1
    missing = sorted(set(deferred_by) - set(jobs))
    if missing:
        failures.append(f"{len(missing)} deferred jobs are not in the queue table")

    for job_id in succeeded:
        if jobs[job_id][0] == "tick":
            row = "periodic ticks deferred, succeeded"
            table[row][phase(deferred_at[job_id])] += 1

    runs = [
        entry | {"worker": name.split("-")[0], "process": name}
        for name, entries in journals.items()
        for entry in entries
        if entry["event"] == "run"
    ]
    for entry in runs:
        job_id, worker = entry["job_id"], entry["worker"]
        if entry["process"] == "new-drain":
            if entry["task"] != "tick":
                failures.append(f"job {job_id} was left for the final drain")
            continue
        if job_id not in succeeded:
            continue  # reported below
        at = phase(started_at[job_id][entry["attempt"]])
        table[f"{worker} fetched, succeeded"][at] += 1
        if entry["task"] == "fails_once" and entry["attempt"] == 0:
            table[f"{worker} sent to its retry, succeeded"][at] += 1
        other = {"old": "new", "new": "old"}[worker]
        if deferred_by.get(job_id) == other:
            table[f"{worker} fetched what {other} deferred"][at] += 1

    times_run = collections.Counter(entry["job_id"] for entry in runs)
    wrong = [
        job_id
        for job_id in succeeded
        if times_run[job_id] != (2 if jobs[job_id][0] == "fails_once" else 1)
    ]
    if wrong:
        failures.append(f"{len(wrong)} jobs ran too often or never: {wrong[:5]}")

    by_lock = collections.defaultdict(list)
    for entry in runs:
        if entry["lock"]:
            by_lock[entry["lock"]].append(entry)
    for lock, entries in by_lock.items():
        entries.sort(key=lambda entry: entry["start"])
        for first, second in itertools.pairwise(entries):
            if second["start"] < first["end"]:
                failures.append(
                    f"jobs {first['job_id']} and {second['job_id']} overlapped on {lock}"
                )
            if first["worker"] != second["worker"]:
                table["lock passed between old and new"][phase(second["start"])] += 1

    for status, count in collections.Counter(s for _, s, _ in jobs.values()).items():
        if status != "succeeded":
            failures.append(f"{count} jobs ended {status}")
    modes = collections.Counter(mode for *_, mode in jobs.values())
    if set(modes) != {"ordered"}:
        failures.append(f"lock modes are {dict(modes)}, not all ordered")

    # What must have happened, and where. Zero is a failure, never a pass.
    required = {
        "periodic ticks deferred, succeeded": PHASES,
        # Together, either deferrer can find the queueing lock always taken.
        "old deferred, succeeded: queueing lock": (BEFORE, MIGRATION, OLD_ONLY),
    }
    for label, phases in (("old", PHASES), ("new", (TOGETHER,))):
        for kind in ("single", "batch", "locked", "fails once"):
            required[f"{label} deferred, succeeded: {kind}"] = phases
        required[f"AlreadyEnqueued raised to {label}"] = phases
        required[f"{label} fetched, succeeded"] = phases
        required[f"{label} sent to its retry, succeeded"] = phases
    required["new fetched what old deferred"] = (TOGETHER,)
    required["old fetched what new deferred"] = (TOGETHER,)
    required["lock passed between old and new"] = (TOGETHER,)
    for row, phases in required.items():
        for name in phases:
            if not table[row][name]:
                failures.append(f"zero in phase '{name}': {row}")

    return {row: table[row] for row in required}, failures


def report(table, failures, marks):
    lines = [f"### Queue code through the migration: old is {OLD_TREE}", ""]
    if table:
        headings = [
            f"{name} ({marks[end] - marks[name]:.0f} s)"
            for name, end in zip(PHASES, (*PHASES[1:], "stop"))
        ]
        lines += [f"| | {' | '.join(headings)} |", "|---|" + "---:|" * len(PHASES)]
        for row, counts in table.items():
            lines.append(f"| {row} | {' | '.join(str(counts[p]) for p in PHASES)} |")
        lines.append("")
    lines += [f"ASSERTION FAILED: {failure}" for failure in failures]
    if not failures:
        lines.append("All assertions hold.")
    text = "\n".join(lines) + "\n"
    print(text, flush=True)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as summary:
            summary.write(text)


def print_tails(out):
    for log in sorted(out.glob("*.log")):
        tail = log.read_text(errors="replace").splitlines()[-60:]
        print(f"--- {log.name}, last lines", *tail, sep="\n")


def drive(old, new, out):
    out.mkdir(parents=True)
    probe = Probe({"old": old.resolve(), "new": new.resolve()}, out.resolve())
    table, failures = {}, []
    try:
        probe.run()
        table, failures = evaluate(probe.snapshot())
    except (ProbeFailure, subprocess.TimeoutExpired) as exc:
        failures = [str(exc)]
    finally:
        probe.kill()
    failures += probe.process_failures()
    report(table, failures, probe.marks)
    if failures:
        print_tails(out)
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="role", required=True)
    run = commands.add_parser("run")
    run.add_argument("--old", type=Path, required=True, help="the old tree's backend")
    run.add_argument("--new", type=Path, required=True, help="the new tree's backend")
    run.add_argument("--out", type=Path, required=True, help="a directory to create")
    for role in ("worker", "deferrer", "drain"):
        command = commands.add_parser(role)
        command.add_argument("label", choices=("old", "new"))
        command.add_argument("out", type=Path)
    args = parser.parse_args()
    if args.role == "run":
        drive(args.old, args.new, args.out)
    else:
        child(args.role, args.label, args.out)


if __name__ == "__main__":
    main()
