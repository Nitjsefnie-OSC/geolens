"""What procrastinate 3.11's calls do when the queue migration locks the jobs table.

A call that has started can wait inside its function for the lock ``ALTER TABLE
procrastinate_jobs ADD COLUMN lock_mode`` holds, and wake up to a table with one
more column than it began with. This measures what happens then:

  1. each of 3.11's queries, blocked on purpose, on a connection where it is
     prepared and on a fresh one
  2. a running 3.11 worker while the lock is held for two seconds
  3. how long the real migration holds the lock
  4. the same with the ALTER TABLE moved to the end of the migration
  5. whether taking the lock first inside the fetch function changes 1

It runs under the old tree's interpreter. The database POSTGRES_DB is at the old
schema and is only copied: a table that lost a column again is not the table it
was, so every measurement gets its own copy. Every answer is a pass. It exits
non-zero only when a measurement could not be taken.
"""

import argparse
import contextlib
import datetime
import os
import re
import subprocess
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
from pathlib import Path

import psycopg
import rolling_queue
from procrastinate import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

SOURCE = os.environ["POSTGRES_DB"]
QUEUE = "blocked"
HOLD = 2.0
TRIALS = 5
MIGRATIONS = 5

ADD_LOCK_MODE = (
    "CREATE TYPE catalog.procrastinate_lock_mode AS ENUM ('ordered', 'mutex')",
    "ALTER TABLE catalog.procrastinate_jobs ADD COLUMN lock_mode"
    " catalog.procrastinate_lock_mode DEFAULT 'ordered' NOT NULL",
)
FUNCTIONS = {
    "fetch_job": "procrastinate_fetch_job_v2",
    "defer_jobs": "procrastinate_defer_jobs_v1",
    "defer_periodic_job": "procrastinate_defer_periodic_job_v2",
    "finish_job": "procrastinate_finish_job_v1",
    "retry_job": "procrastinate_retry_job_v2",
    "update_heartbeat": "procrastinate_update_heartbeat_v1",
}


class NotMeasured(Exception):
    pass


facts, missing = [], []


def fact(text):
    text = " ".join(f"FACT {text}".split())
    facts.append(text)
    print(text, flush=True)


def measured(name, measure, *args, **kwargs):
    """Return the measurement, or None after noting that it could not be taken."""
    try:
        return measure(*args, **kwargs)
    except Exception as exc:  # broad: the other measurements still count
        traceback.print_exc()
        missing.append(f"NOT MEASURED {name}: {type(exc).__name__}: {exc}")
        print(missing[-1], flush=True)
        return None


# --- databases ----------------------------------------------------------------


@contextlib.contextmanager
def session(database):
    """An autocommit connection with the search_path the queue connector sets."""
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=database,
        options="-c search_path=catalog,public",
        autocommit=True,
        row_factory=dict_row,
    ) as connection:
        yield connection


def copy_database(name):
    with session("template1") as admin:
        admin.execute(f"CREATE DATABASE {name} TEMPLATE {SOURCE}")
        # A copy does not take the source's own settings along.
        admin.execute(f"ALTER DATABASE {name} SET search_path TO catalog, data, public")
    return name


def statuses(connection):
    rows = connection.execute(
        "SELECT status::text, count(*) FROM procrastinate_jobs GROUP BY 1 ORDER BY 1"
    ).fetchall()
    return ", ".join(f"{r['count']} {r['status']}" for r in rows) or "no jobs"


# --- 1 and 5: one blocked call ------------------------------------------------


def call(connection, name, arguments):
    """Run one of 3.11's own queries in a transaction, as its connector does."""
    with connection.transaction():
        return connection.execute(sql.queries[name], arguments).fetchone()


def outcome(function, *arguments):
    try:
        row = function(*arguments)
    except psycopg.Error as exc:
        parts = [f"{type(exc).__name__} {exc.sqlstate}: {exc.diag.message_primary}"]
        if exc.diag.message_detail:
            parts.append(f"DETAIL: {exc.diag.message_detail}")
        if exc.diag.context:
            parts.append(f"CONTEXT: {exc.diag.context.splitlines()[0]}")
        return False, " ".join(parts)
    if "status" in row:
        found = row["id"] is not None
        return True, f"job {row['id']} ({row['status']})" if found else "no job"
    return True, f"ok {list(row.values())}"


def queue_job(connection):
    job = (QUEUE, "probe", 0, None, None, Jsonb({}), None)
    return call(connection, "defer_jobs", {"jobs": [job]})["id"]


def arguments_for(name, admin, worker_id, number):
    """Put the queue in the state the call needs and return its arguments."""
    fetch = {"queues": [QUEUE], "worker_id": worker_id}
    if name == "fetch_job":
        # One for this call and one for the call after it.
        queue_job(admin)
        queue_job(admin)
        return fetch
    if name == "defer_jobs":
        return {"jobs": [(QUEUE, "probe", 0, None, None, Jsonb({}), None)]}
    if name == "defer_periodic_job":
        return {
            "queue": QUEUE,
            "lock": None,
            "queueing_lock": None,
            "task_name": "probe",
            "priority": 0,
            "periodic_id": "",
            "defer_timestamp": 1_700_000_000 + number,
            "args": Jsonb({}),
        }
    if name == "update_heartbeat":
        return {"worker_id": worker_id}
    job_id = queue_job(admin)
    call(admin, "fetch_job", fetch)
    if name == "finish_job":
        return {"job_id": job_id, "status": "succeeded", "delete_job": False}
    return {
        "job_id": job_id,
        "retry_at": datetime.datetime.now(datetime.UTC),
        "new_priority": None,
        "new_queue_name": None,
        "new_lock": None,
    }


def waiting_for(admin, pid):
    row = admin.execute(
        "SELECT l.mode, l.relation::regclass::text AS relation"
        " FROM pg_locks l JOIN pg_stat_activity a USING (pid)"
        " WHERE l.pid = %s AND NOT l.granted AND a.wait_event_type = 'Lock'",
        [pid],
    ).fetchone()
    return row and f"{row['mode']} on {row['relation']}"


def wait_seen(admin, caller, pending):
    """What a call in another thread waits for, or None if it does not."""
    waited, deadline = None, time.monotonic() + 5
    while not waited and not pending.done() and time.monotonic() < deadline:
        time.sleep(0.05)
        waited = waiting_for(admin, caller.info.backend_pid)
    if waited:
        time.sleep(0.3)
        if pending.done() or not waiting_for(admin, caller.info.backend_pid):
            return None
    return waited


def prime(name, admin, caller, worker_id):
    """Make the call often enough on one connection that it is prepared there."""
    for number in range(8):
        call(caller, name, arguments_for(name, admin, worker_id, number))
        admin.execute("DELETE FROM procrastinate_jobs")
    known = caller.execute(
        "SELECT count(*) FROM pg_prepared_statements WHERE strpos(statement, %s) > 0",
        [FUNCTIONS[name]],
    ).fetchone()
    if not known["count"]:
        raise NotMeasured(f"{name} was not prepared after 8 calls")


def lock_first(admin):
    """Make the fetch function take its table lock before anything else."""
    [definition] = (
        admin.execute(
            "SELECT pg_get_functiondef('procrastinate_fetch_job_v2'::regproc)"
        )
        .fetchone()
        .values()
    )
    lock = "\nBEGIN\n    LOCK TABLE procrastinate_jobs IN ROW EXCLUSIVE MODE;\n"
    patched = definition.replace("\nBEGIN\n", lock, 1)
    if patched == definition:
        raise NotMeasured("no BEGIN found in the fetch function")
    admin.execute(patched)


def blocked_call(name, *, prepared, change=None):
    """Return (succeeded, text) of one call that starts while the lock is held."""
    label = "prepared" if prepared else "fresh"
    database = copy_database(f"{name}_{label}{'_lock_first' if change else ''}")
    # The thread is joined last, after a failure here has closed the connections.
    with (
        ThreadPoolExecutor(1) as thread,
        session(database) as admin,
        session(database) as locker,
        session(database) as caller,
    ):
        if change:
            change(admin)
        worker_id = call(admin, "register_worker", {})["worker_id"]
        if prepared:
            prime(name, admin, caller, worker_id)
        arguments = arguments_for(name, admin, worker_id, 100)
        before = statuses(admin)

        locker.execute("BEGIN")
        for statement in ADD_LOCK_MODE:
            locker.execute(statement)
        pending = thread.submit(outcome, call, caller, name, arguments)
        waited = wait_seen(admin, caller, pending)
        locker.execute("COMMIT")
        succeeded, text = pending.result(timeout=30)
        if not waited and name == "fetch_job":
            raise NotMeasured(f"the {label} fetch did not wait for the lock: {text}")

        waited = f"waited for {waited}" if waited else "did not wait"
        text = f"{waited}, then {text}; jobs {before} -> {statuses(admin)}"
        if name == "fetch_job" or not succeeded:
            _, again = outcome(call, caller, name, arguments)
            text += f"; repeated: {again}; jobs now {statuses(admin)}"
        return succeeded, text


def blocked_calls():
    kinds = (("prepared", True), ("fresh", False))
    fetches = []
    for name in FUNCTIONS:
        parts = []
        for label, prepared in kinds:
            result = measured(
                f"1 {name} {label}", blocked_call, name, prepared=prepared
            )
            if result and name == "fetch_job":
                fetches.append(result[0])
                fact(f"1 fetch {label}: {result[1]}")
            elif result:
                parts.append(f"{label}: {result[1]}")
        if parts:
            fact(f"1 {name}: {' | '.join(parts)}")

    if all(fetches):
        fact("5 lock first: not run, because no measured fetch failed in 1")
        return
    for label, prepared in kinds:
        result = measured(
            f"5 fetch {label}",
            blocked_call,
            "fetch_job",
            prepared=prepared,
            change=lock_first,
        )
        if result:
            fact(f"5 lock first, fetch {label}: {result[1]}")


# --- 2: a running worker ------------------------------------------------------


def waiting_functions(admin):
    rows = admin.execute(
        "SELECT query FROM pg_stat_activity WHERE datname = current_database()"
        " AND wait_event_type = 'Lock'"
    ).fetchall()
    found = (re.search(r"procrastinate_\w+_v\d", row["query"]) for row in rows)
    return {match.group() for match in found if match}


def drained(admin, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        left = admin.execute(
            "SELECT count(*) FROM procrastinate_jobs"
            " WHERE status IN ('todo', 'doing') AND task_name <> 'tick'"
        ).fetchone()["count"]
        if not left:
            return "the queue drained"
        time.sleep(0.5)
    return f"the queue did NOT drain, {left} jobs left after {seconds} s"


def blocked_worker(number, old, out):
    """Return whether the worker's fetch was among the calls that waited."""
    database = copy_database(f"worker_{number}")
    out.mkdir(parents=True)
    os.environ["POSTGRES_DB"] = database  # for the processes started below
    probe = rolling_queue.Probe({"old": old}, out)
    try:
        with session(database) as admin, session(database) as locker:
            probe.start("old", "worker")
            probe.start("old", "deferrer")
            # The deferrer works in bursts, so meet it at a different point.
            time.sleep(4 + number * 0.1)
            probe.check_alive()
            log = out / "old-worker.log"
            seen = len(log.read_text())
            before = statuses(admin)

            locker.execute("BEGIN")
            for statement in ADD_LOCK_MODE:
                locker.execute(statement)
            waited, until = set(), time.monotonic() + HOLD
            while time.monotonic() < until:
                waited |= waiting_functions(admin)
                time.sleep(0.05)
            locker.execute("COMMIT")
            at_commit = statuses(admin)

            worker = probe.processes["old-worker"]
            try:
                worker.wait(timeout=8)
            except subprocess.TimeoutExpired:
                fate = "worker SURVIVED"
            else:
                fate = f"worker ENDED with exit code {worker.returncode}"
            deferrer = probe.processes["old-deferrer"]
            deferrer_fate = (
                "deferrer survived"
                if deferrer.poll() is None
                else f"deferrer ended with exit code {deferrer.returncode}"
            )
            fact(
                f"2 trial {number}: {fate}, {deferrer_fate}; waited for the lock:"
                f" {', '.join(sorted(waited)) or 'nothing'}; jobs before {before},"
                f" at commit {at_commit}, 8 s later or at the end {statuses(admin)}"
            )
            text = log.read_text()[seen:]
            errors = re.findall(
                r"^(?:ERROR .*|DETAIL: .*|(?:psycopg|procrastinate)[\w.]*: .*)",
                text,
                re.MULTILINE,
            )
            distinct = " / ".join(dict.fromkeys(errors)) or "no error"
            fact(f"2 trial {number} worker log: {distinct}")
            print(f"--- worker log from just before the lock, trial {number}")
            print("\n".join(text.splitlines()[:150]), flush=True)

            if deferrer.poll() is None:
                deferrer.terminate()
                deferrer.wait(timeout=60)
            probe.processes.pop("old-deferrer")
            restarted = worker.poll() is not None
            if restarted:
                probe.processes.pop("old-worker")
                probe.out = out / "restarted"
                probe.out.mkdir()
                probe.start("old", "worker")
            result = drained(admin, 60)
            probe.stop("old-worker")
            fact(
                f"2 trial {number} afterwards: {result} with the"
                f" {'restarted' if restarted else 'same'} worker, which stopped with"
                f" exit code {probe.exit_codes['old-worker']}; jobs {statuses(admin)}"
            )
            return FUNCTIONS["fetch_job"] in waited
    finally:
        probe.kill()
        probe.db.close()
        os.environ["POSTGRES_DB"] = SOURCE


def blocked_workers(old, out):
    blocked = [
        measured(f"2 trial {number}", blocked_worker, number, old, out / str(number))
        for number in range(1, TRIALS + 1)
    ]
    fact(
        f"2 summary: a fetch waited for the lock in {blocked.count(True)} of {TRIALS} trials"
    )
    if not any(blocked):
        raise NotMeasured("no trial had a fetch waiting for the lock")


# --- 3 and 4: how long the migration holds the lock ---------------------------

LOG_ENTRY = re.compile(
    r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}) UTC \[(\d+)\] (\S+) (\w+):  (.*(?:\n\t.*)*)",
    re.MULTILINE,
)
STATEMENT = re.compile(r"(?:statement|execute [^:]+): (.*)", re.DOTALL)


def lock_spans(log, database):
    """Yield (ms to COMMIT, ms to its end, statements) per run that adds the column.

    PostgreSQL logs a statement when it starts and, with log_duration, a line
    when it ends.
    """
    backends = {}
    for at, pid, name, level, message in LOG_ENTRY.findall(log):
        if name == database and level == "LOG":
            when = datetime.datetime.fromisoformat(at)
            backends.setdefault(pid, []).append((when, " ".join(message.split())))
    for entries in backends.values():
        start, issued, statements = None, None, []
        for when, message in entries:
            match = STATEMENT.match(message)
            offset = start and (when - start).total_seconds() * 1000
            if start is None:
                if match and "ADD COLUMN lock_mode" in match.group(1):
                    start = when
            elif issued is not None:
                if message.startswith("duration:"):
                    yield issued, offset, statements
                    break
            elif match:
                if match.group(1).upper().startswith("COMMIT"):
                    issued = offset
                else:
                    statements.append(f"+{offset:.0f} ms {match.group(1)[:70]}")


def time_migration(number, label, new):
    database = copy_database(f"migration_{number}")
    environment = {**os.environ, "POSTGRES_DB": database, "PYTHONPATH": str(new)}
    alembic = str(new / ".venv/bin/alembic")
    for _ in range(MIGRATIONS):
        for step in (("upgrade", "heads"), ("downgrade", rolling_queue.OLD_REVISION)):
            result = subprocess.run(
                [alembic, *step],
                cwd=new,
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                timeout=180,
                check=False,
            )
            if result.returncode:
                print(result.stdout)
                raise NotMeasured(f"alembic {step[0]} exited {result.returncode}")
    time.sleep(2)  # for the container's log to catch up
    spans = list(lock_spans(server_log(), database))
    if len(spans) != MIGRATIONS:
        raise NotMeasured(f"found {len(spans)} of {MIGRATIONS} upgrades in the log")
    issued = ", ".join(f"{span[0]:.0f}" for span in spans)
    ended = ", ".join(f"{span[1]:.0f}" for span in spans)
    fact(f"{number} {label}, ALTER TABLE start to COMMIT start, ms: {issued}")
    fact(f"{number} {label}, ALTER TABLE start to COMMIT end, ms: {ended}")
    fact(f"{number} {label}, statements between, first run: {'; '.join(spans[0][2])}")
    for run, span in enumerate(spans[1:], 2):
        print(f"run {run}: {'; '.join(span[2])}")


def server_log(since=None):
    """The container's log, all of it or from a Unix time on."""
    return subprocess.run(
        ["docker", "logs", *(["--since", since] if since else []), "test-postgres"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
        check=True,
    ).stdout


def log_statements(duration="on"):
    with session("template1") as admin:
        for setting, value in {
            "log_statement": "all",
            "log_duration": duration,
            "log_timezone": "UTC",
            "log_line_prefix": "%m [%p] %d ",
        }.items():
            admin.execute(f"ALTER SYSTEM SET {setting} = '{value}'")
        admin.execute("SELECT pg_reload_conf()")
    time.sleep(1)


def alter_last(text):
    """Move the migration's ALTER TABLE to the end of its upgrade()."""
    block = re.compile(
        r' {4}op\.execute\("""\n\s+ALTER TABLE catalog\.procrastinate_jobs\n'
        r'\s+ADD COLUMN lock_mode.*?"""\)\n',
        re.DOTALL,
    )
    rest, moved = block.subn("", text)
    end = "\n\n\ndef downgrade()"
    if moved != 1 or rest.count(end) != 1:
        raise NotMeasured("the migration does not have the expected ALTER TABLE")
    return rest.replace(end, f"\n{block.search(text).group().rstrip()}{end}")


def migration_file(new):
    found = [
        path
        for path in (new / "alembic/versions").glob("*.py")
        if "ADD COLUMN lock_mode" in path.read_text()
    ]
    if len(found) != 1:
        raise NotMeasured(f"{len(found)} migrations add lock_mode")
    return found[0]


def time_variant(new):
    path = migration_file(new)
    original = path.read_text()
    path.write_text(alter_last(original))
    try:
        time_migration(4, "ALTER TABLE last", new)
    finally:
        path.write_text(original)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--old", type=Path, required=True, help="the old tree's backend"
    )
    parser.add_argument(
        "--new", type=Path, required=True, help="the new tree's backend"
    )
    parser.add_argument("--out", type=Path, required=True, help="a directory to create")
    args = parser.parse_args()
    old, new, out = args.old.resolve(), args.new.resolve(), args.out.resolve()

    if version("procrastinate") != "3.11.0":
        sys.exit(f"needs procrastinate 3.11.0, not {version('procrastinate')}")
    with session("template1") as admin:
        fact(f"0 {admin.execute('SELECT version()').fetchone()['version']}")

    blocked_calls()
    measured("2", blocked_workers, old, out)
    measured("3 and 4 logging", log_statements)
    measured("3", time_migration, 3, "migration as written", new)
    measured("4", time_variant, new)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as summary:
            summary.write("\n".join(["```", *facts, *missing, "```", ""]))
    if missing:
        sys.exit(1)


if __name__ == "__main__":
    main()
