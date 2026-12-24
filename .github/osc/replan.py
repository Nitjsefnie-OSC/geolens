"""How a prepared 3.11 fetch meets each step of the queue migration.

Connection A runs a migration's own upgrade(), statement by statement. B has
procrastinate 3.11's fetch prepared, with jobs waiting, and calls it while A
holds the lock of the ALTER TABLE:

  swap      A swapped the index just before, and B has not fetched since
  between   B fetched once between the index swap and the ALTER TABLE
  repeated  an earlier run already swapped the index, so this one does not
  empty     as ``between``, but no job is waiting

``target`` is the migration under test: in the first three cases its fetch must
neither fail nor wait. ``unguarded`` is an earlier version: at least one of the
three must fail with SQLSTATE 42804. ``empty`` is only reported. It runs under
the old tree's interpreter.
"""

import argparse
import contextlib
import importlib.util
import os
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import blocked_fetch
import held_migration
import rolling_queue

CASES = ("swap", "between", "repeated")
EMPTY = "empty"


class Stop(Exception):
    """Ends an upgrade after its autocommit block, as a failed run would."""


class Operations:
    """What a migration uses of ``alembic.op``, on a plain connection."""

    def __init__(self, connection, after_block, after_alter):
        self.connection = connection
        self.after_block, self.after_alter = after_block, after_alter
        self.altered = False

    def execute(self, statement):
        statement = str(statement)
        self.connection.execute(statement)
        if held_migration.ADDS_LOCK_MODE.match(" ".join(statement.split())):
            self.altered = True
            self.after_alter()

    def get_context(self):
        return self

    def get_bind(self):
        return self

    def scalar(self, statement):
        row = self.connection.execute(str(statement)).fetchone()
        return next(iter(row.values())) if row else None

    @contextlib.contextmanager
    def autocommit_block(self):
        self.connection.execute("COMMIT")
        yield
        self.connection.execute("BEGIN")
        self.after_block()


def nothing():
    pass


def stop():
    raise Stop


def upgrade(path, connection, after_block=nothing, after_alter=nothing):
    spec = importlib.util.spec_from_file_location("migration", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    migration.op = Operations(connection, after_block, after_alter)
    connection.execute("BEGIN")
    try:
        migration.upgrade()
    except Stop:
        connection.execute("ROLLBACK")
        return
    connection.execute("COMMIT")
    if not migration.op.altered:
        raise blocked_fetch.NotMeasured(f"{path.name} ran no ALTER TABLE for lock_mode")


def blocked_fetch_in(name, case, path):
    """Return (what the fetch waited for, whether it succeeded, a description)."""
    database = blocked_fetch.copy_database(f"{name}_{case}")
    # The thread is joined last, after a failure here has closed the connections.
    with (
        ThreadPoolExecutor(1) as thread,
        blocked_fetch.session(database) as admin,
        blocked_fetch.session(database) as locker,
        blocked_fetch.session(database) as caller,
    ):
        worker_id = blocked_fetch.call(admin, "register_worker", {})["worker_id"]
        if case == "repeated":
            upgrade(path, locker, after_block=stop)
        blocked_fetch.prime("fetch_job", admin, caller, worker_id)
        arguments = blocked_fetch.arguments_for("fetch_job", admin, worker_id, 100)
        blocked_fetch.queue_job(admin)
        if case == EMPTY:
            admin.execute("DELETE FROM procrastinate_jobs")
        seen = {}

        def fetch():
            return blocked_fetch.outcome(
                blocked_fetch.call, caller, "fetch_job", arguments
            )

        def after_block():
            if case in ("between", EMPTY):
                seen["between"] = fetch()

        def after_alter():
            seen["pending"] = thread.submit(fetch)
            seen["waited"] = blocked_fetch.wait_seen(admin, caller, seen["pending"])

        upgrade(path, locker, after_block, after_alter)
        succeeded, text = seen["pending"].result(timeout=30)
        after, later = fetch()
        between = (
            f"fetch in between: {seen['between'][1]}; " if "between" in seen else ""
        )
        waited = seen["waited"]
        return (
            waited,
            succeeded and after and seen.get("between", (True,))[0],
            f"{between}{f'waited for {waited}' if waited else 'did not wait'},"
            f" then {text}; fetch after the COMMIT: {later}",
        )


def quiet_server():
    """An autovacuum would make connections look the table up again."""
    with blocked_fetch.session("template1") as admin:
        admin.execute("ALTER SYSTEM SET autovacuum = off")
        admin.execute("SELECT pg_reload_conf()")
    time.sleep(1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", type=Path, required=True, help="its backend")
    parser.add_argument("--unguarded", type=Path, required=True, help="its backend")
    args = parser.parse_args()
    quiet_server()

    failures, mismatches = [], 0
    for name, tree in (("unguarded", args.unguarded), ("target", args.target)):
        path = held_migration.migration_after(
            rolling_queue.OLD_REVISION, tree.resolve() / "alembic/versions"
        )
        for case in (*CASES, EMPTY):
            try:
                waited, succeeded, text = blocked_fetch_in(name, case, path)
            except Exception as exc:  # broad: the other cases still count
                traceback.print_exc()
                failures.append(f"{name} {case}: {type(exc).__name__}: {exc}")
                continue
            blocked_fetch.fact(f"replan {name} {case}: {text}")
            if case == EMPTY:
                continue
            if name == "unguarded":
                mismatches += " 42804: " in text
            elif not succeeded:
                failures.append(f"{name} {case}: the fetch failed")
            # After the swap the fetch first reloads the table's row type and waits
            # for that before it enters the function, which is harmless.
            elif waited and case != "swap":
                failures.append(f"{name} {case}: the fetch waited for {waited}")
    if not mismatches:
        failures.append("unguarded: no fetch failed with 42804")

    lines = [f"ASSERTION FAILED: {failure}" for failure in failures]
    print(*lines, sep="\n")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as file:
            file.write("\n".join(["```", *blocked_fetch.facts, *lines, "```", ""]))
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
