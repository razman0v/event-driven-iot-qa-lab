"""Bounded observation of direct and queued PostgreSQL lock waiters."""
import asyncio
from time import monotonic

import pytest


async def wait_for_lock_waiters(conn, blocker_pid, count, *, failure_code):
    """Confirm actual lock overlap, rather than inferring it from task start times."""
    deadline = monotonic() + 1
    while monotonic() < deadline:
        # The lock-owning transaction spans every poll. Refresh its activity snapshot
        # so API connections opened after the first poll become visible as well.
        await conn.execute("SELECT pg_stat_clear_snapshot()")
        waiting = await conn.fetchval(
            """WITH RECURSIVE waiting(pid) AS (
                SELECT pid FROM pg_stat_activity
                WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))
                UNION
                SELECT a.pid FROM pg_stat_activity a JOIN waiting w
                ON w.pid=ANY(pg_blocking_pids(a.pid))
                WHERE a.datname=current_database()
            ) SELECT count(*) FROM waiting""", blocker_pid,
        )
        if waiting >= count:
            return
        await asyncio.sleep(0.01)
    pytest.fail(failure_code)


