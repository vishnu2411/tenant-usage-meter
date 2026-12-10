"""Background rollup worker, run as an asyncio task in every app process.

Only one process across all workers and replicas is active at a time: the
leader holds a session-level Postgres advisory lock on its own dedicated
connection. If the leader's process or connection dies, Postgres releases
the lock and another process takes over within `standby_poll_s`.
"""

import asyncio
import logging
import time

import psycopg

from app.services.rollup import ensure_partitions, rollup_all

log = logging.getLogger("app.worker")

ROLLUP_LOCK_ID = 727_002  # fixed advisory-lock key for the rollup leader
PARTITION_CHECK_S = 3600.0


class RollupWorker:
    def __init__(
        self,
        database_url: str,
        interval_s: float = 1.0,
        batch_rows: int = 50_000,
        standby_poll_s: float = 5.0,
    ):
        self._url = database_url
        self._interval = interval_s
        self._batch = batch_rows
        self._standby_poll = standby_poll_s
        self._task: asyncio.Task | None = None
        self.is_leader = False
        self.last_run_rows = 0
        self.last_run_ms = 0.0

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="rollup-worker")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        while True:
            try:
                await self._lead_if_possible()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("rollup worker error; retrying")
            self.is_leader = False
            await asyncio.sleep(self._standby_poll)

    async def _lead_if_possible(self) -> None:
        async with await psycopg.AsyncConnection.connect(self._url, autocommit=True) as conn:
            cur = await conn.execute("SELECT pg_try_advisory_lock(%s)", (ROLLUP_LOCK_ID,))
            if not (await cur.fetchone())[0]:
                return  # another process leads; check again later
            self.is_leader = True
            log.info("rollup worker: this process is the leader")
            next_partition_check = 0.0
            while True:
                started = time.perf_counter()
                if started >= next_partition_check:
                    await ensure_partitions(conn)
                    next_partition_check = started + PARTITION_CHECK_S
                self.last_run_rows = await rollup_all(conn, self._batch)
                self.last_run_ms = (time.perf_counter() - started) * 1000
                await asyncio.sleep(max(0.0, self._interval - (time.perf_counter() - started)))
