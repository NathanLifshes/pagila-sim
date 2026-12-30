"""PostgreSQL async connection pools with isolated worker and telemetry sessions."""

from __future__ import annotations

from typing import Any


def _with_application_name(dsn: str, application_name: str) -> str:
    from psycopg.conninfo import make_conninfo

    return make_conninfo(dsn, application_name=application_name)


class DatabasePools:
    """Manages separate connection pools for OLTP workers, catalog ETL, and DBA telemetry."""

    def __init__(self, database_url: str, max_workers: int = 64) -> None:
        self.database_url = database_url
        self.max_workers = max(1, max_workers)
        self.worker_pool: Any = None
        self.telemetry_pool: Any = None
        self.catalog_pool: Any = None
        self._opened = False

    def _ensure_pools_created(self) -> None:
        if (
            self.worker_pool is not None
            and self.telemetry_pool is not None
            and self.catalog_pool is not None
        ):
            return
        from psycopg_pool import AsyncConnectionPool

        if self.worker_pool is None:
            self.worker_pool = AsyncConnectionPool(
                conninfo=_with_application_name(self.database_url, "pagila-sim:worker"),
                min_size=1,
                max_size=self.max_workers,
                timeout=15.0,
                open=False,
            )
        if self.telemetry_pool is None:
            self.telemetry_pool = AsyncConnectionPool(
                conninfo=_with_application_name(self.database_url, "pagila-sim:telemetry"),
                min_size=1,
                max_size=4,
                timeout=15.0,
                open=False,
            )
        if self.catalog_pool is None:
            self.catalog_pool = AsyncConnectionPool(
                conninfo=_with_application_name(self.database_url, "pagila-sim:catalog"),
                min_size=1,
                max_size=16,
                timeout=15.0,
                open=False,
            )

    async def open(self) -> None:
        if self._opened:
            return
        self._ensure_pools_created()
        await self.telemetry_pool.open(wait=True)
        await self.worker_pool.open(wait=True)
        await self.catalog_pool.open(wait=True)
        self._opened = True

    async def close(self) -> None:
        if not self._opened:
            return
        if self.worker_pool is not None:
            await self.worker_pool.close()
        if self.catalog_pool is not None:
            await self.catalog_pool.close()
        if self.telemetry_pool is not None:
            await self.telemetry_pool.close()
        self._opened = False

    async def check_connection(self) -> dict[str, str]:
        """Verify connectivity and return PostgreSQL server metadata."""
        async with self.telemetry_pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    SELECT
                        current_database(),
                        current_user,
                        current_setting('server_version')
                    """
                )
                row = await cur.fetchone()
                return {
                    "database": row[0],
                    "user": row[1],
                    "server_version": row[2],
                }
