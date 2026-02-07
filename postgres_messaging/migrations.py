import logging
from pathlib import Path

import asyncpg

logger = logging.getLogger(__name__)


class MigrationManager:
    """
    Manages database migrations for the library.
    """

    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool
        self._migrations_dir = Path(__file__).parent / "migrations"

    async def get_applied_versions(self) -> set[int]:
        """
        Get the set of already applied migration versions.
        """
        async with self._pool.acquire() as conn:
            rows = await conn.fetch("SELECT version FROM postgres_messaging.schema_info")
            return {row["version"] for row in rows}

    def get_available_migrations(self) -> list[tuple[int, Path]]:
        """
        Get list of available migration files sorted by version.
        """
        migrations = []
        if not self._migrations_dir.exists():
            return []

        for file in self._migrations_dir.glob("*.sql"):
            try:
                # Expected format: XXXX_name.sql
                version = int(file.name.split("_")[0])
                migrations.append((version, file))
            except (ValueError, IndexError):
                logger.warning(f"Skipping invalid migration file: {file.name}")

        return sorted(migrations)

    async def run_migrations(self) -> None:
        """
        Run all pending migrations.
        """
        try:
            applied = await self.get_applied_versions()
        except (asyncpg.UndefinedTableError, asyncpg.InvalidSchemaNameError):
            logger.info("Schema tracking table not found. Assuming fresh installation.")
            applied = set()

        available = self.get_available_migrations()

        for version, file_path in available:
            if version not in applied:
                logger.info(f"Applying migration {file_path.name}...")
                sql = file_path.read_text()

                async with self._pool.acquire() as conn, conn.transaction():
                    await conn.execute(sql)
                    await conn.execute(
                        "INSERT INTO postgres_messaging.schema_info (version) VALUES ($1)",
                        version,
                    )
                logger.info(f"Migration {file_path.name} applied successfully.")
            else:
                logger.debug(f"Migration {file_path.name} already applied.")
