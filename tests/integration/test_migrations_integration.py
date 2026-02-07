import asyncpg
import pytest

from postgres_messaging.migrations import MigrationManager


@pytest.mark.asyncio
async def test_migration_manager_flow():
    # Connect to database using integration test settings
    db_params = {
        "host": "localhost",
        "port": 5434,
        "database": "testdb",
        "user": "testuser",
        "password": "testpass",
    }
    pool = await asyncpg.create_pool(**db_params)
    try:
        # Clean up existing schema for fresh test
        async with pool.acquire() as conn:
            await conn.execute("DROP SCHEMA IF EXISTS postgres_messaging CASCADE")

        manager = MigrationManager(pool)

        # Verify schema_info DOES NOT EXIST yet (it's created by the first migration)
        async with pool.acquire() as conn:
            exists = await conn.fetchval(
                """
                SELECT EXISTS (
                    SELECT FROM information_schema.tables
                    WHERE table_schema = 'postgres_messaging' AND table_name = 'schema_info'
                )
                """
            )
            assert exists is False

        # 2. Get available migrations
        available = manager.get_available_migrations()
        assert len(available) >= 1
        versions = [v for v, p in available]
        assert 1 in versions

        # 3. Run migrations
        await manager.run_migrations()

        # Verify applied versions
        applied = await manager.get_applied_versions()
        assert 1 in applied

        # Verify tables from migrations exist
        async with pool.acquire() as conn:
            # Table from 0001
            messages_exists = await conn.fetchval(
                """
                SELECT EXISTS (
                    SELECT FROM information_schema.tables
                    WHERE table_schema = 'postgres_messaging' AND table_name = 'messages'
                )
                """
            )
            assert messages_exists is True

        # 4. Run migrations again (idempotency check)
        await manager.run_migrations()
        applied_again = await manager.get_applied_versions()
        assert applied == applied_again

    finally:
        await pool.close()
