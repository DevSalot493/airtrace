import os
from collections.abc import AsyncIterator

import pytest
from dotenv import load_dotenv
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

load_dotenv()


@pytest.fixture
async def conn() -> AsyncIterator[AsyncConnection]:
    """A connection inside a transaction that is always rolled back."""
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL not set")
    engine = create_async_engine(url)
    async with engine.connect() as connection:
        transaction = await connection.begin()
        try:
            yield connection
        finally:
            await transaction.rollback()
    await engine.dispose()
