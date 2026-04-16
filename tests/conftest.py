"""
Fixtures pytest partagées entre tous les tests.
"""

from __future__ import annotations

import asyncio
from typing import AsyncGenerator

import pytest
import pytest_asyncio

from src.storage.database import Database


@pytest.fixture(scope="session")
def event_loop_policy():
    """Utiliser la policy asyncio par défaut."""
    return asyncio.DefaultEventLoopPolicy()


@pytest_asyncio.fixture
async def in_memory_db() -> AsyncGenerator[Database, None]:
    """
    Base de données SQLite en mémoire pour les tests.

    Chaque test reçoit une DB fraîche et isolée.
    """
    db = Database(path=":memory:", echo_sql=False)
    await db.init()
    yield db
    await db.close()
