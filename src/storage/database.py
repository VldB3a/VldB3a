"""
Gestionnaire de base de données SQLite async via SQLAlchemy + aiosqlite.

Ce module expose :
  - Database : classe principale (connexion, création des tables)
  - get_db()  : context manager pour obtenir une session

Usage :
    db = Database(path="data/trading_bot.db")
    await db.init()

    async with db.session() as session:
        token = DetectedToken(mint="...", source="helius_ws", ...)
        session.add(token)
        await session.commit()
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncGenerator

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from src.monitoring.logger import get_logger
from src.storage.models import Base

log = get_logger(__name__)


class Database:
    """
    Connexion SQLite async avec gestion du cycle de vie.

    SQLAlchemy est configuré en mode async grâce au driver aiosqlite.
    Les tables sont créées automatiquement au premier appel de `init()`.

    Args:
        path:     Chemin du fichier .db (créé automatiquement si absent).
        echo_sql: Afficher les requêtes SQL dans les logs (debug uniquement).
    """

    def __init__(self, path: str = "data/trading_bot.db", echo_sql: bool = False) -> None:
        self._path = Path(path)
        self._echo = echo_sql
        self._engine: AsyncEngine | None = None
        self._session_factory: async_sessionmaker[AsyncSession] | None = None

    async def init(self) -> None:
        """
        Initialise la connexion et crée les tables si elles n'existent pas.

        Doit être appelée AVANT tout accès à la base.
        """
        # S'assurer que le répertoire existe
        self._path.parent.mkdir(parents=True, exist_ok=True)

        # URL SQLite async : sqlite+aiosqlite:///path/to/db.db
        db_url = f"sqlite+aiosqlite:///{self._path}"

        self._engine = create_async_engine(
            db_url,
            echo=self._echo,
            # SQLite ne supporte pas les connexions concurrentes en écriture,
            # mais notre usage est principalement séquentiel.
            connect_args={"check_same_thread": False},
        )

        self._session_factory = async_sessionmaker(
            bind=self._engine,
            class_=AsyncSession,
            expire_on_commit=False,  # évite des rechargements inutiles
        )

        # Créer toutes les tables déclarées dans models.py
        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        log.info("database_initialized", path=str(self._path))

    async def close(self) -> None:
        """Ferme toutes les connexions proprement."""
        if self._engine:
            await self._engine.dispose()
            log.info("database_closed")

    @asynccontextmanager
    async def session(self) -> AsyncGenerator[AsyncSession, None]:
        """
        Context manager retournant une session SQLAlchemy async.

        Commit automatique en sortie du bloc `async with`.
        Rollback automatique en cas d'exception.

        Usage :
            async with db.session() as s:
                s.add(my_object)
                # commit automatique ici
        """
        if self._session_factory is None:
            raise RuntimeError("Database non initialisée — appelez init() d'abord")

        async with self._session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise
