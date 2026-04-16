"""
Couche d'accès aux données (Repository Pattern).

Chaque classe encapsule les requêtes SQL pour une table donnée.
Le code métier (scanner, anti-rug engine, risk manager) n'écrit
JAMAIS de SQL directement — il passe par ces repositories.

Repositories disponibles :
  - TokenRepository   : detected_tokens
  - ReportRepository  : safety_reports
  - TradeRepository   : trades
  - PositionRepository: positions
  - BlacklistRepository: dev_blacklist
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.storage.models import (
    DetectedToken,
    DevBlacklist,
    Position,
    SafetyReport,
    ScannerEvent,
    Trade,
)


class TokenRepository:
    """Opérations CRUD sur la table detected_tokens."""

    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def upsert(self, token: DetectedToken) -> DetectedToken:
        """
        Insère un token ou l'ignore si le mint existe déjà.

        Returns:
            L'objet DetectedToken persisté (existant ou nouveau).
        """
        existing = await self.get_by_mint(token.mint)
        if existing:
            return existing
        self._s.add(token)
        await self._s.flush()
        return token

    async def get_by_mint(self, mint: str) -> DetectedToken | None:
        result = await self._s.execute(
            select(DetectedToken).where(DetectedToken.mint == mint)
        )
        return result.scalar_one_or_none()

    async def set_analysis_status(self, mint: str, status: str) -> None:
        await self._s.execute(
            update(DetectedToken)
            .where(DetectedToken.mint == mint)
            .values(analysis_status=status)
        )

    async def get_pending(self, limit: int = 50) -> list[DetectedToken]:
        result = await self._s.execute(
            select(DetectedToken)
            .where(DetectedToken.analysis_status == "pending")
            .order_by(DetectedToken.detected_at.asc())
            .limit(limit)
        )
        return list(result.scalars().all())


class ReportRepository:
    """Opérations CRUD sur la table safety_reports."""

    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def save(self, report: SafetyReport) -> SafetyReport:
        self._s.add(report)
        await self._s.flush()
        return report

    async def get_latest_for_mint(self, mint: str) -> SafetyReport | None:
        result = await self._s.execute(
            select(SafetyReport)
            .where(SafetyReport.mint == mint)
            .order_by(SafetyReport.analyzed_at.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()


class TradeRepository:
    """Opérations CRUD sur la table trades."""

    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def save(self, trade: Trade) -> Trade:
        self._s.add(trade)
        await self._s.flush()
        return trade

    async def get_trades_for_mint(self, mint: str) -> list[Trade]:
        result = await self._s.execute(
            select(Trade)
            .where(Trade.mint == mint)
            .order_by(Trade.executed_at.asc())
        )
        return list(result.scalars().all())

    async def get_recent_losses(self, mode: str, limit: int = 10) -> list[Trade]:
        """Retourne les derniers trades de vente avec PnL négatif (pour circuit breaker)."""
        # Simplifié : retourner les dernières ventes pour calcul PnL côté applicatif
        result = await self._s.execute(
            select(Trade)
            .where(Trade.trade_type == "sell", Trade.mode == mode)
            .order_by(Trade.executed_at.desc())
            .limit(limit)
        )
        return list(result.scalars().all())

    async def get_daily_trades(self, mode: str, date: datetime) -> list[Trade]:
        from sqlalchemy import func as sqlfunc
        result = await self._s.execute(
            select(Trade).where(
                Trade.mode == mode,
                sqlfunc.date(Trade.executed_at) == date.date(),
            )
        )
        return list(result.scalars().all())


class PositionRepository:
    """Opérations CRUD sur la table positions."""

    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def save(self, position: Position) -> Position:
        self._s.add(position)
        await self._s.flush()
        return position

    async def get_by_mint(self, mint: str) -> Position | None:
        result = await self._s.execute(
            select(Position).where(Position.mint == mint)
        )
        return result.scalar_one_or_none()

    async def get_all_open(self, mode: str) -> list[Position]:
        result = await self._s.execute(
            select(Position).where(Position.mode == mode)
        )
        return list(result.scalars().all())

    async def count_open(self, mode: str) -> int:
        result = await self._s.execute(
            select(Position).where(Position.mode == mode)
        )
        return len(result.scalars().all())

    async def delete(self, mint: str) -> None:
        pos = await self.get_by_mint(mint)
        if pos:
            await self._s.delete(pos)

    async def update_price(
        self,
        mint: str,
        current_price_usd: float,
        highest_price_usd: float,
    ) -> None:
        await self._s.execute(
            update(Position)
            .where(Position.mint == mint)
            .values(
                current_price_usd=current_price_usd,
                highest_price_usd=highest_price_usd,
                updated_at=datetime.utcnow(),
            )
        )


class BlacklistRepository:
    """Opérations CRUD sur la table dev_blacklist."""

    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def add(
        self,
        wallet: str,
        reason: str | None = None,
        rug_token_mint: str | None = None,
    ) -> DevBlacklist:
        entry = DevBlacklist(wallet=wallet, reason=reason, rug_token_mint=rug_token_mint)
        self._s.add(entry)
        await self._s.flush()
        return entry

    async def is_blacklisted(self, wallet: str) -> bool:
        result = await self._s.execute(
            select(DevBlacklist).where(DevBlacklist.wallet == wallet)
        )
        return result.scalar_one_or_none() is not None

    async def get_all(self) -> list[DevBlacklist]:
        result = await self._s.execute(select(DevBlacklist))
        return list(result.scalars().all())


class ScannerEventRepository:
    """Log des événements scanner."""

    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def log(
        self,
        source: str,
        event_type: str,
        mint: str | None = None,
        raw_data: dict[str, Any] | None = None,
        filtered_reason: str | None = None,
    ) -> None:
        import json
        event = ScannerEvent(
            source=source,
            event_type=event_type,
            mint=mint,
            raw_data_json=json.dumps(raw_data) if raw_data else None,
            filtered_reason=filtered_reason,
        )
        self._s.add(event)
        await self._s.flush()
