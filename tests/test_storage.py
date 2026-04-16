"""
Tests d'intégration pour src/storage/ (database + repository).
"""

from __future__ import annotations

import pytest
import pytest_asyncio

from src.storage.database import Database
from src.storage.models import DetectedToken, DevBlacklist, Position, SafetyReport, Trade
from src.storage.repository import (
    BlacklistRepository,
    PositionRepository,
    ReportRepository,
    TokenRepository,
    TradeRepository,
)
from tests.fixtures.mock_rpc_responses import FAKE_DEV_WALLET, FAKE_MINT, FAKE_POOL


class TestTokenRepository:
    @pytest.mark.asyncio
    async def test_upsert_new_token(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            token = DetectedToken(
                mint=FAKE_MINT,
                source="pumpfun_polling",
                symbol="FAKE",
                analysis_status="pending",
            )
            result = await repo.upsert(token)
        assert result.mint == FAKE_MINT

    @pytest.mark.asyncio
    async def test_upsert_returns_existing_on_duplicate(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            t1 = DetectedToken(mint=FAKE_MINT, source="helius_ws", analysis_status="pending")
            await repo.upsert(t1)

        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            t2 = DetectedToken(mint=FAKE_MINT, source="pumpfun_polling", analysis_status="scored")
            existing = await repo.upsert(t2)
            # Doit retourner l'existant (source originale préservée)
            assert existing.source == "helius_ws"

    @pytest.mark.asyncio
    async def test_get_by_mint_returns_none_if_missing(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            result = await repo.get_by_mint("NonExistentMint1111111111111111111111111111")
        assert result is None

    @pytest.mark.asyncio
    async def test_set_analysis_status(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            await repo.upsert(DetectedToken(
                mint=FAKE_MINT, source="test", analysis_status="pending"
            ))

        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            await repo.set_analysis_status(FAKE_MINT, "scored")

        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            token = await repo.get_by_mint(FAKE_MINT)
            assert token.analysis_status == "scored"

    @pytest.mark.asyncio
    async def test_get_pending_returns_only_pending(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            await repo.upsert(DetectedToken(mint=FAKE_MINT, source="test", analysis_status="pending"))
            await repo.upsert(DetectedToken(
                mint="ScoReD1111111111111111111111111111111111111",
                source="test",
                analysis_status="scored",
            ))

        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            pending = await repo.get_pending()
            assert len(pending) == 1
            assert pending[0].mint == FAKE_MINT


class TestBlacklistRepository:
    @pytest.mark.asyncio
    async def test_add_and_check(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = BlacklistRepository(session)
            await repo.add(
                wallet=FAKE_DEV_WALLET,
                reason="Rug pull on FAKE token",
                rug_token_mint=FAKE_MINT,
            )

        async with in_memory_db.session() as session:
            repo = BlacklistRepository(session)
            assert await repo.is_blacklisted(FAKE_DEV_WALLET) is True

    @pytest.mark.asyncio
    async def test_non_blacklisted_wallet(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = BlacklistRepository(session)
            assert await repo.is_blacklisted("ClEaNWaLLeT111111111111111111111111111111") is False

    @pytest.mark.asyncio
    async def test_get_all(self, in_memory_db: Database):
        wallets = [f"WaLLeT{i}" + "1" * 37 for i in range(3)]
        async with in_memory_db.session() as session:
            repo = BlacklistRepository(session)
            for w in wallets:
                await repo.add(wallet=w, reason="test")

        async with in_memory_db.session() as session:
            repo = BlacklistRepository(session)
            all_entries = await repo.get_all()
            assert len(all_entries) == 3


class TestPositionRepository:
    @pytest.mark.asyncio
    async def test_save_and_retrieve(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = PositionRepository(session)
            pos = Position(
                mint=FAKE_MINT,
                mode="paper",
                entry_price_usd=0.00001,
                entry_sol=0.3,
                token_amount=1_000_000,
                stop_loss_price_usd=0.000007,
                highest_price_usd=0.00001,
            )
            await repo.save(pos)

        async with in_memory_db.session() as session:
            repo = PositionRepository(session)
            found = await repo.get_by_mint(FAKE_MINT)
            assert found is not None
            assert found.entry_price_usd == pytest.approx(0.00001)
            assert found.mode == "paper"

    @pytest.mark.asyncio
    async def test_count_open(self, in_memory_db: Database):
        mints = [f"PoSiTiOn{i}" + "1" * 35 for i in range(3)]
        async with in_memory_db.session() as session:
            repo = PositionRepository(session)
            for mint in mints:
                await repo.save(Position(
                    mint=mint, mode="paper",
                    entry_price_usd=0.00001, entry_sol=0.3,
                    token_amount=1_000_000,
                    stop_loss_price_usd=0.000007,
                    highest_price_usd=0.00001,
                ))

        async with in_memory_db.session() as session:
            repo = PositionRepository(session)
            count = await repo.count_open(mode="paper")
            assert count == 3

    @pytest.mark.asyncio
    async def test_delete_position(self, in_memory_db: Database):
        async with in_memory_db.session() as session:
            repo = PositionRepository(session)
            await repo.save(Position(
                mint=FAKE_MINT, mode="paper",
                entry_price_usd=0.00001, entry_sol=0.3,
                token_amount=1_000_000,
                stop_loss_price_usd=0.000007,
                highest_price_usd=0.00001,
            ))

        async with in_memory_db.session() as session:
            repo = PositionRepository(session)
            await repo.delete(FAKE_MINT)

        async with in_memory_db.session() as session:
            repo = PositionRepository(session)
            found = await repo.get_by_mint(FAKE_MINT)
            assert found is None
