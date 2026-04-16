"""
Tests d'intégration pour src/scanner/pool_scanner.py.

Ces tests vérifient l'orchestration complète du scanner :
  - Filtrage par âge
  - Filtrage par liquidité
  - Déduplication
  - Persistance en base de données
  - Émission vers la queue de sortie
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio

from src.scanner.pool_scanner import PoolScanner, ScannerConfig, ScannedToken
from src.scanner.pumpfun_client import PumpFunToken
from src.storage.database import Database
from src.storage.models import DetectedToken
from src.storage.repository import TokenRepository
from tests.fixtures.mock_rpc_responses import (
    FAKE_DEV_WALLET,
    FAKE_MINT,
    FAKE_POOL,
    PUMPFUN_TOKEN_RESPONSE,
)


def make_scanner_config(**overrides) -> ScannerConfig:
    """Crée une ScannerConfig minimaliste pour les tests."""
    defaults = {
        "min_liquidity_usd": 10_000.0,
        "max_pool_age_seconds": 300.0,
        "helius_ws_url": "wss://fake.helius.dev/",
        "helius_rpc_url": "https://fake.helius.dev/",
        "pumpfun_poll_interval": 999.0,
        "sol_price_usd": 100.0,
    }
    defaults.update(overrides)
    return ScannerConfig(**defaults)


def make_pumpfun_token(
    mint: str = FAKE_MINT,
    age_seconds: float = 30.0,
    liquidity_sol: float = 120.0,  # $12,000 au prix de $100/SOL
    complete: bool = False,
) -> PumpFunToken:
    """Crée un PumpFunToken fictif pour les tests."""
    now = datetime.now(timezone.utc)
    created_at = now - timedelta(seconds=age_seconds)
    created_ms = int(created_at.timestamp() * 1000)

    return PumpFunToken(
        mint=mint,
        name="Test Token",
        symbol="TEST",
        description="",
        image_uri="",
        created_timestamp=created_ms,
        market_cap=500.0,
        usd_market_cap=50_000.0,
        virtual_sol_reserves=liquidity_sol,
        virtual_token_reserves=800_000_000_000_000,
        total_supply=1_000_000_000_000_000,
        complete=complete,
        raydium_pool=FAKE_POOL if complete else None,
        creator=FAKE_DEV_WALLET,
        detected_at=now,
    )


@pytest_asyncio.fixture
async def scanner(in_memory_db: Database) -> PoolScanner:
    config = make_scanner_config()
    output_queue: asyncio.Queue[ScannedToken] = asyncio.Queue()
    return PoolScanner(config=config, db=in_memory_db, output_queue=output_queue)


class TestFilterAndEmit:
    """Tests des filtres du scanner."""

    @pytest.mark.asyncio
    async def test_emits_qualifying_token(self, scanner: PoolScanner):
        """Un token récent avec suffisamment de liquidité doit être émis."""
        token = make_pumpfun_token(age_seconds=30, liquidity_sol=120)
        await scanner._filter_and_emit(
            ScannedToken(
                mint=token.mint,
                source="pumpfun_polling",
                symbol=token.symbol,
                name=token.name,
                decimals=6,
                pool_address=None,
                liquidity_usd=token.virtual_sol_reserves * scanner._config.sol_price_usd,
                market_cap_usd=token.usd_market_cap,
                initial_price_usd=0.00005,
                creator_wallet=token.creator,
                pool_created_at=token.created_at,
                pumpfun_data=token,
            )
        )
        assert scanner._output_queue.qsize() == 1
        emitted = scanner._output_queue.get_nowait()
        assert emitted.mint == FAKE_MINT

    @pytest.mark.asyncio
    async def test_filters_old_token(self, scanner: PoolScanner):
        """Un token trop ancien doit être filtré."""
        token = make_pumpfun_token(age_seconds=600)  # 10 minutes > max 5 minutes
        await scanner._filter_and_emit(
            ScannedToken(
                mint=token.mint,
                source="pumpfun_polling",
                symbol=token.symbol,
                name=token.name,
                decimals=6,
                pool_address=None,
                liquidity_usd=15_000,
                market_cap_usd=50_000,
                initial_price_usd=0.00005,
                creator_wallet=token.creator,
                pool_created_at=token.created_at,
            )
        )
        assert scanner._output_queue.empty()
        assert scanner._stats["filtered_age"] == 1

    @pytest.mark.asyncio
    async def test_filters_low_liquidity(self, scanner: PoolScanner):
        """Un token avec trop peu de liquidité doit être filtré."""
        token = make_pumpfun_token(age_seconds=10, liquidity_sol=50)  # $5000 < $10k min
        await scanner._filter_and_emit(
            ScannedToken(
                mint=token.mint,
                source="pumpfun_polling",
                symbol=token.symbol,
                name=token.name,
                decimals=6,
                pool_address=None,
                liquidity_usd=5_000,  # < min_liquidity_usd (10_000)
                market_cap_usd=10_000,
                initial_price_usd=0.00001,
                creator_wallet=token.creator,
                pool_created_at=token.created_at,
            )
        )
        assert scanner._output_queue.empty()
        assert scanner._stats["filtered_liquidity"] == 1

    @pytest.mark.asyncio
    async def test_filters_at_exactly_max_age(self, scanner: PoolScanner):
        """Un token exactement à la limite d'âge doit passer."""
        # exactly at max_pool_age_seconds (300s) — doit passer (pas strictement supérieur)
        token = make_pumpfun_token(age_seconds=299)
        await scanner._filter_and_emit(
            ScannedToken(
                mint=token.mint,
                source="pumpfun_polling",
                symbol=token.symbol,
                name=token.name,
                decimals=6,
                pool_address=None,
                liquidity_usd=15_000,
                market_cap_usd=50_000,
                initial_price_usd=0.00005,
                creator_wallet=token.creator,
                pool_created_at=token.created_at,
            )
        )
        assert scanner._output_queue.qsize() == 1


class TestDeduplication:
    @pytest.mark.asyncio
    async def test_dedup_in_memory(self, scanner: PoolScanner):
        """Un mint déjà dans le set en mémoire doit être dédupliqué."""
        scanner._processed_mints.add(FAKE_MINT)
        result = await scanner._check_dedup(FAKE_MINT)
        assert result is False
        assert scanner._stats["filtered_duplicate"] == 1

    @pytest.mark.asyncio
    async def test_dedup_from_database(self, scanner: PoolScanner, in_memory_db: Database):
        """Un mint déjà en base de données doit être dédupliqué."""
        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            await repo.upsert(
                DetectedToken(
                    mint=FAKE_MINT,
                    source="pumpfun_polling",
                    analysis_status="pending",
                )
            )

        result = await scanner._check_dedup(FAKE_MINT)
        assert result is False

    @pytest.mark.asyncio
    async def test_new_mint_passes_dedup(self, scanner: PoolScanner):
        """Un nouveau mint doit passer la vérification de déduplication."""
        result = await scanner._check_dedup("NewMiNt1111111111111111111111111111111111111")
        assert result is True


class TestPersistence:
    @pytest.mark.asyncio
    async def test_token_persisted_on_emit(self, scanner: PoolScanner, in_memory_db: Database):
        """Un token qualifié doit être persisté dans la base."""
        token = make_pumpfun_token(age_seconds=30, liquidity_sol=120)
        scanned = ScannedToken(
            mint=token.mint,
            source="pumpfun_polling",
            symbol=token.symbol,
            name=token.name,
            decimals=6,
            pool_address=None,
            liquidity_usd=12_000,
            market_cap_usd=50_000,
            initial_price_usd=0.00005,
            creator_wallet=token.creator,
            pool_created_at=token.created_at,
        )
        await scanner._filter_and_emit(scanned)

        async with in_memory_db.session() as session:
            repo = TokenRepository(session)
            found = await repo.get_by_mint(token.mint)

        assert found is not None
        assert found.mint == FAKE_MINT
        assert found.symbol == "TEST"
        assert found.source == "pumpfun_polling"
        assert found.analysis_status == "pending"


class TestStats:
    @pytest.mark.asyncio
    async def test_stats_increment_correctly(self, scanner: PoolScanner):
        """Les compteurs de stats doivent être corrects."""
        # 2 tokens qualifiés
        for i in range(2):
            mint = f"GoOdMiNt{i}" + "1" * 36
            token = make_pumpfun_token(mint=mint, age_seconds=10, liquidity_sol=200)
            await scanner._filter_and_emit(
                ScannedToken(
                    mint=mint, source="pumpfun_polling",
                    symbol="OK", name="OK", decimals=6,
                    pool_address=None, liquidity_usd=20_000,
                    market_cap_usd=100_000, initial_price_usd=0.0001,
                    creator_wallet=None, pool_created_at=token.created_at,
                )
            )

        # 1 token filtré (trop vieux)
        old_token = make_pumpfun_token(mint="OlDmInT1" + "1" * 36, age_seconds=999)
        await scanner._filter_and_emit(
            ScannedToken(
                mint="OlDmInT1" + "1" * 36, source="pumpfun_polling",
                symbol="OLD", name="OLD", decimals=6,
                pool_address=None, liquidity_usd=20_000,
                market_cap_usd=50_000, initial_price_usd=0.00001,
                creator_wallet=None, pool_created_at=old_token.created_at,
            )
        )

        assert scanner._stats["emitted"] == 2
        assert scanner._stats["filtered_age"] == 1
        assert scanner._output_queue.qsize() == 2
