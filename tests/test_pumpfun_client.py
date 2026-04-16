"""
Tests unitaires pour src/scanner/pumpfun_client.py.

Utilise respx pour mocker les appels HTTP sans toucher le réseau.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import pytest
import respx
from httpx import Response

from src.scanner.pumpfun_client import (
    PUMPFUN_API_BASE,
    PumpFunClient,
    PumpFunToken,
    _parse_pumpfun_token,
)
from tests.fixtures.mock_rpc_responses import (
    FAKE_DEV_WALLET,
    FAKE_MINT,
    PUMPFUN_TOKEN_MIGRATED,
    PUMPFUN_TOKEN_RESPONSE,
)


NOW = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)


class TestParsePumpFunToken:
    """Tests de la fonction de parsing."""

    def test_parses_valid_token(self):
        token = _parse_pumpfun_token(PUMPFUN_TOKEN_RESPONSE, detected_at=NOW)
        assert token is not None
        assert token.mint == FAKE_MINT
        assert token.symbol == "FAKE"
        assert token.name == "Fake Token"
        assert token.creator == FAKE_DEV_WALLET
        assert token.complete is False
        assert token.raydium_pool is None

    def test_returns_none_for_invalid_mint(self):
        data = {**PUMPFUN_TOKEN_RESPONSE, "mint": "not_a_valid_pubkey"}
        result = _parse_pumpfun_token(data, detected_at=NOW)
        assert result is None

    def test_returns_none_for_empty_mint(self):
        data = {**PUMPFUN_TOKEN_RESPONSE, "mint": ""}
        result = _parse_pumpfun_token(data, detected_at=NOW)
        assert result is None

    def test_handles_null_numeric_fields(self):
        """Les champs numériques null ne doivent pas faire crasher le parsing."""
        data = {
            **PUMPFUN_TOKEN_RESPONSE,
            "market_cap": None,
            "usd_market_cap": None,
            "virtual_sol_reserves": None,
        }
        token = _parse_pumpfun_token(data, detected_at=NOW)
        assert token is not None
        assert token.market_cap == 0.0
        assert token.usd_market_cap == 0.0

    def test_sol_reserves_converted_from_lamports(self):
        """Les réserves SOL sont en lamports et doivent être converties."""
        data = {**PUMPFUN_TOKEN_RESPONSE, "virtual_sol_reserves": 85_000_000_000}  # 85 SOL
        token = _parse_pumpfun_token(data, detected_at=NOW)
        assert token is not None
        assert token.virtual_sol_reserves == pytest.approx(85.0)

    def test_token_age_calculation(self):
        """L'âge du token est calculé depuis created_timestamp."""
        # Créé 60 secondes avant NOW
        created_ms = int(NOW.timestamp() * 1000) - 60_000
        data = {**PUMPFUN_TOKEN_RESPONSE, "created_timestamp": created_ms}
        token = _parse_pumpfun_token(data, detected_at=NOW)
        assert token is not None
        assert token.age_seconds == pytest.approx(60.0, abs=1.0)


class TestPumpFunToken:
    """Tests sur les propriétés calculées de PumpFunToken."""

    def _make_token(self, **kwargs) -> PumpFunToken:
        data = {**PUMPFUN_TOKEN_RESPONSE, **kwargs}
        return _parse_pumpfun_token(data, detected_at=NOW)

    def test_is_not_migrated(self):
        token = self._make_token(complete=False)
        assert token.complete is False

    def test_is_migrated(self):
        token = _parse_pumpfun_token(PUMPFUN_TOKEN_MIGRATED, detected_at=NOW)
        assert token.complete is True
        assert token.raydium_pool is not None


class TestPumpFunClientPolling:
    """Tests du client avec mocking HTTP."""

    @pytest.mark.asyncio
    async def test_emits_new_tokens_on_poll(self):
        queue: asyncio.Queue[PumpFunToken] = asyncio.Queue()
        client = PumpFunClient(
            event_queue=queue,
            poll_interval=999,
            tokens_per_page=10,
        )

        with respx.mock(base_url=PUMPFUN_API_BASE) as mock:
            mock.get("/coins").mock(
                return_value=Response(200, json=[PUMPFUN_TOKEN_RESPONSE])
            )

            from src.utils.rpc_client import AsyncHTTPClient
            async with AsyncHTTPClient(base_url=PUMPFUN_API_BASE) as http:
                client._http = http
                await client._poll_once()

        assert not queue.empty()
        token = queue.get_nowait()
        assert token.mint == FAKE_MINT

    @pytest.mark.asyncio
    async def test_skips_migrated_tokens(self):
        """Les tokens déjà migrés vers Raydium ne sont pas émis par le poller."""
        queue: asyncio.Queue[PumpFunToken] = asyncio.Queue()
        client = PumpFunClient(event_queue=queue, poll_interval=999)

        with respx.mock(base_url=PUMPFUN_API_BASE) as mock:
            mock.get("/coins").mock(
                return_value=Response(200, json=[PUMPFUN_TOKEN_MIGRATED])
            )
            from src.utils.rpc_client import AsyncHTTPClient
            async with AsyncHTTPClient(base_url=PUMPFUN_API_BASE) as http:
                client._http = http
                await client._poll_once()

        assert queue.empty()

    @pytest.mark.asyncio
    async def test_deduplication_across_polls(self):
        """Le même mint ne doit pas être émis deux fois."""
        queue: asyncio.Queue[PumpFunToken] = asyncio.Queue()
        client = PumpFunClient(event_queue=queue, poll_interval=999)

        with respx.mock(base_url=PUMPFUN_API_BASE) as mock:
            mock.get("/coins").mock(
                return_value=Response(200, json=[PUMPFUN_TOKEN_RESPONSE])
            )
            from src.utils.rpc_client import AsyncHTTPClient
            async with AsyncHTTPClient(base_url=PUMPFUN_API_BASE) as http:
                client._http = http
                await client._poll_once()
                await client._poll_once()  # deuxième poll : même token

        # Doit n'avoir été émis qu'une fois
        assert queue.qsize() == 1

    @pytest.mark.asyncio
    async def test_handles_api_error_gracefully(self):
        """Une erreur API ne doit pas faire crasher le poller."""
        queue: asyncio.Queue[PumpFunToken] = asyncio.Queue()
        client = PumpFunClient(event_queue=queue, poll_interval=999)

        with respx.mock(base_url=PUMPFUN_API_BASE) as mock:
            mock.get("/coins").mock(return_value=Response(500, json={"error": "Server Error"}))
            from src.utils.rpc_client import AsyncHTTPClient
            async with AsyncHTTPClient(
                base_url=PUMPFUN_API_BASE,
                max_retries=1,  # limiter les retries dans les tests
            ) as http:
                client._http = http
                # Ne doit pas lever d'exception
                await client._poll_once()

        assert queue.empty()

    @pytest.mark.asyncio
    async def test_handles_unexpected_response_format(self):
        """Une réponse non-liste ne doit pas crasher le poller."""
        queue: asyncio.Queue[PumpFunToken] = asyncio.Queue()
        client = PumpFunClient(event_queue=queue, poll_interval=999)

        with respx.mock(base_url=PUMPFUN_API_BASE) as mock:
            mock.get("/coins").mock(
                return_value=Response(200, json={"error": "unexpected"})
            )
            from src.utils.rpc_client import AsyncHTTPClient
            async with AsyncHTTPClient(base_url=PUMPFUN_API_BASE) as http:
                client._http = http
                await client._poll_once()

        assert queue.empty()
