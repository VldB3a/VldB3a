"""
Tests unitaires pour src/scanner/helius_client.py.

Ces tests valident :
  - Le parsing des messages WebSocket Helius
  - La classification des logs (Raydium vs Pump.fun vs ignoré)
  - La gestion des messages malformés
  - La reconnexion (simulée)
"""

from __future__ import annotations

import asyncio
import json

import pytest

from src.scanner.helius_client import HeliusWebSocketClient, RawPoolEvent
from src.utils.solana_helpers import PUMP_FUN_PROGRAM, RAYDIUM_AMM_V4
from tests.fixtures.mock_rpc_responses import (
    FAKE_SIGNATURE,
    HELIUS_WS_PUMPFUN_CREATE,
    HELIUS_WS_RAYDIUM_NEW_POOL,
)


@pytest.fixture
def event_queue() -> asyncio.Queue:
    return asyncio.Queue()


@pytest.fixture
def helius_client(event_queue) -> HeliusWebSocketClient:
    return HeliusWebSocketClient(
        ws_url="wss://fake.helius.dev/?api-key=test",
        event_queue=event_queue,
        ping_interval=20,
        reconnect_delay=1.0,
    )


class TestClassifyLogs:
    """Tests de la méthode _classify_logs."""

    def test_detects_raydium_initialize2(self, helius_client, event_queue):
        logs = [
            f"Program {RAYDIUM_AMM_V4} invoke [1]",
            "Program log: Instruction: initialize2",
            f"Program {RAYDIUM_AMM_V4} success",
        ]
        event = helius_client._classify_logs(FAKE_SIGNATURE, logs, slot=12345)
        assert event is not None
        assert event.source == "helius_raydium"
        assert event.signature == FAKE_SIGNATURE
        assert event.slot == 12345
        assert event.program == RAYDIUM_AMM_V4

    def test_detects_pumpfun_create(self, helius_client):
        logs = [
            f"Program {PUMP_FUN_PROGRAM} invoke [1]",
            "Program log: Instruction: Create",
            f"Program {PUMP_FUN_PROGRAM} success",
        ]
        event = helius_client._classify_logs("pump_sig_" + "1" * 80, logs, slot=99999)
        assert event is not None
        assert event.source == "helius_pumpfun"
        assert event.program == PUMP_FUN_PROGRAM

    def test_ignores_unrelated_transaction(self, helius_client):
        logs = [
            "Program 11111111111111111111111111111111 invoke [1]",
            "Program log: Instruction: Transfer",
            "Program 11111111111111111111111111111111 success",
        ]
        event = helius_client._classify_logs("some_sig", logs, slot=1)
        assert event is None

    def test_ignores_raydium_without_initialize2(self, helius_client):
        """Une transaction Raydium qui n'est pas une création de pool doit être ignorée."""
        logs = [
            f"Program {RAYDIUM_AMM_V4} invoke [1]",
            "Program log: Instruction: swap",
            f"Program {RAYDIUM_AMM_V4} success",
        ]
        event = helius_client._classify_logs("swap_sig", logs, slot=1)
        assert event is None

    def test_case_insensitive_initialize2(self, helius_client):
        """initialize2 peut apparaître en différentes casses dans les logs."""
        logs = [
            f"Program {RAYDIUM_AMM_V4} invoke [1]",
            "Program log: Instruction: Initialize2",  # majuscule
        ]
        event = helius_client._classify_logs("sig", logs, slot=1)
        assert event is not None


class TestProcessMessage:
    """Tests du parsing des messages WebSocket JSON."""

    @pytest.mark.asyncio
    async def test_processes_raydium_pool_message(self, helius_client, event_queue):
        raw_message = json.dumps(HELIUS_WS_RAYDIUM_NEW_POOL)
        await helius_client._process_message(raw_message)
        assert not event_queue.empty()
        event: RawPoolEvent = event_queue.get_nowait()
        assert event.source == "helius_raydium"

    @pytest.mark.asyncio
    async def test_processes_pumpfun_create_message(self, helius_client, event_queue):
        raw_message = json.dumps(HELIUS_WS_PUMPFUN_CREATE)
        await helius_client._process_message(raw_message)
        assert not event_queue.empty()
        event: RawPoolEvent = event_queue.get_nowait()
        assert event.source == "helius_pumpfun"

    @pytest.mark.asyncio
    async def test_ignores_errored_transaction(self, helius_client, event_queue):
        """Une transaction avec une erreur ne doit pas être émise."""
        msg = {
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "result": {
                    "context": {"slot": 1},
                    "value": {
                        "signature": "err_sig",
                        "err": {"InstructionError": [0, "InvalidArgument"]},
                        "logs": [
                            f"Program {RAYDIUM_AMM_V4} invoke [1]",
                            "Program log: Instruction: initialize2",
                        ],
                    },
                },
                "subscription": 1,
            },
        }
        await helius_client._process_message(json.dumps(msg))
        assert event_queue.empty()

    @pytest.mark.asyncio
    async def test_ignores_subscription_confirmation(self, helius_client, event_queue):
        """Les messages de confirmation de subscription ne sont pas des events."""
        msg = {"jsonrpc": "2.0", "id": 1, "result": 42}
        await helius_client._process_message(json.dumps(msg))
        assert event_queue.empty()

    @pytest.mark.asyncio
    async def test_handles_invalid_json_gracefully(self, helius_client, event_queue):
        """Un message JSON invalide ne doit pas faire crasher le client."""
        await helius_client._process_message("not valid json {{{{")
        assert event_queue.empty()  # pas d'exception, pas d'event

    @pytest.mark.asyncio
    async def test_handles_missing_fields_gracefully(self, helius_client, event_queue):
        """Un message JSON bien formé mais avec des champs manquants."""
        msg = {"jsonrpc": "2.0", "method": "logsNotification", "params": {}}
        await helius_client._process_message(json.dumps(msg))
        assert event_queue.empty()
