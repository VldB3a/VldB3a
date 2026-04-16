"""
Client WebSocket Helius pour la détection de nouveaux pools en temps réel.

Stratégie :
  On s'abonne aux logs du programme Raydium AMM v4. Quand une transaction
  contient l'instruction "initialize2" (création d'une nouvelle pool), on
  extrait le mint du token et on notifie le scanner.

  Pour Pump.fun, on surveille le programme pump.fun et on détecte les
  instructions "create" (création d'un nouveau token).

Reconnexion automatique :
  En cas de déconnexion, le client attend ws_reconnect_delay secondes
  puis se reconnecte. Le nombre de reconnexions est illimité par défaut
  (ws_max_reconnects = 0 dans config.yaml).

Format des messages Helius logsSubscribe :
  {
    "jsonrpc": "2.0",
    "method": "logsNotification",
    "params": {
      "result": {
        "context": {"slot": 12345},
        "value": {
          "signature": "...",
          "err": null,
          "logs": ["Program ... invoke [1]", ...]
        }
      },
      "subscription": 123
    }
  }
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException

from src.monitoring.logger import get_logger
from src.utils.solana_helpers import PUMP_FUN_PROGRAM, RAYDIUM_AMM_V4, short_address

log = get_logger(__name__)


@dataclass
class RawPoolEvent:
    """
    Événement brut de création de pool détecté via WebSocket.

    Contient les informations minimales extraites des logs de transaction.
    L'enrichissement (mint metadata, liquidité) est effectué par le scanner.
    """

    source: str                      # "helius_raydium" | "helius_pumpfun"
    signature: str                   # Signature de la transaction
    program: str                     # Adresse du programme (Raydium / Pump.fun)
    logs: list[str]                  # Logs bruts de la transaction
    slot: int                        # Slot Solana
    detected_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    # Extrait des logs si possible dès la réception
    token_mint: str | None = None
    pool_address: str | None = None
    raw_data: dict[str, Any] = field(default_factory=dict)


class HeliusWebSocketClient:
    """
    Client WebSocket Helius avec reconnexion automatique.

    Émet des RawPoolEvent via un asyncio.Queue partagé avec le scanner.

    Args:
        ws_url:           URL WebSocket Helius (avec api-key).
        event_queue:      Queue vers laquelle pousser les événements détectés.
        programs:         Liste des programmes à surveiller.
        ping_interval:    Intervalle de ping WebSocket (secondes).
        reconnect_delay:  Délai avant reconnexion (secondes).
        max_reconnects:   0 = illimité.
    """

    def __init__(
        self,
        ws_url: str,
        event_queue: asyncio.Queue[RawPoolEvent],
        programs: list[str] | None = None,
        ping_interval: int = 20,
        reconnect_delay: float = 5.0,
        max_reconnects: int = 0,
    ) -> None:
        self._ws_url = ws_url
        self._queue = event_queue
        self._programs = programs or [RAYDIUM_AMM_V4, PUMP_FUN_PROGRAM]
        self._ping_interval = ping_interval
        self._reconnect_delay = reconnect_delay
        self._max_reconnects = max_reconnects

        self._running = False
        self._reconnect_count = 0
        self._subscription_ids: dict[str, int] = {}  # program → subscription_id

    async def start(self) -> None:
        """
        Démarre la boucle principale de connexion WebSocket.

        Cette coroutine tourne indéfiniment jusqu'à ce que stop() soit appelé.
        """
        self._running = True
        log.info("helius_ws_starting", programs=self._programs)

        while self._running:
            try:
                await self._connect_and_listen()
            except asyncio.CancelledError:
                log.info("helius_ws_cancelled")
                break
            except Exception as exc:
                if not self._running:
                    break

                self._reconnect_count += 1

                if self._max_reconnects > 0 and self._reconnect_count > self._max_reconnects:
                    log.error(
                        "helius_ws_max_reconnects_reached",
                        max=self._max_reconnects,
                    )
                    break

                log.warning(
                    "helius_ws_disconnected",
                    error=str(exc),
                    reconnect_in=self._reconnect_delay,
                    attempt=self._reconnect_count,
                )
                await asyncio.sleep(self._reconnect_delay)

    async def stop(self) -> None:
        """Arrête proprement la boucle de connexion."""
        self._running = False
        log.info("helius_ws_stopping")

    async def _connect_and_listen(self) -> None:
        """
        Établit la connexion WebSocket et écoute les messages.

        Lève une exception à la déconnexion pour déclencher la reconnexion.
        """
        async with websockets.connect(
            self._ws_url,
            ping_interval=self._ping_interval,
            ping_timeout=self._ping_interval * 2,
            max_size=10 * 1024 * 1024,  # 10 MB max par message
        ) as ws:
            log.info("helius_ws_connected", url=self._ws_url[:60] + "...")
            self._reconnect_count = 0  # réinitialiser le compteur à la reconnexion

            # S'abonner à chaque programme
            for program in self._programs:
                await self._subscribe(ws, program)

            # Écoute des messages entrants
            async for raw_message in ws:
                if not self._running:
                    break
                await self._process_message(raw_message)

    async def _subscribe(self, ws: Any, program: str) -> None:
        """
        Envoie une demande logsSubscribe pour un programme donné.

        Utilise le filtre "mentions" pour ne recevoir que les transactions
        impliquant ce programme.
        """
        request_id = hash(program) % 10000  # ID stable pour le suivi

        subscribe_msg = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "logsSubscribe",
            "params": [
                {"mentions": [program]},
                {"commitment": "confirmed"},
            ],
        }

        await ws.send(json.dumps(subscribe_msg))
        log.info("helius_ws_subscribed", program=short_address(program))

    async def _process_message(self, raw: str | bytes) -> None:
        """
        Parse un message WebSocket et émet un RawPoolEvent si pertinent.

        Les messages de confirmation de subscription sont ignorés.
        Les erreurs de parsing sont logguées mais n'arrêtent pas la boucle.
        """
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError as exc:
            log.warning("helius_ws_invalid_json", error=str(exc))
            return

        # Message de confirmation de subscription → mémoriser l'ID
        if "result" in msg and isinstance(msg.get("result"), int):
            log.debug("helius_ws_subscription_confirmed", subscription_id=msg["result"])
            return

        # Notification de logs
        if msg.get("method") != "logsNotification":
            return

        try:
            params = msg["params"]
            value = params["result"]["value"]
            context = params["result"]["context"]

            # Ignorer les transactions en erreur
            if value.get("err") is not None:
                return

            signature = value.get("signature", "")
            logs: list[str] = value.get("logs", [])
            slot: int = context.get("slot", 0)

            # Identifier le programme impliqué et le type d'événement
            event = self._classify_logs(signature, logs, slot)
            if event:
                await self._queue.put(event)
                log.debug(
                    "helius_ws_event_queued",
                    source=event.source,
                    signature=short_address(signature, 8),
                    slot=slot,
                )

        except (KeyError, TypeError) as exc:
            log.warning("helius_ws_parse_error", error=str(exc), raw_preview=str(raw)[:200])

    def _classify_logs(
        self,
        signature: str,
        logs: list[str],
        slot: int,
    ) -> RawPoolEvent | None:
        """
        Analyse les logs d'une transaction pour détecter une création de pool.

        Raydium AMM v4 : cherche "initialize2" dans les logs du programme
        Pump.fun : cherche l'instruction "create" (nouvelle émission de token)

        Returns:
            RawPoolEvent si création détectée, None sinon.
        """
        logs_str = "\n".join(logs)

        # --- Raydium : détection de pool initialize2 ------------------------
        if RAYDIUM_AMM_V4 in logs_str and "initialize2" in logs_str.lower():
            return RawPoolEvent(
                source="helius_raydium",
                signature=signature,
                program=RAYDIUM_AMM_V4,
                logs=logs,
                slot=slot,
                raw_data={"signature": signature, "slot": slot},
            )

        # --- Pump.fun : détection de création de token ----------------------
        if PUMP_FUN_PROGRAM in logs_str and "Program log: Instruction: Create" in logs_str:
            return RawPoolEvent(
                source="helius_pumpfun",
                signature=signature,
                program=PUMP_FUN_PROGRAM,
                logs=logs,
                slot=slot,
                raw_data={"signature": signature, "slot": slot},
            )

        return None
