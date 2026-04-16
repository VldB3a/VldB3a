"""
Scanner de nouveaux pools — Orchestrateur principal.

Ce module centralise les événements provenant de :
  1. HeliusWebSocketClient → nouvelles pools Raydium (temps réel)
  2. PumpFunClient         → nouveaux tokens Pump.fun (polling)

Pour chaque token détecté, le scanner :
  1. Applique les filtres initiaux (âge, liquidité min, doublon)
  2. Enrichit les données (métadonnées, réserves)
  3. Persiste le token dans la base de données
  4. Émet le token vers la queue d'analyse anti-rug
  5. Loggue la détection de manière structurée

Le scanner ne prend AUCUNE décision de trading.
Son seul rôle est la détection et la qualification initiale.

Architecture des queues :
  helius_queue  → [HeliusWebSocketClient]
                        ↓
  pumpfun_queue → [PumpFunClient]
                        ↓
  scan_queue    → [PoolScanner] (fusionne + filtre)
                        ↓
  analysis_queue → [AntiRugEngine] (phase 2)
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from src.monitoring.logger import get_logger
from src.scanner.helius_client import HeliusWebSocketClient, RawPoolEvent
from src.scanner.pumpfun_client import PumpFunClient, PumpFunToken
from src.scanner.raydium_client import RaydiumClient, RaydiumPoolInfo
from src.storage.database import Database
from src.storage.models import DetectedToken, ScannerEvent
from src.storage.repository import ScannerEventRepository, TokenRepository
from src.utils.rate_limiter import MultiRateLimiter
from src.utils.rpc_client import SolanaRPCClient
from src.utils.solana_helpers import short_address

log = get_logger(__name__)


@dataclass
class ScannedToken:
    """
    Token qualifié par le scanner, prêt pour l'analyse anti-rug.

    Contient toutes les données collectées lors de la phase de scan.
    """

    mint: str
    source: str                           # "helius_raydium" | "helius_pumpfun" | "pumpfun_polling"
    symbol: str | None
    name: str | None
    decimals: int
    pool_address: str | None
    liquidity_usd: float
    market_cap_usd: float
    initial_price_usd: float
    creator_wallet: str | None
    detected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    pool_created_at: datetime | None = None
    pool_info: RaydiumPoolInfo | None = None
    pumpfun_data: PumpFunToken | None = None
    raw_data: dict[str, Any] = field(default_factory=dict)

    @property
    def age_seconds(self) -> float:
        if self.pool_created_at:
            return (self.detected_at - self.pool_created_at).total_seconds()
        return 0.0

    def __repr__(self) -> str:
        symbol = self.symbol or "???"
        return (
            f"<ScannedToken {symbol} mint={short_address(self.mint)} "
            f"liq=${self.liquidity_usd:.0f} source={self.source}>"
        )


@dataclass
class ScannerConfig:
    """Configuration du scanner (mappée depuis config.yaml)."""

    min_liquidity_usd: float = 10_000.0
    max_pool_age_seconds: float = 300.0
    helius_ws_url: str = ""
    helius_rpc_url: str = ""
    pumpfun_poll_interval: float = 10.0
    pumpfun_tokens_per_page: int = 50
    ws_reconnect_delay: float = 5.0
    ws_max_reconnects: int = 0
    ws_ping_interval: int = 20
    rate_limit_helius_rps: float = 10.0
    rate_limit_pumpfun_rps: float = 2.0
    sol_price_usd: float = 150.0


class PoolScanner:
    """
    Orchestrateur principal du scanner de nouveaux tokens.

    Gère le cycle de vie de tous les composants de détection et
    expose une interface simple pour le bot principal.

    Args:
        config:         Configuration du scanner.
        db:             Instance de base de données initialisée.
        output_queue:   Queue vers laquelle émettre les ScannedToken validés.
                        Si None, les tokens sont uniquement loggués.
    """

    def __init__(
        self,
        config: ScannerConfig,
        db: Database,
        output_queue: asyncio.Queue[ScannedToken] | None = None,
    ) -> None:
        self._config = config
        self._db = db
        self._output_queue = output_queue or asyncio.Queue()

        # Rate limiters
        self._rate_limiters = MultiRateLimiter(
            {
                "helius": config.rate_limit_helius_rps,
                "pumpfun": config.rate_limit_pumpfun_rps,
            }
        )

        # Queues internes
        self._helius_queue: asyncio.Queue[RawPoolEvent] = asyncio.Queue(maxsize=500)
        self._pumpfun_queue: asyncio.Queue[PumpFunToken] = asyncio.Queue(maxsize=500)

        # Clients
        self._rpc_client = SolanaRPCClient(
            rpc_url=config.helius_rpc_url,
            rate_limiter=self._rate_limiters.for_api("helius"),
            max_retries=5,
            backoff_base=2.0,
            backoff_max=60.0,
        )

        self._helius_ws = HeliusWebSocketClient(
            ws_url=config.helius_ws_url,
            event_queue=self._helius_queue,
            ping_interval=config.ws_ping_interval,
            reconnect_delay=config.ws_reconnect_delay,
            max_reconnects=config.ws_max_reconnects,
        )

        self._pumpfun = PumpFunClient(
            event_queue=self._pumpfun_queue,
            rate_limiter=self._rate_limiters.for_api("pumpfun"),
            poll_interval=config.pumpfun_poll_interval,
            tokens_per_page=config.pumpfun_tokens_per_page,
        )

        self._raydium = RaydiumClient(
            rpc_client=self._rpc_client,
            sol_price=config.sol_price_usd,
        )

        # Déduplication globale (évite de traiter deux fois le même mint
        # s'il arrive à la fois via WS et via polling)
        self._processed_mints: set[str] = set()

        # Stats
        self._stats = {
            "detected": 0,
            "filtered_age": 0,
            "filtered_liquidity": 0,
            "filtered_duplicate": 0,
            "emitted": 0,
            "errors": 0,
        }

        self._running = False
        self._tasks: list[asyncio.Task] = []

    # -------------------------------------------------------------------------
    # Interface publique
    # -------------------------------------------------------------------------

    async def start(self) -> None:
        """
        Démarre tous les composants du scanner en parallèle.

        Lance 4 tâches asyncio :
          1. HeliusWebSocketClient (écoute WS)
          2. PumpFunClient (polling REST)
          3. Consommateur de la queue Helius
          4. Consommateur de la queue Pump.fun
        """
        self._running = True
        log.info("scanner_starting")

        async with self._rpc_client:
            self._tasks = [
                asyncio.create_task(
                    self._helius_ws.start(), name="helius_ws"
                ),
                asyncio.create_task(
                    self._pumpfun.start(), name="pumpfun_poller"
                ),
                asyncio.create_task(
                    self._consume_helius_events(), name="helius_consumer"
                ),
                asyncio.create_task(
                    self._consume_pumpfun_events(), name="pumpfun_consumer"
                ),
            ]

            log.info("scanner_started", tasks=[t.name for t in self._tasks])

            try:
                await asyncio.gather(*self._tasks)
            except asyncio.CancelledError:
                log.info("scanner_cancelled")
            finally:
                await self.stop()

    async def stop(self) -> None:
        """Arrête proprement tous les composants."""
        if not self._running:
            return

        self._running = False
        log.info("scanner_stopping", stats=self._stats)

        await self._helius_ws.stop()
        await self._pumpfun.stop()

        for task in self._tasks:
            if not task.done():
                task.cancel()

        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

        self._tasks = []
        log.info("scanner_stopped")

    @property
    def stats(self) -> dict[str, int]:
        """Retourne les statistiques du scanner."""
        return dict(self._stats)

    @property
    def output_queue(self) -> asyncio.Queue[ScannedToken]:
        """Retourne la queue de sortie vers l'anti-rug engine."""
        return self._output_queue

    # -------------------------------------------------------------------------
    # Consommateurs internes
    # -------------------------------------------------------------------------

    async def _consume_helius_events(self) -> None:
        """
        Consomme les événements WebSocket Helius.

        Pour chaque RawPoolEvent, enrichit les données via RPC
        puis applique les filtres.
        """
        log.info("helius_consumer_started")

        while self._running:
            try:
                event: RawPoolEvent = await asyncio.wait_for(
                    self._helius_queue.get(),
                    timeout=1.0,
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

            try:
                await self._process_helius_event(event)
            except Exception as exc:
                self._stats["errors"] += 1
                log.error(
                    "helius_event_processing_error",
                    error=str(exc),
                    signature=short_address(event.signature),
                )
            finally:
                self._helius_queue.task_done()

    async def _consume_pumpfun_events(self) -> None:
        """
        Consomme les tokens Pump.fun détectés par polling.
        """
        log.info("pumpfun_consumer_started")

        while self._running:
            try:
                token: PumpFunToken = await asyncio.wait_for(
                    self._pumpfun_queue.get(),
                    timeout=1.0,
                )
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

            try:
                await self._process_pumpfun_token(token)
            except Exception as exc:
                self._stats["errors"] += 1
                log.error(
                    "pumpfun_token_processing_error",
                    error=str(exc),
                    mint=short_address(token.mint),
                )
            finally:
                self._pumpfun_queue.task_done()

    # -------------------------------------------------------------------------
    # Traitement des événements
    # -------------------------------------------------------------------------

    async def _process_helius_event(self, event: RawPoolEvent) -> None:
        """
        Traite un événement WebSocket Helius.

        1. Récupère les détails de la transaction via RPC
        2. Extrait le mint et les informations de pool
        3. Applique les filtres
        4. Persiste et émet si validé
        """
        self._stats["detected"] += 1

        log.info(
            "helius_event_received",
            source=event.source,
            signature=short_address(event.signature),
            slot=event.slot,
        )

        # Enrichir via RPC (transaction details + réserves)
        pool_info = await self._raydium.get_pool_from_transaction(event.signature)

        if not pool_info:
            log.debug(
                "helius_event_no_pool_info",
                signature=short_address(event.signature),
            )
            await self._log_scanner_event(
                source=event.source,
                event_type="helius_no_pool_info",
                mint=None,
                raw_data={"signature": event.signature},
                filtered_reason="could_not_extract_pool_info",
            )
            return

        mint = pool_info.token_mint
        if not mint:
            return

        # Déduplication
        if not await self._check_dedup(mint):
            return

        # Construire le ScannedToken
        scanned = ScannedToken(
            mint=mint,
            source=event.source,
            symbol=None,      # sera enrichi par Pump.fun si disponible
            name=None,
            decimals=pool_info.token_decimals,
            pool_address=pool_info.pool_address,
            liquidity_usd=pool_info.liquidity_usd,
            market_cap_usd=0.0,
            initial_price_usd=pool_info.price_usd,
            creator_wallet=None,
            detected_at=event.detected_at,
            pool_created_at=event.detected_at,  # approximation
            pool_info=pool_info,
            raw_data=event.raw_data,
        )

        # Tenter d'enrichir depuis Pump.fun (nom, symbole, créateur)
        pf_data = await self._pumpfun.get_token_details(mint)
        if pf_data:
            scanned.symbol = pf_data.get("symbol")
            scanned.name = pf_data.get("name")
            scanned.creator_wallet = pf_data.get("creator")
            if pf_data.get("usd_market_cap"):
                scanned.market_cap_usd = float(pf_data["usd_market_cap"])

        await self._filter_and_emit(scanned)

    async def _process_pumpfun_token(self, token: PumpFunToken) -> None:
        """
        Traite un token détecté via polling Pump.fun.

        Pump.fun expose directement les métadonnées et les réserves
        de la bonding curve, donc moins d'enrichissement est nécessaire.
        """
        self._stats["detected"] += 1

        # Déduplication
        if not await self._check_dedup(token.mint):
            return

        # Calculer la liquidité USD depuis les réserves SOL
        liquidity_usd = token.liquidity_sol * self._config.sol_price_usd

        scanned = ScannedToken(
            mint=token.mint,
            source="pumpfun_polling",
            symbol=token.symbol,
            name=token.name,
            decimals=6,          # Pump.fun tokens : toujours 6 décimales
            pool_address=token.raydium_pool,
            liquidity_usd=liquidity_usd,
            market_cap_usd=token.usd_market_cap,
            initial_price_usd=(
                token.usd_market_cap / (token.total_supply / 1e6)
                if token.total_supply > 0 else 0.0
            ),
            creator_wallet=token.creator,
            detected_at=token.detected_at,
            pool_created_at=token.created_at,
            pumpfun_data=token,
            raw_data=token.raw_data,
        )

        await self._filter_and_emit(scanned)

    # -------------------------------------------------------------------------
    # Filtres et émission
    # -------------------------------------------------------------------------

    async def _check_dedup(self, mint: str) -> bool:
        """
        Vérifie que le mint n'a pas déjà été traité.

        Returns:
            True si le mint est nouveau et doit être traité.
            False si déjà vu (log + stats mis à jour).
        """
        if mint in self._processed_mints:
            self._stats["filtered_duplicate"] += 1
            log.debug("scanner_duplicate_filtered", mint=short_address(mint))
            return False

        # Vérifier aussi en base de données (pour survivre aux redémarrages)
        async with self._db.session() as session:
            repo = TokenRepository(session)
            existing = await repo.get_by_mint(mint)
            if existing:
                self._processed_mints.add(mint)
                self._stats["filtered_duplicate"] += 1
                log.debug("scanner_duplicate_in_db", mint=short_address(mint))
                return False

        self._processed_mints.add(mint)
        return True

    async def _filter_and_emit(self, token: ScannedToken) -> None:
        """
        Applique les filtres configurés et émet si tout est OK.

        Filtres appliqués :
          1. Âge du pool (max_pool_age_seconds)
          2. Liquidité minimum (min_liquidity_usd)
        """
        # --- Filtre : âge ---------------------------------------------------
        if token.age_seconds > self._config.max_pool_age_seconds:
            self._stats["filtered_age"] += 1
            reason = f"too_old ({token.age_seconds:.0f}s > {self._config.max_pool_age_seconds}s)"
            log.info(
                "scanner_filtered_age",
                mint=short_address(token.mint),
                age_seconds=round(token.age_seconds, 1),
                symbol=token.symbol,
            )
            await self._log_scanner_event(
                source=token.source,
                event_type="filtered",
                mint=token.mint,
                filtered_reason=reason,
            )
            return

        # --- Filtre : liquidité ---------------------------------------------
        if token.liquidity_usd < self._config.min_liquidity_usd:
            self._stats["filtered_liquidity"] += 1
            reason = (
                f"low_liquidity (${token.liquidity_usd:.0f} < "
                f"${self._config.min_liquidity_usd:.0f})"
            )
            log.info(
                "scanner_filtered_liquidity",
                mint=short_address(token.mint),
                liquidity_usd=round(token.liquidity_usd, 2),
                min_required=self._config.min_liquidity_usd,
                symbol=token.symbol,
            )
            await self._log_scanner_event(
                source=token.source,
                event_type="filtered",
                mint=token.mint,
                filtered_reason=reason,
            )
            return

        # --- Token validé : persister et émettre ----------------------------
        await self._persist_token(token)

        self._stats["emitted"] += 1
        log.info(
            "scanner_token_qualified",
            mint=short_address(token.mint),
            symbol=token.symbol or "???",
            source=token.source,
            liquidity_usd=round(token.liquidity_usd, 0),
            market_cap_usd=round(token.market_cap_usd, 0),
            age_seconds=round(token.age_seconds, 1),
        )

        await self._output_queue.put(token)

    async def _persist_token(self, token: ScannedToken) -> None:
        """Persiste un token qualifié dans la base de données."""
        async with self._db.session() as session:
            repo = TokenRepository(session)
            detected = DetectedToken(
                mint=token.mint,
                pool_address=token.pool_address,
                source=token.source,
                symbol=token.symbol,
                name=token.name,
                decimals=token.decimals,
                liquidity_usd=token.liquidity_usd,
                market_cap_usd=token.market_cap_usd,
                initial_price_usd=token.initial_price_usd,
                detected_at=token.detected_at,
                pool_created_at=token.pool_created_at,
                analysis_status="pending",
            )
            await repo.upsert(detected)

    async def _log_scanner_event(
        self,
        source: str,
        event_type: str,
        mint: str | None,
        raw_data: dict[str, Any] | None = None,
        filtered_reason: str | None = None,
    ) -> None:
        """Persiste un événement scanner dans la table scanner_events."""
        try:
            async with self._db.session() as session:
                repo = ScannerEventRepository(session)
                await repo.log(
                    source=source,
                    event_type=event_type,
                    mint=mint,
                    raw_data=raw_data,
                    filtered_reason=filtered_reason,
                )
        except Exception as exc:
            log.warning("scanner_event_log_failed", error=str(exc))
