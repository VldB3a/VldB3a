"""
Orchestrateur principal du bot.

Ce module est responsable de :
  1. Charger la configuration (config.yaml + .env)
  2. Initialiser tous les composants (DB, scanner, logger)
  3. Démarrer la boucle principale
  4. Gérer l'arrêt propre (SIGINT/SIGTERM)

Architecture en phases (seule la phase scan est active ici) :
  Phase 1 (ce fichier) : Scanner → Log  (sans trading)
  Phase 2 : Scanner → AntiRugEngine → RiskManager
  Phase 3 : Phase 2 → PaperTrader
  Phase 4 : Phase 3 → LiveTrader (flag --live requis)

Le mode live NE SERA JAMAIS démarré accidentellement :
  - Nécessite le flag CLI --live
  - Demande une confirmation interactive
  - Vérifie que le wallet est chargé
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from src.monitoring.logger import get_logger, setup_logging
from src.scanner.pool_scanner import PoolScanner, ScannerConfig, ScannedToken
from src.storage.database import Database

log = get_logger(__name__)


def _load_config(config_path: str = "config/config.yaml") -> dict[str, Any]:
    """
    Charge et valide le fichier de configuration YAML.

    Les valeurs `${VAR}` sont résolues depuis les variables d'environnement.

    Args:
        config_path: Chemin vers config.yaml.

    Returns:
        Dictionnaire de configuration.

    Raises:
        FileNotFoundError: Si le fichier de config est introuvable.
        ValueError: Si une variable d'environnement requise manque.
    """
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Fichier de configuration introuvable : {path}")

    with open(path, "r", encoding="utf-8") as f:
        raw = f.read()

    # Résoudre les ${VAR} depuis l'environnement
    import re
    def replace_env(match: re.Match) -> str:
        var_name = match.group(1)
        value = os.environ.get(var_name, "")
        if not value:
            log.warning("config_env_var_missing", var=var_name)
        return value

    raw = re.sub(r"\$\{([^}]+)\}", replace_env, raw)

    return yaml.safe_load(raw)


def _build_scanner_config(cfg: dict[str, Any]) -> ScannerConfig:
    """Mappe la section `scanner` + `rpc` de config.yaml vers ScannerConfig."""
    scanner_cfg = cfg.get("scanner", {})
    rpc_cfg = cfg.get("rpc", {})
    paper_cfg = cfg.get("paper_trading", {})

    return ScannerConfig(
        min_liquidity_usd=scanner_cfg.get("min_liquidity_usd", 10_000),
        max_pool_age_seconds=scanner_cfg.get("max_pool_age_seconds", 300),
        helius_ws_url=rpc_cfg.get("helius_ws_url", ""),
        helius_rpc_url=rpc_cfg.get("helius_rpc_url", ""),
        pumpfun_poll_interval=scanner_cfg.get("pumpfun_poll_interval", 10),
        pumpfun_tokens_per_page=scanner_cfg.get("pumpfun_tokens_per_page", 50),
        ws_reconnect_delay=scanner_cfg.get("ws_reconnect_delay", 5),
        ws_max_reconnects=scanner_cfg.get("ws_max_reconnects", 0),
        ws_ping_interval=scanner_cfg.get("ws_ping_interval", 20),
        rate_limit_helius_rps=scanner_cfg.get("rate_limit_helius_rps", 10),
        rate_limit_pumpfun_rps=scanner_cfg.get("rate_limit_pumpfun_rps", 2),
        sol_price_usd=paper_cfg.get("sol_price_usd", 150.0),
    )


class SolanaMemBot:
    """
    Bot de trading Solana Meme — orchestrateur principal.

    En phase 1, le bot se contente de démarrer le scanner et
    d'afficher les tokens détectés dans les logs.

    Args:
        config_path:   Chemin vers config.yaml.
        live_mode:     True = mode live (non implémenté en phase 1).
        paper_mode:    True = mode paper trading (actif par défaut).
    """

    def __init__(
        self,
        config_path: str = "config/config.yaml",
        live_mode: bool = False,
        paper_mode: bool = True,
    ) -> None:
        self._config_path = config_path
        self._live_mode = live_mode
        self._paper_mode = paper_mode

        self._cfg: dict[str, Any] = {}
        self._db: Database | None = None
        self._scanner: PoolScanner | None = None
        self._shutdown_event = asyncio.Event()

    async def run(self) -> None:
        """
        Point d'entrée principal — démarre le bot.

        Séquence d'initialisation :
          1. Charger .env + config.yaml
          2. Configurer le logger
          3. Initialiser la base de données
          4. Démarrer le scanner
          5. Démarrer le consommateur de tokens détectés
          6. Attendre SIGINT/SIGTERM
        """
        # --- 1. Configuration -----------------------------------------------
        load_dotenv()
        self._cfg = _load_config(self._config_path)

        # --- 2. Logging -----------------------------------------------------
        log_cfg = self._cfg.get("logging", {})
        setup_logging(
            level=os.environ.get("LOG_LEVEL", log_cfg.get("level", "INFO")),
            log_file=log_cfg.get("file"),
            max_bytes=log_cfg.get("max_bytes", 10_485_760),
            backup_count=log_cfg.get("backup_count", 5),
            fmt=log_cfg.get("format", "json"),
        )

        mode_label = "LIVE" if self._live_mode else "PAPER"
        log.info(
            "bot_starting",
            mode=mode_label,
            config=self._config_path,
        )

        # --- 3. Base de données ---------------------------------------------
        db_cfg = self._cfg.get("database", {})
        self._db = Database(
            path=db_cfg.get("path", "data/trading_bot.db"),
            echo_sql=db_cfg.get("echo_sql", False),
        )
        await self._db.init()

        # --- 4. Valider la config RPC --------------------------------------
        rpc_url = self._cfg.get("rpc", {}).get("helius_rpc_url", "")
        ws_url = self._cfg.get("rpc", {}).get("helius_ws_url", "")

        if not rpc_url or not ws_url:
            log.error(
                "bot_missing_rpc_config",
                hint="Vérifiez HELIUS_RPC_URL et HELIUS_WS_URL dans .env",
            )
            sys.exit(1)

        # --- 5. Scanner -----------------------------------------------------
        scanner_config = _build_scanner_config(self._cfg)
        output_queue: asyncio.Queue[ScannedToken] = asyncio.Queue()

        self._scanner = PoolScanner(
            config=scanner_config,
            db=self._db,
            output_queue=output_queue,
        )

        # --- 6. Lancer les tâches -------------------------------------------
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, self._handle_shutdown)

        tasks = [
            asyncio.create_task(self._scanner.start(), name="scanner"),
            asyncio.create_task(
                self._consume_scanned_tokens(output_queue),
                name="token_consumer",
            ),
            asyncio.create_task(self._wait_for_shutdown(), name="shutdown_watcher"),
        ]

        log.info("bot_running", tasks=[t.name for t in tasks])

        try:
            done, pending = await asyncio.wait(
                tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in done:
                if task.exception():
                    log.error("bot_task_failed", task=task.get_name(), error=str(task.exception()))
        finally:
            await self._shutdown()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    def _handle_shutdown(self) -> None:
        """Gestionnaire SIGINT/SIGTERM — déclenche l'arrêt propre."""
        log.info("bot_shutdown_signal_received")
        self._shutdown_event.set()

    async def _wait_for_shutdown(self) -> None:
        """Attend le signal d'arrêt."""
        await self._shutdown_event.wait()

    async def _shutdown(self) -> None:
        """Arrête proprement tous les composants."""
        log.info("bot_shutting_down")

        if self._scanner:
            await self._scanner.stop()
            log.info("bot_scanner_stats", **self._scanner.stats)

        if self._db:
            await self._db.close()

        log.info("bot_stopped")

    async def _consume_scanned_tokens(
        self,
        queue: asyncio.Queue[ScannedToken],
    ) -> None:
        """
        Consomme les tokens qualifiés par le scanner.

        En phase 1 : affiche uniquement dans les logs.
        En phase 2 : transmettra à l'AntiRugEngine.
        """
        log.info("token_consumer_started")

        while True:
            try:
                token: ScannedToken = await asyncio.wait_for(
                    queue.get(), timeout=1.0
                )
            except asyncio.TimeoutError:
                if self._shutdown_event.is_set():
                    break
                continue
            except asyncio.CancelledError:
                break

            # Phase 1 : log structuré du token détecté
            log.info(
                "new_token_qualified",
                mint=token.mint,
                symbol=token.symbol or "???",
                name=token.name or "???",
                source=token.source,
                liquidity_usd=round(token.liquidity_usd, 2),
                market_cap_usd=round(token.market_cap_usd, 2),
                age_seconds=round(token.age_seconds, 1),
                creator=token.creator_wallet,
                # Placeholder pour la phase 2
                next_step="→ anti_rug_engine (phase 2)",
            )

            queue.task_done()
