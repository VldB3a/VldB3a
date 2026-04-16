"""
Client Pump.fun API pour la détection de nouveaux tokens par polling REST.

Pump.fun expose une API publique non documentée officellement mais stable.
On poll l'endpoint `/coins?sort=created_timestamp&order=DESC` pour récupérer
les tokens les plus récents et les émettre vers le scanner.

Pourquoi du polling plutôt que WebSocket ici ?
  Pump.fun n'expose pas de WebSocket public stable. Le polling toutes les
  10 secondes (configurable) est suffisant pour la détection rapide tout
  en restant dans les limites de l'API.

Déduplication :
  On mémorise les mints déjà vus dans un set en mémoire pour éviter
  de réémettre le même token entre deux polls.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from src.monitoring.logger import get_logger
from src.utils.rate_limiter import RateLimiter
from src.utils.rpc_client import AsyncHTTPClient
from src.utils.solana_helpers import is_valid_pubkey, short_address

log = get_logger(__name__)

# Endpoint public Pump.fun (sans auth requise)
PUMPFUN_API_BASE = "https://frontend-api.pump.fun"


@dataclass
class PumpFunToken:
    """
    Token détecté via l'API Pump.fun.

    Les champs sont mappés depuis la réponse JSON de l'API.
    """

    mint: str
    name: str
    symbol: str
    description: str
    image_uri: str
    created_timestamp: int           # timestamp Unix (ms)
    market_cap: float                # en SOL
    usd_market_cap: float            # en USD
    virtual_sol_reserves: float      # SOL dans la pool virtuelle
    virtual_token_reserves: float    # tokens dans la pool virtuelle
    total_supply: int
    complete: bool                   # True si la pool a migré vers Raydium
    raydium_pool: str | None         # adresse de la pool Raydium si migrée
    creator: str                     # wallet créateur
    detected_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    raw_data: dict[str, Any] = field(default_factory=dict)

    @property
    def created_at(self) -> datetime:
        """Convertit le timestamp ms en datetime UTC."""
        return datetime.fromtimestamp(self.created_timestamp / 1000, tz=timezone.utc)

    @property
    def age_seconds(self) -> float:
        """Âge du token en secondes depuis sa création."""
        return (self.detected_at - self.created_at).total_seconds()

    @property
    def liquidity_sol(self) -> float:
        """Liquidité SOL dans la bonding curve."""
        return self.virtual_sol_reserves

    def __repr__(self) -> str:
        return (
            f"<PumpFunToken {self.symbol} mint={short_address(self.mint)} "
            f"age={self.age_seconds:.0f}s mcap=${self.usd_market_cap:.0f}>"
        )


def _parse_pumpfun_token(data: dict[str, Any], detected_at: datetime) -> PumpFunToken | None:
    """
    Parse un élément JSON de l'API Pump.fun en PumpFunToken.

    Args:
        data:        Dictionnaire JSON brut.
        detected_at: Timestamp de détection pour le calcul de l'âge.

    Returns:
        PumpFunToken ou None si le parsing échoue.
    """
    try:
        mint = data.get("mint", "")
        if not mint or not is_valid_pubkey(mint):
            return None

        return PumpFunToken(
            mint=mint,
            name=data.get("name", ""),
            symbol=data.get("symbol", ""),
            description=data.get("description", ""),
            image_uri=data.get("image_uri", ""),
            created_timestamp=int(data.get("created_timestamp", 0)),
            market_cap=float(data.get("market_cap", 0) or 0),
            usd_market_cap=float(data.get("usd_market_cap", 0) or 0),
            virtual_sol_reserves=float(data.get("virtual_sol_reserves", 0) or 0) / 1e9,
            virtual_token_reserves=float(data.get("virtual_token_reserves", 0) or 0),
            total_supply=int(data.get("total_supply", 0) or 0),
            complete=bool(data.get("complete", False)),
            raydium_pool=data.get("raydium_pool"),
            creator=data.get("creator", ""),
            detected_at=detected_at,
            raw_data=data,
        )
    except (KeyError, TypeError, ValueError) as exc:
        log.warning("pumpfun_parse_error", error=str(exc), mint=data.get("mint", "?"))
        return None


class PumpFunClient:
    """
    Client REST Pump.fun avec polling et déduplication.

    Émet des PumpFunToken via un asyncio.Queue partagé avec le scanner.

    Args:
        event_queue:     Queue vers laquelle pousser les tokens détectés.
        rate_limiter:    Rate limiter pour respecter les quotas.
        poll_interval:   Secondes entre deux polls.
        tokens_per_page: Nombre de tokens récupérés par requête.
        api_base:        URL de base de l'API Pump.fun.
    """

    def __init__(
        self,
        event_queue: asyncio.Queue[PumpFunToken],
        rate_limiter: RateLimiter | None = None,
        poll_interval: float = 10.0,
        tokens_per_page: int = 50,
        api_base: str = PUMPFUN_API_BASE,
    ) -> None:
        self._queue = event_queue
        self._rate_limiter = rate_limiter or RateLimiter(requests_per_second=2)
        self._poll_interval = poll_interval
        self._tokens_per_page = tokens_per_page
        self._api_base = api_base

        self._seen_mints: set[str] = set()
        self._running = False
        self._http: AsyncHTTPClient | None = None

    async def start(self) -> None:
        """
        Démarre le polling Pump.fun.

        Tourne indéfiniment jusqu'à ce que stop() soit appelé.
        """
        self._running = True
        log.info(
            "pumpfun_poller_starting",
            interval=self._poll_interval,
            per_page=self._tokens_per_page,
        )

        async with AsyncHTTPClient(
            base_url=self._api_base,
            rate_limiter=self._rate_limiter,
            timeout=15.0,
            headers={"Accept": "application/json"},
        ) as self._http:
            while self._running:
                try:
                    await self._poll_once()
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    log.error("pumpfun_poll_error", error=str(exc))

                await asyncio.sleep(self._poll_interval)

    async def stop(self) -> None:
        """Arrête proprement le polling."""
        self._running = False
        log.info("pumpfun_poller_stopping")

    async def _poll_once(self) -> None:
        """
        Effectue un appel à l'API Pump.fun et émet les nouveaux tokens.

        Endpoint : GET /coins?sort=created_timestamp&order=DESC&limit=N
        """
        assert self._http is not None

        now = datetime.now(timezone.utc)

        try:
            data = await self._http.get(
                "/coins",
                params={
                    "sort": "created_timestamp",
                    "order": "DESC",
                    "limit": self._tokens_per_page,
                    "includeNsfw": "false",
                },
            )
        except Exception as exc:
            log.warning("pumpfun_api_error", error=str(exc))
            return

        if not isinstance(data, list):
            log.warning("pumpfun_unexpected_response", type=type(data).__name__)
            return

        new_count = 0
        for item in data:
            token = _parse_pumpfun_token(item, detected_at=now)
            if token is None:
                continue

            # Ignorer les tokens déjà vus
            if token.mint in self._seen_mints:
                continue

            # Ignorer les tokens migrés vers Raydium (déjà couverts par WS)
            # mais les logguer pour déduplication
            self._seen_mints.add(token.mint)

            if token.complete:
                # Token migré : le WS Raydium le détectera de son côté
                log.debug(
                    "pumpfun_token_already_migrated",
                    mint=short_address(token.mint),
                    symbol=token.symbol,
                )
                continue

            await self._queue.put(token)
            new_count += 1
            log.debug(
                "pumpfun_new_token",
                mint=short_address(token.mint),
                symbol=token.symbol,
                age_seconds=round(token.age_seconds, 1),
                usd_mcap=round(token.usd_market_cap, 0),
            )

        if new_count:
            log.info("pumpfun_poll_done", new_tokens=new_count, total_seen=len(self._seen_mints))
        else:
            log.debug("pumpfun_poll_done", new_tokens=0, total_seen=len(self._seen_mints))

        # Borner la taille du set de déduplication (garder les 10k derniers)
        if len(self._seen_mints) > 10_000:
            # Vider les plus anciens (approximation : recréer le set depuis le dernier poll)
            newest_mints = {item["mint"] for item in data if isinstance(item, dict) and "mint" in item}
            self._seen_mints = newest_mints
            log.debug("pumpfun_dedup_cache_pruned", kept=len(self._seen_mints))

    async def get_token_details(self, mint: str) -> dict[str, Any] | None:
        """
        Récupère les détails complets d'un token depuis Pump.fun.

        Utile pour enrichir un token détecté via Helius WS.

        Args:
            mint: Adresse du mint du token.

        Returns:
            Dictionnaire JSON brut ou None si non trouvé.
        """
        if self._http is None:
            # Créer un client temporaire si non démarré
            async with AsyncHTTPClient(
                base_url=self._api_base,
                rate_limiter=self._rate_limiter,
            ) as client:
                try:
                    return await client.get(f"/coins/{mint}")
                except Exception:
                    return None
        try:
            return await self._http.get(f"/coins/{mint}")
        except Exception:
            return None
