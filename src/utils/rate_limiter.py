"""
Rate limiter async basé sur le token bucket.

Permet de limiter les requêtes vers des APIs externes
(Helius, Pump.fun, Jupiter) sans dépasser les quotas.

Usage :
    limiter = RateLimiter(requests_per_second=10)
    async with limiter:
        response = await client.get(url)
"""

from __future__ import annotations

import asyncio
import time
from typing import Any


class RateLimiter:
    """
    Token bucket asynchrone pour limiter le débit de requêtes.

    Implémentation manuelle sans dépendance externe pour garder
    le contrôle total sur le comportement (burst, fairness, etc.)

    Args:
        requests_per_second: Nombre maximum de requêtes par seconde.
        burst_size:          Taille du burst autorisé (défaut = rps * 2).
    """

    def __init__(
        self,
        requests_per_second: float,
        burst_size: int | None = None,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second must be > 0")

        self._rps = requests_per_second
        self._burst = burst_size if burst_size is not None else max(1, int(requests_per_second * 2))
        self._tokens: float = float(self._burst)
        self._last_refill: float = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        """
        Attend qu'un token soit disponible puis le consomme.

        Le token bucket se recharge en continu à la vitesse `rps`.
        Si le bucket est vide, la coroutine attend le délai minimal.
        """
        async with self._lock:
            while True:
                now = time.monotonic()
                elapsed = now - self._last_refill
                self._tokens = min(
                    float(self._burst),
                    self._tokens + elapsed * self._rps,
                )
                self._last_refill = now

                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return

                # Calculer le délai minimum avant d'avoir 1 token
                wait_time = (1.0 - self._tokens) / self._rps
                await asyncio.sleep(wait_time)

    async def __aenter__(self) -> "RateLimiter":
        await self.acquire()
        return self

    async def __aexit__(self, *args: Any) -> None:
        pass


class MultiRateLimiter:
    """
    Gestionnaire de plusieurs rate limiters nommés.

    Permet de gérer les quotas de différentes APIs depuis
    un point centralisé.

    Usage :
        limiter = MultiRateLimiter({
            "helius": 10,
            "pumpfun": 2,
            "jupiter": 5,
        })
        async with limiter.for_api("helius"):
            ...
    """

    def __init__(self, limits: dict[str, float]) -> None:
        self._limiters: dict[str, RateLimiter] = {
            name: RateLimiter(rps) for name, rps in limits.items()
        }
        # Limiter par défaut pour les APIs non configurées
        self._default = RateLimiter(requests_per_second=5)

    def for_api(self, api_name: str) -> RateLimiter:
        """Retourne le limiter pour l'API donnée (ou le limiter par défaut)."""
        return self._limiters.get(api_name, self._default)
