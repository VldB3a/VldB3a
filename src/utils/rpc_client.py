"""
Client HTTP async de base avec retry exponentiel et rate limiting.

Toutes les interactions avec des APIs externes (Helius REST, Jupiter,
Pump.fun, etc.) passent par ce client.

Comportement de retry :
  - Tentatives : max_retries fois
  - Backoff exponentiel : base ** attempt + jitter aléatoire
  - Retry sur : timeouts, erreurs réseau, 429, 5xx
  - Pas de retry sur : 4xx (sauf 429), erreurs de parsing
"""

from __future__ import annotations

import asyncio
import random
from typing import Any

import httpx
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from src.monitoring.logger import get_logger
from src.utils.rate_limiter import RateLimiter

log = get_logger(__name__)


def _is_retryable(exc: BaseException) -> bool:
    """Détermine si une exception mérite un retry."""
    if isinstance(exc, httpx.TimeoutException):
        return True
    if isinstance(exc, httpx.NetworkError):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        # Retry sur 429 (rate limit) et 5xx (erreur serveur)
        return exc.response.status_code == 429 or exc.response.status_code >= 500
    return False


class RPCError(Exception):
    """Erreur RPC Solana (code d'erreur dans la réponse JSON-RPC)."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(f"RPC error {code}: {message}")
        self.code = code
        self.message = message
        self.data = data


class AsyncHTTPClient:
    """
    Client HTTP async réutilisable avec retry et rate limiting.

    Args:
        base_url:    URL de base (préfixe pour tous les appels).
        rate_limiter: Limiter à acquérir avant chaque requête.
        timeout:     Timeout en secondes.
        max_retries: Nombre de tentatives avant abandon.
        backoff_base: Base du backoff exponentiel (secondes).
        backoff_max:  Plafond du backoff (secondes).
        headers:     Headers par défaut.
    """

    def __init__(
        self,
        base_url: str = "",
        rate_limiter: RateLimiter | None = None,
        timeout: float = 30.0,
        max_retries: int = 5,
        backoff_base: float = 2.0,
        backoff_max: float = 60.0,
        headers: dict[str, str] | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._rate_limiter = rate_limiter
        self._timeout = httpx.Timeout(timeout)
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self._backoff_max = backoff_max
        self._default_headers = headers or {}
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "AsyncHTTPClient":
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            timeout=self._timeout,
            headers=self._default_headers,
            follow_redirects=True,
        )
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    async def _request_with_retry(
        self,
        method: str,
        url: str,
        **kwargs: Any,
    ) -> httpx.Response:
        """Exécute une requête HTTP avec retry exponentiel."""
        if self._client is None:
            raise RuntimeError("Client not started — use 'async with AsyncHTTPClient()'")

        last_exc: BaseException | None = None

        for attempt in range(self._max_retries):
            # Acquérir un token de rate limiting avant chaque tentative
            if self._rate_limiter:
                await self._rate_limiter.acquire()

            try:
                response = await self._client.request(method, url, **kwargs)
                response.raise_for_status()
                return response

            except Exception as exc:
                last_exc = exc

                if not _is_retryable(exc):
                    raise

                # Calculer le délai de backoff avec jitter
                wait = min(
                    self._backoff_max,
                    self._backoff_base ** attempt + random.uniform(0, 1),
                )
                log.warning(
                    "http_retry",
                    attempt=attempt + 1,
                    max_retries=self._max_retries,
                    wait_seconds=round(wait, 2),
                    error=str(exc),
                    url=url,
                )
                await asyncio.sleep(wait)

        raise last_exc  # type: ignore[misc]

    async def get(self, path: str, **kwargs: Any) -> dict[str, Any]:
        """GET → retourne le JSON parsé."""
        resp = await self._request_with_retry("GET", path, **kwargs)
        return resp.json()

    async def post(self, path: str, **kwargs: Any) -> dict[str, Any]:
        """POST → retourne le JSON parsé."""
        resp = await self._request_with_retry("POST", path, **kwargs)
        return resp.json()


class SolanaRPCClient(AsyncHTTPClient):
    """
    Client JSON-RPC Solana (sur Helius ou autre provider).

    Gère le format JSON-RPC 2.0 et lève RPCError si le nœud
    retourne un champ `error` dans la réponse.

    Args:
        rpc_url: URL complète du nœud RPC (avec api-key si nécessaire).
    """

    def __init__(
        self,
        rpc_url: str,
        rate_limiter: RateLimiter | None = None,
        timeout: float = 30.0,
        max_retries: int = 5,
        backoff_base: float = 2.0,
        backoff_max: float = 60.0,
    ) -> None:
        super().__init__(
            base_url=rpc_url,
            rate_limiter=rate_limiter,
            timeout=timeout,
            max_retries=max_retries,
            backoff_base=backoff_base,
            backoff_max=backoff_max,
            headers={"Content-Type": "application/json"},
        )
        self._request_id = 0

    def _next_id(self) -> int:
        self._request_id += 1
        return self._request_id

    async def call(
        self,
        method: str,
        params: list[Any] | None = None,
    ) -> Any:
        """
        Appel JSON-RPC générique.

        Args:
            method: Méthode RPC Solana (ex: "getAccountInfo").
            params: Paramètres de la méthode.

        Returns:
            Le champ `result` de la réponse JSON-RPC.

        Raises:
            RPCError: Si le nœud retourne un champ `error`.
        """
        payload = {
            "jsonrpc": "2.0",
            "id": self._next_id(),
            "method": method,
            "params": params or [],
        }

        response = await self.post("", json=payload)

        if "error" in response and response["error"]:
            err = response["error"]
            raise RPCError(
                code=err.get("code", -1),
                message=err.get("message", "Unknown RPC error"),
                data=err.get("data"),
            )

        return response.get("result")

    # -------------------------------------------------------------------------
    # Méthodes RPC Solana courantes
    # -------------------------------------------------------------------------

    async def get_account_info(
        self,
        pubkey: str,
        encoding: str = "base64",
    ) -> dict[str, Any] | None:
        """Retourne les données brutes d'un compte Solana."""
        result = await self.call(
            "getAccountInfo",
            [pubkey, {"encoding": encoding, "commitment": "confirmed"}],
        )
        return result.get("value") if result else None

    async def get_token_supply(self, mint: str) -> dict[str, Any] | None:
        """Retourne l'offre totale d'un SPL token."""
        result = await self.call("getTokenSupply", [mint])
        return result.get("value") if result else None

    async def get_token_largest_accounts(self, mint: str) -> list[dict[str, Any]]:
        """Retourne les 20 plus grands holders d'un SPL token."""
        result = await self.call(
            "getTokenLargestAccounts",
            [mint, {"commitment": "confirmed"}],
        )
        if result and "value" in result:
            return result["value"]
        return []

    async def get_multiple_accounts(
        self,
        pubkeys: list[str],
        encoding: str = "base64",
    ) -> list[dict[str, Any] | None]:
        """Retourne les données de plusieurs comptes en un seul appel."""
        result = await self.call(
            "getMultipleAccounts",
            [pubkeys, {"encoding": encoding, "commitment": "confirmed"}],
        )
        if result and "value" in result:
            return result["value"]
        return []

    async def get_signatures_for_address(
        self,
        pubkey: str,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Retourne les dernières transactions d'un compte."""
        result = await self.call(
            "getSignaturesForAddress",
            [pubkey, {"limit": limit, "commitment": "confirmed"}],
        )
        return result or []

    async def simulate_transaction(
        self,
        transaction_b64: str,
    ) -> dict[str, Any]:
        """Simule une transaction sans la diffuser."""
        result = await self.call(
            "simulateTransaction",
            [
                transaction_b64,
                {
                    "encoding": "base64",
                    "commitment": "confirmed",
                    "replaceRecentBlockhash": True,
                },
            ],
        )
        return result or {}

    async def get_latest_blockhash(self) -> dict[str, Any]:
        """Retourne le blockhash récent pour signer une transaction."""
        result = await self.call(
            "getLatestBlockhash",
            [{"commitment": "confirmed"}],
        )
        return result.get("value", {}) if result else {}
