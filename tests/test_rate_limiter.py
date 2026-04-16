"""
Tests unitaires pour src/utils/rate_limiter.py.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from src.utils.rate_limiter import MultiRateLimiter, RateLimiter


class TestRateLimiter:
    @pytest.mark.asyncio
    async def test_allows_burst_immediately(self):
        """Le burst initial doit être disponible sans attente."""
        limiter = RateLimiter(requests_per_second=10, burst_size=5)
        start = time.monotonic()
        for _ in range(5):
            await limiter.acquire()
        elapsed = time.monotonic() - start
        # 5 tokens disponibles dès le départ → pas d'attente
        assert elapsed < 0.2

    @pytest.mark.asyncio
    async def test_context_manager(self):
        """Le rate limiter doit fonctionner comme context manager."""
        limiter = RateLimiter(requests_per_second=100)
        async with limiter:
            pass  # ne doit pas lever d'exception

    @pytest.mark.asyncio
    async def test_respects_rate_after_burst(self):
        """Après le burst, le débit doit être limité."""
        rps = 50.0
        burst = 5
        limiter = RateLimiter(requests_per_second=rps, burst_size=burst)

        # Vider le burst
        for _ in range(burst):
            await limiter.acquire()

        # Le prochain token doit attendre ~1/rps secondes
        start = time.monotonic()
        await limiter.acquire()
        elapsed = time.monotonic() - start

        min_expected = 1.0 / rps * 0.5  # 50% de marge pour les timers asyncio
        assert elapsed >= min_expected, f"Trop rapide : {elapsed:.4f}s < {min_expected:.4f}s"

    def test_invalid_rps_raises(self):
        with pytest.raises(ValueError):
            RateLimiter(requests_per_second=0)

        with pytest.raises(ValueError):
            RateLimiter(requests_per_second=-1)

    @pytest.mark.asyncio
    async def test_concurrent_acquisitions(self):
        """Plusieurs coroutines peuvent acquérir sans deadlock."""
        limiter = RateLimiter(requests_per_second=100, burst_size=10)
        results = []

        async def acquire_and_record():
            await limiter.acquire()
            results.append(time.monotonic())

        await asyncio.gather(*[acquire_and_record() for _ in range(10)])
        assert len(results) == 10


class TestMultiRateLimiter:
    def test_returns_correct_limiter(self):
        multi = MultiRateLimiter({"helius": 10.0, "pumpfun": 2.0})
        helius_limiter = multi.for_api("helius")
        pumpfun_limiter = multi.for_api("pumpfun")
        assert helius_limiter is not pumpfun_limiter

    def test_returns_default_for_unknown_api(self):
        multi = MultiRateLimiter({"helius": 10.0})
        default = multi.for_api("unknown_api")
        assert default is not None

    @pytest.mark.asyncio
    async def test_different_apis_independent(self):
        """Les limiters de deux APIs doivent être indépendants."""
        multi = MultiRateLimiter({"api_a": 100.0, "api_b": 100.0})

        # Vider les bursts des deux
        a = multi.for_api("api_a")
        b = multi.for_api("api_b")

        # Acquérir sur A ne doit pas bloquer B
        await a.acquire()
        start = time.monotonic()
        await b.acquire()
        elapsed = time.monotonic() - start
        assert elapsed < 0.1  # quasi-instantané
