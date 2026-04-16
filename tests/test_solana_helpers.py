"""
Tests unitaires pour src/utils/solana_helpers.py.
"""

from __future__ import annotations

import struct

import pytest

from src.utils.solana_helpers import (
    calculate_price_impact,
    decode_base64_account_data,
    estimate_market_cap,
    is_valid_pubkey,
    lamports_to_sol,
    parse_mint_account,
    raw_to_ui_amount,
    short_address,
    sol_to_lamports,
    ui_amount_to_raw,
)
from tests.fixtures.mock_rpc_responses import (
    SAFE_MINT_ACCOUNT,
    UNSAFE_FREEZE_AUTHORITY_ACCOUNT,
    UNSAFE_MINT_AUTHORITY_ACCOUNT,
    make_mint_account_data,
)


# =============================================================================
# Tests : is_valid_pubkey
# =============================================================================

class TestIsValidPubkey:
    def test_valid_raydium_pubkey(self):
        assert is_valid_pubkey("675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8") is True

    def test_valid_system_program(self):
        assert is_valid_pubkey("11111111111111111111111111111111") is True

    def test_invalid_too_short(self):
        assert is_valid_pubkey("abc123") is False

    def test_invalid_empty_string(self):
        assert is_valid_pubkey("") is False

    def test_invalid_non_base58(self):
        # '0', 'O', 'I', 'l' ne sont pas dans l'alphabet base58
        assert is_valid_pubkey("0" * 44) is False

    def test_invalid_too_long(self):
        assert is_valid_pubkey("A" * 100) is False


# =============================================================================
# Tests : lamports ↔ SOL conversions
# =============================================================================

class TestLamportConversions:
    def test_lamports_to_sol(self):
        assert lamports_to_sol(1_000_000_000) == pytest.approx(1.0)
        assert lamports_to_sol(500_000_000) == pytest.approx(0.5)
        assert lamports_to_sol(0) == 0.0

    def test_sol_to_lamports(self):
        assert sol_to_lamports(1.0) == 1_000_000_000
        assert sol_to_lamports(0.5) == 500_000_000
        assert sol_to_lamports(0.0) == 0

    def test_round_trip(self):
        original_sol = 3.14159
        assert lamports_to_sol(sol_to_lamports(original_sol)) == pytest.approx(original_sol, rel=1e-6)


# =============================================================================
# Tests : parse_mint_account
# =============================================================================

class TestParseMintAccount:
    def _get_raw(self, account_data: dict) -> bytes:
        """Décode les données base64 d'un fixture de compte."""
        return decode_base64_account_data(account_data["data"])

    def test_safe_mint_no_authorities(self):
        """Un mint sain a mint_authority=None et freeze_authority=None."""
        raw = self._get_raw(SAFE_MINT_ACCOUNT)
        result = parse_mint_account(raw)
        assert result["mint_authority"] is None
        assert result["freeze_authority"] is None
        assert result["is_initialized"] is True
        assert result["decimals"] == 6

    def test_unsafe_mint_authority_present(self):
        """Un mint avec mint_authority active doit être détecté."""
        raw = self._get_raw(UNSAFE_MINT_AUTHORITY_ACCOUNT)
        result = parse_mint_account(raw)
        assert result["mint_authority"] is not None
        assert result["freeze_authority"] is None

    def test_unsafe_freeze_authority_present(self):
        """Un mint avec freeze_authority active doit être détecté."""
        raw = self._get_raw(UNSAFE_FREEZE_AUTHORITY_ACCOUNT)
        result = parse_mint_account(raw)
        assert result["mint_authority"] is None
        assert result["freeze_authority"] is not None

    def test_supply_decoded_correctly(self):
        data = make_mint_account_data(supply=999_999_000_000, decimals=9)
        raw = decode_base64_account_data(data)
        result = parse_mint_account(raw)
        assert result["supply"] == 999_999_000_000
        assert result["decimals"] == 9
        assert result["supply_ui"] == pytest.approx(999.999, rel=1e-6)

    def test_raises_on_truncated_data(self):
        with pytest.raises(ValueError, match="trop courtes"):
            parse_mint_account(b"\x00" * 10)


# =============================================================================
# Tests : calculate_price_impact
# =============================================================================

class TestPriceImpact:
    def test_zero_liquidity(self):
        """Impact 100% si pas de liquidité."""
        assert calculate_price_impact(0, 100) == 1.0

    def test_small_trade_vs_large_pool(self):
        """$1000 trade sur pool $1M → impact très faible."""
        impact = calculate_price_impact(1_000_000, 1_000)
        assert impact < 0.002  # < 0.2%

    def test_large_trade_vs_small_pool(self):
        """$5000 trade sur pool $10k → impact significatif (≥20%)."""
        impact = calculate_price_impact(10_000, 5_000)
        assert impact >= 0.2  # ≥ 20%

    def test_equal_trade_and_pool(self):
        """Trade = liquidité → ~33% d'impact."""
        impact = calculate_price_impact(10_000, 10_000)
        assert impact == pytest.approx(10_000 / 30_000, rel=1e-6)


# =============================================================================
# Tests : short_address
# =============================================================================

class TestShortAddress:
    def test_shortens_long_address(self):
        addr = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
        short = short_address(addr, chars=4)
        # Les 4 derniers chars de l'adresse sont "1Mp8"
        assert short == "675k...1Mp8"
        assert len(short) < len(addr)

    def test_returns_full_if_short(self):
        addr = "abc"
        assert short_address(addr, chars=8) == addr

    def test_default_chars(self):
        addr = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
        short = short_address(addr)  # chars=8 par défaut
        assert "..." in short
        assert short.startswith(addr[:8])
        assert short.endswith(addr[-8:])


# =============================================================================
# Tests : ui_amount_to_raw / raw_to_ui_amount
# =============================================================================

class TestAmountConversions:
    def test_ui_to_raw(self):
        assert ui_amount_to_raw(1.5, 6) == 1_500_000
        assert ui_amount_to_raw(0.000001, 6) == 1

    def test_raw_to_ui(self):
        assert raw_to_ui_amount(1_500_000, 6) == pytest.approx(1.5)
        assert raw_to_ui_amount(1, 6) == pytest.approx(0.000001)

    def test_round_trip(self):
        original = 42.123456
        assert raw_to_ui_amount(ui_amount_to_raw(original, 6), 6) == pytest.approx(original, rel=1e-5)


# =============================================================================
# Tests : estimate_market_cap
# =============================================================================

class TestEstimateMarketCap:
    def test_basic_calculation(self):
        # 1 milliard de tokens à $0.00001 chacun = $10,000
        mcap = estimate_market_cap(1_000_000_000, 0.00001)
        assert mcap == pytest.approx(10_000.0)

    def test_zero_price(self):
        assert estimate_market_cap(1_000_000, 0.0) == 0.0
