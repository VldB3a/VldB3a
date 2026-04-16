"""
Fonctions utilitaires pour l'interaction avec Solana.

Ce module fournit des helpers purs (sans I/O async) pour :
- Valider et manipuler les public keys
- Parser les données de comptes SPL Token
- Décoder les structures de données Raydium/Pump.fun
- Calculer des métriques de base (market cap, liquidité estimée)
"""

from __future__ import annotations

import base64
import struct
from typing import Any

import base58


# =============================================================================
# Constantes d'adresses de programmes Solana
# =============================================================================

SPL_TOKEN_PROGRAM = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
WSOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
ASSOCIATED_TOKEN_PROGRAM = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJe1bRS"
SYSTEM_PROGRAM = "11111111111111111111111111111111"
RAYDIUM_AMM_V4 = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
PUMP_FUN_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"

# Taille d'un compte SPL Mint en bytes
SPL_MINT_ACCOUNT_SIZE = 82

# Offsets dans la structure d'un compte SPL Mint
# Voir : https://github.com/solana-labs/solana-program-library/blob/master/token/program/src/state.rs
_MINT_MINT_AUTHORITY_OPTION_OFFSET = 0    # 4 bytes (COption: 0 = None, 1 = Some)
_MINT_MINT_AUTHORITY_OFFSET = 4           # 32 bytes
_MINT_SUPPLY_OFFSET = 36                  # 8 bytes (u64, little-endian)
_MINT_DECIMALS_OFFSET = 44                # 1 byte
_MINT_IS_INITIALIZED_OFFSET = 45          # 1 byte
_MINT_FREEZE_AUTHORITY_OPTION_OFFSET = 46 # 4 bytes (COption)
_MINT_FREEZE_AUTHORITY_OFFSET = 50        # 32 bytes


def is_valid_pubkey(pubkey: str) -> bool:
    """
    Vérifie qu'une chaîne est une public key Solana valide (base58, 32 bytes).

    Args:
        pubkey: Chaîne à valider.

    Returns:
        True si la pubkey est valide.
    """
    try:
        decoded = base58.b58decode(pubkey)
        return len(decoded) == 32
    except Exception:
        return False


def pubkey_to_bytes(pubkey: str) -> bytes:
    """Décode une pubkey base58 en bytes."""
    return base58.b58decode(pubkey)


def bytes_to_pubkey(data: bytes) -> str:
    """Encode des bytes en pubkey base58."""
    return base58.b58encode(data).decode("ascii")


def decode_base64_account_data(data: list[Any] | str) -> bytes:
    """
    Décode les données d'un compte retournées par getAccountInfo.

    Le RPC Solana retourne les données sous forme [base64_string, "base64"]
    ou directement comme chaîne base64.

    Args:
        data: Champ `data` de la réponse getAccountInfo.

    Returns:
        Bytes bruts du compte.
    """
    if isinstance(data, list) and len(data) >= 1:
        return base64.b64decode(data[0])
    if isinstance(data, str):
        return base64.b64decode(data)
    raise ValueError(f"Format de données inattendu : {type(data)}")


def parse_mint_account(raw_data: bytes) -> dict[str, Any]:
    """
    Parse la structure d'un compte SPL Token Mint.

    Extrait les informations clés pour les checks anti-rug :
    - mint_authority (None si révoquée)
    - freeze_authority (None si révoquée)
    - supply
    - decimals

    Args:
        raw_data: Bytes bruts du compte (82 bytes minimum).

    Returns:
        Dictionnaire avec les champs du mint.

    Raises:
        ValueError: Si les données sont trop courtes ou invalides.
    """
    if len(raw_data) < SPL_MINT_ACCOUNT_SIZE:
        raise ValueError(
            f"Données mint trop courtes : {len(raw_data)} bytes "
            f"(attendu {SPL_MINT_ACCOUNT_SIZE})"
        )

    # Mint authority (COption<Pubkey>)
    mint_auth_option = struct.unpack_from("<I", raw_data, _MINT_MINT_AUTHORITY_OPTION_OFFSET)[0]
    if mint_auth_option == 1:
        mint_auth_bytes = raw_data[_MINT_MINT_AUTHORITY_OFFSET:_MINT_MINT_AUTHORITY_OFFSET + 32]
        mint_authority: str | None = bytes_to_pubkey(mint_auth_bytes)
    else:
        mint_authority = None

    # Supply (u64 little-endian)
    supply = struct.unpack_from("<Q", raw_data, _MINT_SUPPLY_OFFSET)[0]

    # Decimals (u8)
    decimals = raw_data[_MINT_DECIMALS_OFFSET]

    # Freeze authority (COption<Pubkey>)
    freeze_auth_option = struct.unpack_from("<I", raw_data, _MINT_FREEZE_AUTHORITY_OPTION_OFFSET)[0]
    if freeze_auth_option == 1:
        freeze_auth_bytes = raw_data[_MINT_FREEZE_AUTHORITY_OFFSET:_MINT_FREEZE_AUTHORITY_OFFSET + 32]
        freeze_authority: str | None = bytes_to_pubkey(freeze_auth_bytes)
    else:
        freeze_authority = None

    return {
        "mint_authority": mint_authority,           # None = révoquée ✓
        "freeze_authority": freeze_authority,        # None = révoquée ✓
        "supply": supply,                            # unités brutes
        "supply_ui": supply / (10 ** decimals),      # montant lisible
        "decimals": decimals,
        "is_initialized": bool(raw_data[_MINT_IS_INITIALIZED_OFFSET]),
    }


def lamports_to_sol(lamports: int) -> float:
    """Convertit des lamports en SOL."""
    return lamports / 1_000_000_000


def sol_to_lamports(sol: float) -> int:
    """Convertit des SOL en lamports."""
    return int(sol * 1_000_000_000)


def ui_amount_to_raw(amount: float, decimals: int) -> int:
    """Convertit un montant lisible en unités brutes (avec les décimales)."""
    return int(amount * (10 ** decimals))


def raw_to_ui_amount(raw: int, decimals: int) -> float:
    """Convertit des unités brutes en montant lisible."""
    return raw / (10 ** decimals)


def calculate_price_impact(
    liquidity_usd: float,
    trade_size_usd: float,
) -> float:
    """
    Estime le price impact (slippage) d'un trade sur un AMM constant product.

    Formule simplifiée : impact ≈ trade_size / (2 * liquidity)
    (approximation valide pour les petits trades relativement à la pool)

    Args:
        liquidity_usd: Liquidité totale de la pool en USD.
        trade_size_usd: Taille du trade en USD.

    Returns:
        Price impact estimé en fraction (ex: 0.03 = 3%).
    """
    if liquidity_usd <= 0:
        return 1.0  # 100% d'impact = pas de liquidité
    return trade_size_usd / (2 * liquidity_usd + trade_size_usd)


def estimate_market_cap(
    supply_ui: float,
    price_usd: float,
) -> float:
    """
    Calcule le market cap entièrement dilué (FDV).

    Args:
        supply_ui:  Supply totale en montant lisible.
        price_usd:  Prix du token en USD.

    Returns:
        FDV en USD.
    """
    return supply_ui * price_usd


def short_address(pubkey: str, chars: int = 8) -> str:
    """
    Retourne une version abrégée d'une adresse pour les logs.

    Ex: "675kPX...TU1Mp8"

    Args:
        pubkey: Adresse complète.
        chars:  Nombre de caractères à conserver de chaque côté.

    Returns:
        Adresse abrégée.
    """
    if len(pubkey) <= chars * 2 + 2:
        return pubkey
    return f"{pubkey[:chars]}...{pubkey[-chars:]}"
