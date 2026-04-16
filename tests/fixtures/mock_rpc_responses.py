"""
Réponses RPC figées pour les tests.

Toutes les données ici sont fictives et ne correspondent
à aucun token ou pool réel sur Solana mainnet.
"""

from __future__ import annotations

import base64
import struct

from src.utils.solana_helpers import WSOL_MINT

# Mint fictif pour les tests
FAKE_MINT = "FaKeMiNt11111111111111111111111111111111111"
FAKE_POOL = "FaKePoOL11111111111111111111111111111111111"
FAKE_DEV_WALLET = "DevWaLLeT1111111111111111111111111111111111"
FAKE_SIGNATURE = "FaKeSiGnAtUrE" + "1" * 75


def make_mint_account_data(
    mint_authority: bytes | None = None,
    freeze_authority: bytes | None = None,
    supply: int = 1_000_000_000_000,
    decimals: int = 6,
) -> list:
    """
    Construit des données de compte SPL Mint encodées en base64.

    Format : [base64_string, "base64"] comme retourné par getAccountInfo.

    Args:
        mint_authority:   32 bytes ou None (authority révoquée).
        freeze_authority: 32 bytes ou None (authority révoquée).
        supply:           Supply en unités brutes.
        decimals:         Nombre de décimales.
    """
    data = bytearray(82)

    # Mint authority (COption<Pubkey>)
    if mint_authority is not None:
        struct.pack_into("<I", data, 0, 1)   # COption::Some
        data[4:36] = mint_authority
    else:
        struct.pack_into("<I", data, 0, 0)   # COption::None

    # Supply (u64 little-endian)
    struct.pack_into("<Q", data, 36, supply)

    # Decimals
    data[44] = decimals

    # Is initialized
    data[45] = 1

    # Freeze authority (COption<Pubkey>)
    if freeze_authority is not None:
        struct.pack_into("<I", data, 46, 1)  # COption::Some
        data[50:82] = freeze_authority
    else:
        struct.pack_into("<I", data, 46, 0)  # COption::None

    return [base64.b64encode(bytes(data)).decode("ascii"), "base64"]


# Compte Mint SAIN (authorities révoquées)
SAFE_MINT_ACCOUNT = {
    "data": make_mint_account_data(
        mint_authority=None,    # révoquée ✓
        freeze_authority=None,  # révoquée ✓
        supply=1_000_000_000_000_000,
        decimals=6,
    ),
    "executable": False,
    "lamports": 1_461_600,
    "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "rentEpoch": 0,
}

# Compte Mint DANGEREUX (mint authority active → dev peut mint à l'infini)
UNSAFE_MINT_AUTHORITY_ACCOUNT = {
    "data": make_mint_account_data(
        mint_authority=b"\x01" * 32,   # authority active ✗
        freeze_authority=None,
        supply=1_000_000_000_000_000,
        decimals=6,
    ),
    "executable": False,
    "lamports": 1_461_600,
    "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "rentEpoch": 0,
}

# Compte Mint avec freeze authority active
UNSAFE_FREEZE_AUTHORITY_ACCOUNT = {
    "data": make_mint_account_data(
        mint_authority=None,
        freeze_authority=b"\x02" * 32,  # freeze authority active ✗
        supply=1_000_000_000_000_000,
        decimals=6,
    ),
    "executable": False,
    "lamports": 1_461_600,
    "owner": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "rentEpoch": 0,
}


def make_token_supply_response(
    supply: int = 1_000_000_000_000_000,
    decimals: int = 6,
) -> dict:
    ui_amount = supply / (10 ** decimals)
    return {
        "amount": str(supply),
        "decimals": decimals,
        "uiAmount": ui_amount,
        "uiAmountString": f"{ui_amount:.0f}",
    }


def make_largest_accounts_response(
    top_holder_pct: float = 0.10,
    second_holder_pct: float = 0.05,
    supply: int = 1_000_000_000_000_000,
    decimals: int = 6,
) -> list[dict]:
    """Génère une liste de holders simulés."""
    return [
        {
            "address": f"HoLder{i}1111111111111111111111111111111111",
            "amount": str(int(supply * pct)),
            "decimals": decimals,
            "uiAmount": supply * pct / (10 ** decimals),
            "uiAmountString": f"{supply * pct / (10 ** decimals):.0f}",
        }
        for i, pct in enumerate([top_holder_pct, second_holder_pct, 0.03, 0.02, 0.02, 0.01, 0.01, 0.01, 0.01, 0.01])
    ]


# Réponse WebSocket Helius pour une nouvelle pool Raydium
HELIUS_WS_RAYDIUM_NEW_POOL = {
    "jsonrpc": "2.0",
    "method": "logsNotification",
    "params": {
        "result": {
            "context": {"slot": 300_000_000},
            "value": {
                "signature": FAKE_SIGNATURE,
                "err": None,
                "logs": [
                    f"Program {WSOL_MINT} invoke [1]",
                    "Program log: Instruction: Transfer",
                    "Program 675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8 invoke [1]",
                    "Program log: Instruction: initialize2",
                    "Program 675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8 success",
                ],
            },
        },
        "subscription": 42,
    },
}

# Réponse WebSocket Helius pour un nouveau token Pump.fun
HELIUS_WS_PUMPFUN_CREATE = {
    "jsonrpc": "2.0",
    "method": "logsNotification",
    "params": {
        "result": {
            "context": {"slot": 300_000_001},
            "value": {
                "signature": "PuMpFuNSiGnAtUrE" + "1" * 72,
                "err": None,
                "logs": [
                    "Program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P invoke [1]",
                    "Program log: Instruction: Create",
                    "Program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P success",
                ],
            },
        },
        "subscription": 43,
    },
}

# Réponse API Pump.fun pour un token récent
PUMPFUN_TOKEN_RESPONSE = {
    "mint": FAKE_MINT,
    "name": "Fake Token",
    "symbol": "FAKE",
    "description": "A fake token for testing",
    "image_uri": "https://example.com/image.png",
    "created_timestamp": 1_700_000_000_000,  # timestamp ms
    "market_cap": 100.0,                      # SOL
    "usd_market_cap": 15_000.0,              # USD
    "virtual_sol_reserves": 85_000_000_000,  # 85 SOL en lamports
    "virtual_token_reserves": 800_000_000_000_000,
    "total_supply": 1_000_000_000_000_000,
    "complete": False,
    "raydium_pool": None,
    "creator": FAKE_DEV_WALLET,
    "nsfw": False,
    "king_of_the_hill_timestamp": None,
}

# Token Pump.fun déjà migré vers Raydium (mint valide 44 chars base58)
PUMPFUN_TOKEN_MIGRATED = {
    **PUMPFUN_TOKEN_RESPONSE,
    "mint": "MiGrAtEdMiNt1111111111111111111111111111111",
    "complete": True,
    "raydium_pool": FAKE_POOL,
}
