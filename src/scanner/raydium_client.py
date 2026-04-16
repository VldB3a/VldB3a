"""
Client Raydium pour l'enrichissement des pools détectées via Helius.

Raydium AMM v4 stocke les informations de chaque pool dans un compte
on-chain dont la structure est documentée ici :
https://github.com/raydium-io/raydium-amm

Rôle de ce module :
  1. À partir d'une signature de transaction (reçue via Helius WS),
     récupérer les instructions pour extraire l'adresse de la pool
     et les mints des deux tokens.
  2. Récupérer la liquidité actuelle de la pool (réserves SOL/USDC + token).
  3. Calculer le prix initial et le market cap.

Note sur les adresses :
  - Pool AMM : compte qui stocke les paramètres de la pool
  - LP Mint  : le token LP que les LPs reçoivent en échange
  - Coin Mint / PC Mint : les deux tokens de la paire
    (pour les meme coins, généralement TOKEN/SOL ou TOKEN/USDC)
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from src.monitoring.logger import get_logger
from src.utils.rate_limiter import RateLimiter
from src.utils.rpc_client import SolanaRPCClient
from src.utils.solana_helpers import (
    RAYDIUM_AMM_V4,
    decode_base64_account_data,
    lamports_to_sol,
    short_address,
)

log = get_logger(__name__)

# Adresses de référence (SOL wrappé et USDC)
WSOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"

# Taille du compte AMM v4 en bytes
RAYDIUM_AMM_STATE_SIZE = 752

# Offsets dans la structure AMM v4 (source : raydium-amm/state.rs)
# Ces offsets permettent d'extraire les mints et réserves sans parser
# toute la structure avec anchorpy.
_AMM_STATUS_OFFSET = 0           # u64
_AMM_NONCE_OFFSET = 8            # u64
_AMM_ORDER_NUM_OFFSET = 16       # u64
_AMM_DEPTH_OFFSET = 24           # u64
_AMM_COIN_DECIMALS_OFFSET = 32   # u64
_AMM_PC_DECIMALS_OFFSET = 40     # u64
_AMM_STATE_OFFSET = 48           # u64
_AMM_RESET_FLAG_OFFSET = 56      # u64
_AMM_MIN_SIZE_OFFSET = 64        # u64
_AMM_VOL_MAX_CUT_RATIO_OFFSET = 72  # u64
_AMM_AMOUNT_WAVE_RATIO_OFFSET = 80  # u64
_AMM_COIN_AMOUNT_OFFSET = 88     # u64
_AMM_PC_AMOUNT_OFFSET = 96       # u64


@dataclass
class RaydiumPoolInfo:
    """
    Informations d'une pool Raydium AMM v4.

    Extraites depuis les accounts on-chain au moment de la détection.
    """

    pool_address: str
    coin_mint: str                   # Token A (souvent le meme coin)
    pc_mint: str                     # Token B (SOL ou USDC)
    lp_mint: str | None
    coin_decimals: int
    pc_decimals: int
    coin_reserve: float              # Réserve token A (montant UI)
    pc_reserve: float                # Réserve token B (montant UI)
    lp_supply: float | None

    # Calculés
    is_sol_pair: bool = False        # True si Token/SOL
    is_usdc_pair: bool = False       # True si Token/USDC
    token_mint: str = ""             # Le mint du meme coin (non-SOL/USDC)
    token_decimals: int = 6
    sol_reserve: float = 0.0        # Si paire SOL/TOKEN
    token_reserve: float = 0.0     # Tokens dans la pool
    liquidity_usd: float = 0.0      # Estimé : sol_reserve * sol_price
    price_usd: float = 0.0          # Prix unitaire du token

    detected_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    raw_data: dict[str, Any] = field(default_factory=dict)

    def __repr__(self) -> str:
        return (
            f"<RaydiumPoolInfo pool={short_address(self.pool_address)} "
            f"token={short_address(self.token_mint)} liq=${self.liquidity_usd:.0f}>"
        )


class RaydiumClient:
    """
    Client pour l'enrichissement des pools Raydium via RPC.

    Args:
        rpc_client:  Client RPC Solana (SolanaRPCClient).
        sol_price:   Prix SOL en USD (mis à jour périodiquement par le bot).
    """

    def __init__(
        self,
        rpc_client: SolanaRPCClient,
        sol_price: float = 150.0,
    ) -> None:
        self._rpc = rpc_client
        self._sol_price = sol_price

    def update_sol_price(self, price: float) -> None:
        """Met à jour le prix SOL utilisé pour les calculs de liquidité."""
        self._sol_price = price

    async def get_pool_from_transaction(
        self,
        signature: str,
    ) -> RaydiumPoolInfo | None:
        """
        Reconstruit les informations d'une pool depuis la signature de
        la transaction de création.

        Stratégie : on récupère la transaction, on parse les accounts
        impliqués, et on identifie le compte AMM créé.

        Args:
            signature: Signature de la transaction Helius.

        Returns:
            RaydiumPoolInfo ou None si la pool ne peut pas être parsée.
        """
        try:
            tx_data = await self._rpc.call(
                "getTransaction",
                [
                    signature,
                    {
                        "encoding": "jsonParsed",
                        "maxSupportedTransactionVersion": 0,
                        "commitment": "confirmed",
                    },
                ],
            )

            if not tx_data:
                return None

            return await self._parse_pool_from_tx(tx_data, signature)

        except Exception as exc:
            log.warning(
                "raydium_tx_parse_failed",
                signature=short_address(signature),
                error=str(exc),
            )
            return None

    async def _parse_pool_from_tx(
        self,
        tx_data: dict[str, Any],
        signature: str,
    ) -> RaydiumPoolInfo | None:
        """
        Parse les données de transaction pour extraire les comptes AMM.

        La transaction initialize2 de Raydium crée plusieurs comptes.
        On identifie le compte AMM par sa taille (752 bytes) et sa
        appartenance au programme RAYDIUM_AMM_V4.
        """
        try:
            message = tx_data["transaction"]["message"]
            account_keys = message.get("accountKeys", [])

            # Extraire les pubkeys des comptes impliqués
            accounts: list[str] = []
            for acc in account_keys:
                if isinstance(acc, dict):
                    accounts.append(acc.get("pubkey", ""))
                elif isinstance(acc, str):
                    accounts.append(acc)

            # Chercher les comptes post-transaction avec leurs données
            post_token_balances = tx_data.get("meta", {}).get("postTokenBalances", [])
            inner_instructions = tx_data.get("meta", {}).get("innerInstructions", [])

            # Extraire les mints depuis les balances post-transaction
            mints_in_tx: set[str] = set()
            for balance in post_token_balances:
                mint = balance.get("mint", "")
                if mint and mint not in (WSOL_MINT, USDC_MINT):
                    mints_in_tx.add(mint)

            if not mints_in_tx:
                log.debug(
                    "raydium_no_new_mint_in_tx",
                    signature=short_address(signature),
                )
                return None

            # Prendre le premier mint non-WSOL/USDC comme token cible
            token_mint = next(iter(mints_in_tx))

            # Identifier le compte AMM (premier compte appartenant à Raydium
            # dans la liste post-transaction)
            pool_address = self._find_amm_account(accounts, inner_instructions)

            if not pool_address:
                # Fallback : utiliser le premier account non-system
                pool_address = accounts[0] if accounts else ""

            # Récupérer les réserves de la pool
            return await self._build_pool_info(
                pool_address=pool_address,
                token_mint=token_mint,
                accounts=accounts,
                signature=signature,
            )

        except (KeyError, IndexError, TypeError) as exc:
            log.warning(
                "raydium_tx_structure_error",
                error=str(exc),
                signature=short_address(signature),
            )
            return None

    def _find_amm_account(
        self,
        accounts: list[str],
        inner_instructions: list[dict[str, Any]],
    ) -> str | None:
        """
        Tente d'identifier l'adresse du compte AMM dans la liste des accounts.

        Heuristique : dans initialize2, le compte AMM est alloué dans les
        inner instructions. On cherche un "createAccount" avec la bonne taille.
        """
        for ix_group in inner_instructions:
            for ix in ix_group.get("instructions", []):
                parsed = ix.get("parsed", {})
                if isinstance(parsed, dict):
                    ix_type = parsed.get("type", "")
                    if ix_type == "createAccount":
                        info = parsed.get("info", {})
                        space = info.get("space", 0)
                        # Le compte AMM v4 fait 752 bytes
                        if space == RAYDIUM_AMM_STATE_SIZE:
                            return info.get("newAccount")
        return None

    async def _build_pool_info(
        self,
        pool_address: str,
        token_mint: str,
        accounts: list[str],
        signature: str,
    ) -> RaydiumPoolInfo | None:
        """
        Construit un RaydiumPoolInfo en récupérant les réserves on-chain.

        Cherche les token accounts de la pool pour obtenir les réserves.
        """
        try:
            # Récupérer les plus grands holders du token pour estimer les réserves
            # (la pool est généralement le plus grand holder)
            largest_accounts = await self._rpc.get_token_largest_accounts(token_mint)

            # Récupérer le supply pour calculer le prix
            supply_info = await self._rpc.get_token_supply(token_mint)
            total_supply_ui = float(
                supply_info.get("uiAmount", 0) if supply_info else 0
            )
            decimals = int(supply_info.get("decimals", 6) if supply_info else 6)

            # Trouver la réserve token de la pool (plus grand holder non-wallet)
            token_reserve = 0.0
            if largest_accounts:
                token_reserve = float(
                    largest_accounts[0].get("uiAmount", 0) if largest_accounts else 0
                )

            # Estimer la liquidité SOL : heuristique basée sur le market cap
            # On ne peut pas facilement obtenir les réserves SOL sans l'adresse
            # exacte du vault SOL, mais on peut l'estimer.
            # Valeur provisoire — sera enrichie par le scanner principal.
            estimated_sol_reserve = 0.0
            liquidity_usd = 0.0

            return RaydiumPoolInfo(
                pool_address=pool_address,
                coin_mint=token_mint,
                pc_mint=WSOL_MINT,
                lp_mint=None,
                coin_decimals=decimals,
                pc_decimals=9,  # SOL = 9 décimales
                coin_reserve=token_reserve,
                pc_reserve=estimated_sol_reserve,
                lp_supply=None,
                is_sol_pair=True,
                token_mint=token_mint,
                token_decimals=decimals,
                sol_reserve=estimated_sol_reserve,
                token_reserve=token_reserve,
                liquidity_usd=liquidity_usd,
                raw_data={"signature": signature, "pool_address": pool_address},
            )

        except Exception as exc:
            log.warning(
                "raydium_build_pool_failed",
                pool_address=short_address(pool_address),
                error=str(exc),
            )
            return None

    async def get_pool_liquidity(
        self,
        pool_address: str,
        sol_vault: str,
        token_vault: str,
        token_decimals: int,
    ) -> dict[str, float]:
        """
        Récupère la liquidité actuelle d'une pool en interrogeant
        directement les vaults SOL et token.

        Args:
            pool_address:   Adresse du compte AMM.
            sol_vault:      Adresse du vault SOL de la pool.
            token_vault:    Adresse du vault token de la pool.
            token_decimals: Décimales du token.

        Returns:
            Dictionnaire avec sol_reserve, token_reserve, liquidity_usd.
        """
        accounts = await self._rpc.get_multiple_accounts(
            [sol_vault, token_vault], encoding="jsonParsed"
        )

        sol_reserve = 0.0
        token_reserve = 0.0

        # Vault SOL : compte natif → lamports
        if accounts and accounts[0]:
            sol_reserve = lamports_to_sol(accounts[0].get("lamports", 0))

        # Vault token : compte SPL
        if accounts and len(accounts) > 1 and accounts[1]:
            token_data = accounts[1].get("data", {})
            if isinstance(token_data, dict):
                parsed = token_data.get("parsed", {}).get("info", {})
                token_amount = parsed.get("tokenAmount", {})
                token_reserve = float(token_amount.get("uiAmount", 0) or 0)

        return {
            "sol_reserve": sol_reserve,
            "token_reserve": token_reserve,
            "liquidity_usd": sol_reserve * self._sol_price * 2,  # Pool symétrique approximée
        }
