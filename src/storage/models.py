"""
Modèles de données SQLAlchemy pour le stockage local.

Tables :
  - detected_tokens  : tokens détectés par le scanner (avant analyse)
  - safety_reports   : résultats d'analyse anti-rug par token
  - trades           : historique des trades (paper + live)
  - positions        : positions actuellement ouvertes
  - dev_blacklist    : wallets de développeurs ayant déjà ruggé
  - scanner_events   : log brut des événements WebSocket/polling
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    DateTime,
    Float,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Classe de base pour tous les modèles SQLAlchemy."""
    pass


class DetectedToken(Base):
    """
    Token nouvellement détecté par le scanner.

    Représente l'état brut d'un token au moment de sa détection,
    avant tout scoring anti-rug.
    """

    __tablename__ = "detected_tokens"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    # Identifiants
    mint: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    pool_address: Mapped[str | None] = mapped_column(String(64), index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False)  # "helius_ws" | "pumpfun" | "raydium"

    # Metadata du token
    symbol: Mapped[str | None] = mapped_column(String(32))
    name: Mapped[str | None] = mapped_column(String(128))
    decimals: Mapped[int | None] = mapped_column(Integer)

    # Liquidité au moment de la détection
    liquidity_usd: Mapped[float | None] = mapped_column(Float)
    market_cap_usd: Mapped[float | None] = mapped_column(Float)
    initial_price_usd: Mapped[float | None] = mapped_column(Float)

    # Timestamps
    detected_at: Mapped[datetime] = mapped_column(
        DateTime, default=func.now(), nullable=False
    )
    pool_created_at: Mapped[datetime | None] = mapped_column(DateTime)

    # Statut de traitement
    analysis_status: Mapped[str] = mapped_column(
        String(32), default="pending"
    )  # pending | analyzing | scored | skipped | error

    def __repr__(self) -> str:
        return f"<DetectedToken mint={self.mint[:8]}... source={self.source}>"


class SafetyReport(Base):
    """
    Rapport d'analyse anti-rug pour un token.

    Stocke le score global et le détail de chaque check effectué.
    Un token peut avoir plusieurs rapports dans le temps (re-checks).
    """

    __tablename__ = "safety_reports"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    mint: Mapped[str] = mapped_column(String(64), nullable=False, index=True)

    # Score global (0–100, plus élevé = plus sûr)
    safety_score: Mapped[float] = mapped_column(Float, nullable=False)
    passed: Mapped[bool] = mapped_column(Boolean, nullable=False)

    # Résultats des checks bloquants
    mint_authority_revoked: Mapped[bool | None] = mapped_column(Boolean)
    freeze_authority_revoked: Mapped[bool | None] = mapped_column(Boolean)
    lp_burned_or_locked: Mapped[bool | None] = mapped_column(Boolean)
    honeypot_check_passed: Mapped[bool | None] = mapped_column(Boolean)

    # Métriques de distribution
    top10_holders_pct: Mapped[float | None] = mapped_column(Float)
    dev_wallet_pct: Mapped[float | None] = mapped_column(Float)
    unique_holders: Mapped[int | None] = mapped_column(Integer)
    sniper_ratio: Mapped[float | None] = mapped_column(Float)

    # Métriques de liquidité
    liquidity_usd: Mapped[float | None] = mapped_column(Float)
    liq_to_mcap_ratio: Mapped[float | None] = mapped_column(Float)
    slippage_1k_usd: Mapped[float | None] = mapped_column(Float)

    # Détail JSON des checks (pour audit complet)
    checks_detail_json: Mapped[str | None] = mapped_column(Text)

    # Raison du rejet si passed=False
    rejection_reason: Mapped[str | None] = mapped_column(Text)

    analyzed_at: Mapped[datetime] = mapped_column(
        DateTime, default=func.now(), nullable=False
    )

    def __repr__(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return f"<SafetyReport mint={self.mint[:8]}... score={self.safety_score:.1f} {status}>"


class Trade(Base):
    """
    Enregistrement d'un trade (paper ou live).

    Couvre l'intégralité du cycle de vie d'une position :
    de l'entrée (achat) à la sortie complète (ventes en paliers incluses).
    """

    __tablename__ = "trades"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    mint: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    trade_type: Mapped[str] = mapped_column(String(8), nullable=False)  # "buy" | "sell"
    mode: Mapped[str] = mapped_column(String(8), nullable=False)        # "paper" | "live"

    # Montants
    amount_sol: Mapped[float] = mapped_column(Float, nullable=False)
    amount_token: Mapped[float] = mapped_column(Float, nullable=False)
    price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    slippage_actual_bps: Mapped[float | None] = mapped_column(Float)

    # Frais
    fee_sol: Mapped[float] = mapped_column(Float, default=0.0)
    priority_fee_sol: Mapped[float] = mapped_column(Float, default=0.0)

    # Contexte de la décision
    safety_score: Mapped[float | None] = mapped_column(Float)
    entry_reason: Mapped[str | None] = mapped_column(Text)   # JSON
    exit_reason: Mapped[str | None] = mapped_column(Text)    # JSON

    # Signature de transaction (None en paper trading)
    tx_signature: Mapped[str | None] = mapped_column(String(128))
    tx_status: Mapped[str | None] = mapped_column(String(16))  # "confirmed" | "failed" | "simulated"

    executed_at: Mapped[datetime] = mapped_column(
        DateTime, default=func.now(), nullable=False
    )

    def __repr__(self) -> str:
        return (
            f"<Trade {self.trade_type.upper()} mint={self.mint[:8]}... "
            f"sol={self.amount_sol:.4f} mode={self.mode}>"
        )


class Position(Base):
    """
    Position actuellement ouverte (paper ou live).

    Mise à jour en temps réel pendant le monitoring.
    Supprimée (ou archivée) à la fermeture complète.
    """

    __tablename__ = "positions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    mint: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)  # "paper" | "live"

    # Taille initiale
    entry_price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    entry_sol: Mapped[float] = mapped_column(Float, nullable=False)
    token_amount: Mapped[float] = mapped_column(Float, nullable=False)
    remaining_token_pct: Mapped[float] = mapped_column(Float, default=100.0)  # % restant

    # Prix de référence pour les stops
    stop_loss_price_usd: Mapped[float] = mapped_column(Float, nullable=False)
    highest_price_usd: Mapped[float] = mapped_column(Float, nullable=False)  # pour trailing stop
    current_price_usd: Mapped[float | None] = mapped_column(Float)

    # Suivi des take-profits atteints
    tp1_triggered: Mapped[bool] = mapped_column(Boolean, default=False)
    tp2_triggered: Mapped[bool] = mapped_column(Boolean, default=False)
    trailing_active: Mapped[bool] = mapped_column(Boolean, default=False)

    # Safety score au dernier re-check
    last_safety_score: Mapped[float | None] = mapped_column(Float)
    last_recheck_at: Mapped[datetime | None] = mapped_column(DateTime)

    opened_at: Mapped[datetime] = mapped_column(
        DateTime, default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=func.now(), onupdate=func.now(), nullable=False
    )

    def __repr__(self) -> str:
        return (
            f"<Position mint={self.mint[:8]}... entry={self.entry_price_usd:.6f} "
            f"remaining={self.remaining_token_pct:.0f}%>"
        )


class DevBlacklist(Base):
    """
    Wallets de développeurs blacklistés (ayant déjà ruggé).

    Alimentée automatiquement quand un rug pull est détecté
    (si blacklist_auto_rug_devs = true dans config).
    """

    __tablename__ = "dev_blacklist"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    wallet: Mapped[str] = mapped_column(String(64), unique=True, nullable=False, index=True)
    reason: Mapped[str | None] = mapped_column(Text)
    rug_token_mint: Mapped[str | None] = mapped_column(String(64))
    added_at: Mapped[datetime] = mapped_column(
        DateTime, default=func.now(), nullable=False
    )

    def __repr__(self) -> str:
        return f"<DevBlacklist wallet={self.wallet[:8]}...>"


class ScannerEvent(Base):
    """
    Log brut des événements détectés par le scanner.

    Conserve tous les événements reçus (même ceux filtrés)
    pour audit et débogage.
    """

    __tablename__ = "scanner_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False)  # "helius_ws" | "pumpfun" | "raydium"
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    mint: Mapped[str | None] = mapped_column(String(64), index=True)
    raw_data_json: Mapped[str | None] = mapped_column(Text)
    filtered_reason: Mapped[str | None] = mapped_column(Text)  # None = pas filtré
    received_at: Mapped[datetime] = mapped_column(
        DateTime, default=func.now(), nullable=False
    )

    def __repr__(self) -> str:
        return f"<ScannerEvent source={self.source} type={self.event_type}>"
