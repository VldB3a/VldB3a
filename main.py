"""
Point d'entrée du Solana Meme Bot.

Usage :
    # Mode paper trading (défaut — TOUJOURS démarrer ici)
    python main.py

    # Mode paper trading explicite
    python main.py --paper

    # Mode live (nécessite confirmation interactive)
    python main.py --live

    # Config custom
    python main.py --config /path/to/config.yaml

Options :
    --live    Active le mode trading réel (désactivé par défaut).
              Demande une confirmation interactive avant de démarrer.
    --paper   Mode paper trading (défaut).
    --config  Chemin vers le fichier de configuration YAML.
    --help    Affiche ce message.

Sécurité :
    Le mode live NE peut PAS être activé sans le flag --live explicite.
    Une confirmation textuelle supplémentaire est demandée.
    La clé privée est chargée depuis un fichier chiffré (.wallet.enc).
"""

from __future__ import annotations

import argparse
import asyncio
import sys


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Solana Meme Bot — trading automatisé avec protection anti-rug",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )

    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--live",
        action="store_true",
        default=False,
        help="Active le mode trading réel (demande confirmation interactive)",
    )
    mode_group.add_argument(
        "--paper",
        action="store_true",
        default=False,
        help="Mode paper trading (simulation sans fonds réels) — défaut",
    )

    parser.add_argument(
        "--config",
        type=str,
        default="config/config.yaml",
        help="Chemin vers le fichier de configuration YAML (défaut : config/config.yaml)",
    )

    return parser.parse_args()


def _confirm_live_mode() -> bool:
    """
    Demande une double confirmation avant d'activer le mode live.

    Returns:
        True si l'utilisateur a confirmé, False sinon.
    """
    print("\n" + "=" * 60)
    print("  ⚠️  MODE LIVE DEMANDÉ — TRADING AVEC FONDS RÉELS")
    print("=" * 60)
    print(
        "\nAvertissements :\n"
        "  - Ce bot va effectuer des transactions avec de vrais SOL\n"
        "  - Les meme coins sont EXTRÊMEMENT risqués\n"
        "  - Une perte totale est possible malgré les protections\n"
        "  - Assurez-vous d'avoir testé en mode paper en premier\n"
    )

    confirm1 = input("Tapez 'LIVE' pour confirmer : ").strip()
    if confirm1 != "LIVE":
        print("Confirmation incorrecte. Démarrage en mode PAPER à la place.")
        return False

    confirm2 = input("Confirmez une seconde fois en tapant 'JE CONFIRME' : ").strip()
    if confirm2 != "JE CONFIRME":
        print("Confirmation incorrecte. Démarrage en mode PAPER à la place.")
        return False

    print("\nMode live activé. Démarrage dans 3 secondes... (Ctrl+C pour annuler)")
    import time
    time.sleep(3)
    return True


async def _main() -> None:
    args = _parse_args()

    # Déterminer le mode
    live_mode = False
    if args.live:
        live_mode = _confirm_live_mode()

    paper_mode = not live_mode

    # Import ici pour que les erreurs de config soient lisibles
    from src.bot import SolanaMemBot

    bot = SolanaMemBot(
        config_path=args.config,
        live_mode=live_mode,
        paper_mode=paper_mode,
    )

    await bot.run()


if __name__ == "__main__":
    try:
        asyncio.run(_main())
    except KeyboardInterrupt:
        print("\nBot arrêté par l'utilisateur.")
        sys.exit(0)
