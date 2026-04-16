"""
Script d'initialisation de la base de données SQLite.

Lance ce script une fois avant le premier démarrage du bot.
Il crée toutes les tables avec le schéma défini dans src/storage/models.py.

Usage :
    python scripts/setup_db.py
    python scripts/setup_db.py --db-path data/custom.db
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

# Ajouter le répertoire racine au PYTHONPATH
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.storage.database import Database


async def setup(db_path: str) -> None:
    db = Database(path=db_path, echo_sql=True)
    await db.init()
    print(f"\n✓ Base de données initialisée : {db_path}")
    await db.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Initialise la base de données du bot")
    parser.add_argument(
        "--db-path",
        default="data/trading_bot.db",
        help="Chemin du fichier SQLite (défaut : data/trading_bot.db)",
    )
    args = parser.parse_args()
    asyncio.run(setup(args.db_path))


if __name__ == "__main__":
    main()
