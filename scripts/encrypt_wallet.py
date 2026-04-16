"""
Script de chiffrement de la clé privée du wallet.

Ce script prend une clé privée Solana en entrée (base58 ou bytes hex)
et la chiffre avec AES-256-GCM en demandant une passphrase interactive.

Le fichier chiffré .wallet.enc est ensuite lu au démarrage du bot
via src/utils/wallet.py.

Usage :
    # Depuis une clé privée base58 (format Phantom/Solflare)
    python scripts/encrypt_wallet.py --format base58

    # Depuis un fichier JSON keypair (format Solana CLI)
    python scripts/encrypt_wallet.py --format json --input ~/.config/solana/id.json

    # Spécifier le fichier de sortie
    python scripts/encrypt_wallet.py --output /secure/path/.wallet.enc

Sécurité :
    - La clé privée n'est JAMAIS écrite sur le disque en clair
    - La passphrase est demandée deux fois pour confirmation
    - Le fichier .wallet.enc doit être ajouté au .gitignore
"""

from __future__ import annotations

import argparse
import getpass
import json
import sys
from pathlib import Path

import base58 as b58

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.wallet import encrypt_private_key


def _read_keypair_from_json(json_path: str) -> bytes:
    """
    Lit une clé privée depuis un fichier JSON Solana CLI.

    Format : [byte0, byte1, ..., byte63] (64 bytes total)
    Les 32 premiers bytes = seed, les 32 derniers = public key
    """
    with open(json_path) as f:
        data = json.load(f)
    if not isinstance(data, list) or len(data) != 64:
        raise ValueError(
            f"Format JSON invalide : attendu une liste de 64 entiers, "
            f"trouvé {type(data).__name__} de longueur {len(data) if isinstance(data, list) else '?'}"
        )
    return bytes(data)


def _read_keypair_from_base58(private_key_b58: str) -> bytes:
    """
    Décode une clé privée base58.

    Solana Phantom exporte les clés privées en base58.
    La longueur peut être 32 bytes (seed) ou 64 bytes (keypair complet).
    """
    decoded = b58.b58decode(private_key_b58)
    if len(decoded) not in (32, 64):
        raise ValueError(
            f"Longueur de clé invalide : {len(decoded)} bytes "
            f"(attendu 32 ou 64)"
        )
    return decoded


def main() -> None:
    parser = argparse.ArgumentParser(description="Chiffre la clé privée du wallet")
    parser.add_argument(
        "--format",
        choices=["base58", "json"],
        default="base58",
        help="Format de la clé privée en entrée",
    )
    parser.add_argument(
        "--input",
        default=None,
        help="Fichier keypair JSON (si --format json)",
    )
    parser.add_argument(
        "--output",
        default=".wallet.enc",
        help="Fichier chiffré de sortie (défaut : .wallet.enc)",
    )
    args = parser.parse_args()

    print("\n=== Chiffrement du wallet Solana ===\n")

    # Lire la clé privée
    if args.format == "json":
        if not args.input:
            print("Erreur : --input requis avec --format json", file=sys.stderr)
            sys.exit(1)
        try:
            private_key = _read_keypair_from_json(args.input)
            print(f"✓ Clé privée lue depuis {args.input} ({len(private_key)} bytes)")
        except Exception as exc:
            print(f"Erreur lecture JSON : {exc}", file=sys.stderr)
            sys.exit(1)

    else:  # base58
        raw = getpass.getpass("Entrez votre clé privée base58 : ").strip()
        if not raw:
            print("Clé privée vide.", file=sys.stderr)
            sys.exit(1)
        try:
            private_key = _read_keypair_from_base58(raw)
            print(f"✓ Clé privée décodée ({len(private_key)} bytes)")
        except Exception as exc:
            print(f"Erreur décodage base58 : {exc}", file=sys.stderr)
            sys.exit(1)

    # Demander et confirmer la passphrase
    while True:
        passphrase = getpass.getpass("\nChoisissez une passphrase de chiffrement : ")
        if len(passphrase) < 12:
            print("Passphrase trop courte (minimum 12 caractères). Recommencez.")
            continue
        confirm = getpass.getpass("Confirmez la passphrase : ")
        if passphrase != confirm:
            print("Les passphrases ne correspondent pas. Recommencez.")
            continue
        break

    # Chiffrer et sauvegarder
    try:
        encrypted = encrypt_private_key(private_key, passphrase)
        output_path = Path(args.output)
        output_path.write_bytes(encrypted)
        # Restreindre les permissions (lecture/écriture propriétaire uniquement)
        output_path.chmod(0o600)
        print(f"\n✓ Wallet chiffré sauvegardé : {output_path}")
        print(f"  Taille : {len(encrypted)} bytes")
        print(f"  Permissions : 600 (lecture/écriture propriétaire uniquement)")
        print(f"\n  → Ajoutez '{output_path}' à votre .gitignore si ce n'est pas fait.")
        print(f"  → NE partagez JAMAIS ce fichier ni votre passphrase.\n")
    except Exception as exc:
        print(f"Erreur chiffrement : {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
