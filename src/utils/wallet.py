"""
Gestion sécurisée du wallet Solana.

Stratégie de sécurité (deux modes) :
  1. Mode local (développement) :
     La clé privée est stockée dans un fichier chiffré AES-256-GCM.
     La passphrase est demandée de manière interactive au démarrage.

  2. Mode VPS (production) :
     La passphrase peut optionnellement être fournie via une variable
     d'environnement WALLET_PASSPHRASE (moins sûr, mais pratique pour
     les déploiements automatisés).

Le fichier .wallet.enc est généré par scripts/encrypt_wallet.py.
La clé privée en clair ne réside EN AUCUN CAS dans le code ni dans .env.

Format du fichier chiffré :
  [salt (16 bytes)] [nonce (12 bytes)] [ciphertext + tag (variable)]
"""

from __future__ import annotations

import getpass
import os
from pathlib import Path
from typing import TYPE_CHECKING

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt

from src.monitoring.logger import get_logger

if TYPE_CHECKING:
    pass

log = get_logger(__name__)

# Paramètres scrypt (OWASP recommendation pour stockage de clés)
_SCRYPT_N = 2 ** 17   # coût CPU/mémoire (128 MB à N=2^17)
_SCRYPT_R = 8
_SCRYPT_P = 1
_SALT_SIZE = 16
_NONCE_SIZE = 12
_KEY_SIZE = 32  # AES-256


def _derive_key(passphrase: str, salt: bytes) -> bytes:
    """
    Dérive une clé AES-256 depuis la passphrase via scrypt.

    Args:
        passphrase: Passphrase en clair.
        salt:       Salt aléatoire (16 bytes).

    Returns:
        Clé AES-256 (32 bytes).
    """
    kdf = Scrypt(
        salt=salt,
        length=_KEY_SIZE,
        n=_SCRYPT_N,
        r=_SCRYPT_R,
        p=_SCRYPT_P,
    )
    return kdf.derive(passphrase.encode("utf-8"))


def encrypt_private_key(private_key_bytes: bytes, passphrase: str) -> bytes:
    """
    Chiffre une clé privée Solana (32 bytes) avec AES-256-GCM.

    Args:
        private_key_bytes: Clé privée brute (32 bytes seed ou 64 bytes keypair).
        passphrase:        Passphrase de chiffrement.

    Returns:
        Blob chiffré : [salt][nonce][ciphertext+tag]
    """
    salt = os.urandom(_SALT_SIZE)
    nonce = os.urandom(_NONCE_SIZE)
    key = _derive_key(passphrase, salt)
    aesgcm = AESGCM(key)
    ciphertext = aesgcm.encrypt(nonce, private_key_bytes, None)
    return salt + nonce + ciphertext


def decrypt_private_key(encrypted_blob: bytes, passphrase: str) -> bytes:
    """
    Déchiffre un blob produit par encrypt_private_key().

    Args:
        encrypted_blob: Blob chiffré [salt][nonce][ciphertext+tag].
        passphrase:     Passphrase de déchiffrement.

    Returns:
        Clé privée brute.

    Raises:
        ValueError: Si la passphrase est incorrecte ou les données corrompues.
    """
    if len(encrypted_blob) < _SALT_SIZE + _NONCE_SIZE + 16:
        raise ValueError("Blob chiffré trop court — fichier corrompu ?")

    salt = encrypted_blob[:_SALT_SIZE]
    nonce = encrypted_blob[_SALT_SIZE:_SALT_SIZE + _NONCE_SIZE]
    ciphertext = encrypted_blob[_SALT_SIZE + _NONCE_SIZE:]

    key = _derive_key(passphrase, salt)
    aesgcm = AESGCM(key)

    try:
        return aesgcm.decrypt(nonce, ciphertext, None)
    except Exception as exc:
        raise ValueError(
            "Déchiffrement échoué — passphrase incorrecte ou fichier corrompu"
        ) from exc


class WalletLoader:
    """
    Charge et conserve la clé privée du wallet en mémoire.

    La clé est chargée UNE SEULE FOIS au démarrage du bot
    et conservée sous forme de bytes dans cet objet.

    Usage :
        loader = WalletLoader(encrypted_path=".wallet.enc")
        await loader.load()   # demande la passphrase interactivement
        pubkey = loader.public_key
    """

    def __init__(
        self,
        encrypted_path: str | Path = ".wallet.enc",
        passphrase_env: str = "WALLET_PASSPHRASE",
    ) -> None:
        self._path = Path(encrypted_path)
        self._passphrase_env = passphrase_env
        self._private_key: bytes | None = None
        self._public_key: str | None = None

    def load(self) -> None:
        """
        Charge et déchiffre la clé privée.

        En mode interactif, demande la passphrase à l'utilisateur.
        Si WALLET_PASSPHRASE est définie dans l'environnement, l'utilise
        directement (mode VPS non-interactif).

        Raises:
            FileNotFoundError: Si le fichier .wallet.enc est introuvable.
            ValueError: Si la passphrase est incorrecte.
        """
        if not self._path.exists():
            raise FileNotFoundError(
                f"Fichier wallet chiffré introuvable : {self._path}\n"
                "Lancez scripts/encrypt_wallet.py pour créer le fichier."
            )

        # Récupérer la passphrase
        passphrase = os.environ.get(self._passphrase_env)
        if passphrase:
            log.info("wallet_passphrase_from_env", env_var=self._passphrase_env)
        else:
            passphrase = getpass.getpass("Passphrase wallet : ")

        # Déchiffrer
        encrypted_blob = self._path.read_bytes()
        self._private_key = decrypt_private_key(encrypted_blob, passphrase)

        # Dériver la public key
        self._public_key = self._derive_public_key(self._private_key)
        log.info("wallet_loaded", public_key=self._public_key)

    def _derive_public_key(self, private_key: bytes) -> str:
        """
        Dérive la public key depuis la clé privée.

        Solana utilise Ed25519. La clé privée peut être :
        - 32 bytes (seed) → dériver via Ed25519
        - 64 bytes (keypair complet) → les 32 derniers bytes = public key
        """
        try:
            from solders.keypair import Keypair  # type: ignore[import]
            if len(private_key) == 64:
                kp = Keypair.from_bytes(private_key)
            else:
                kp = Keypair.from_seed(private_key)
            return str(kp.pubkey())
        except ImportError:
            # Fallback sans solders (mode test)
            import base58 as b58
            from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
            key = Ed25519PrivateKey.from_private_bytes(private_key[:32])
            pub_bytes = key.public_key().public_bytes_raw()
            return b58.b58encode(pub_bytes).decode("ascii")

    @property
    def private_key(self) -> bytes:
        """Retourne la clé privée. Lève RuntimeError si pas encore chargée."""
        if self._private_key is None:
            raise RuntimeError("Wallet non chargé — appelez load() d'abord")
        return self._private_key

    @property
    def public_key(self) -> str:
        """Retourne la public key base58. Lève RuntimeError si pas chargée."""
        if self._public_key is None:
            raise RuntimeError("Wallet non chargé — appelez load() d'abord")
        return self._public_key

    @property
    def is_loaded(self) -> bool:
        """True si la clé privée a été chargée avec succès."""
        return self._private_key is not None
