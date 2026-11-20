"""SHA-256 de arquivo em blocos, sem carregar o arquivo inteiro na memória."""

import hashlib
from pathlib import Path

HASH_CHUNK_SIZE_BYTES = 1024 * 1024


def sha256_of_file(file_path: Path) -> str:
    content_hash = hashlib.sha256()
    with file_path.open("rb") as stored_file:
        while chunk := stored_file.read(HASH_CHUNK_SIZE_BYTES):
            content_hash.update(chunk)
    return content_hash.hexdigest()
