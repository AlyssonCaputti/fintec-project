"""Landing imutável: cada versão de arquivo é gravada uma única vez, nomeada pelo SHA-256."""

import os
import uuid
from pathlib import Path

from finflow.common.errors import StepLockNotHeldError
from finflow.common.hashing import sha256_of_file
from finflow.extract.sources import SourceFile, SourceName
from finflow.ops.step_lock import StepLock

INCOMING_DIRECTORY_NAME = ".incoming"
# O cadastro traz CPF e nome de pessoa física: só o dono do processo lê (ADR-0006).
PERSONAL_DATA_SOURCES = frozenset(
    {
        SourceName.FUND_REGISTRY,
        SourceName.LEGACY_FUND_REGISTRY,
        SourceName.LEGACY_FUND_REGISTRY_HISTORY,
    }
)
RESTRICTED_DIRECTORY_MODE = 0o700
POSIX_OPERATING_SYSTEM = "posix"


def should_restrict_directory(source: SourceName, operating_system_name: str = os.name) -> bool:
    """ADR-0006: diretório de fonte com dado pessoal fica 0o700 onde o chmod vale."""
    # No Windows o chmod só liga e desliga o somente leitura; quem restringe é a ACL do
    # perfil do usuário, onde data/ fica.
    return source in PERSONAL_DATA_SOURCES and operating_system_name == POSIX_OPERATING_SYSTEM


class LandingZone:
    def __init__(self, root_directory: Path) -> None:
        self._root_directory = root_directory
        self._incoming_directory = root_directory / INCOMING_DIRECTORY_NAME
        self._incoming_directory.mkdir(parents=True, exist_ok=True)

    def new_temporary_path(self) -> Path:
        # A área temporária fica dentro da landing para o rename ser atômico (mesmo filesystem).
        return self._incoming_directory / f"{uuid.uuid4().hex}.part"

    def discard_abandoned_downloads(self, extraction_lock: StepLock) -> int:
        """Apaga .part deixados por um processo interrompido (BR-RUN-04)."""
        # Sem a trava, um .part "abandonado" pode ser o download em curso de outra extração.
        if not extraction_lock.is_held:
            raise StepLockNotHeldError(extraction_lock.step_name, "descartar downloads abandonados")
        abandoned_files = list(self._incoming_directory.glob("*.part"))
        for abandoned_file in abandoned_files:
            abandoned_file.unlink(missing_ok=True)
        return len(abandoned_files)

    def relative_path_for(self, source_file: SourceFile, sha256: str) -> str:
        file_name = f"{sha256}.{source_file.file_extension}"
        return f"{source_file.source.value}/{source_file.competence}/{file_name}"

    def promote(self, temporary_path: Path, source_file: SourceFile, sha256: str) -> str:
        """Move o arquivo baixado para o caminho definitivo (BR-SRC-03)."""
        relative_path = self.relative_path_for(source_file, sha256)
        final_path = self._root_directory / relative_path
        if final_path.exists() and sha256_of_file(final_path) == sha256:
            temporary_path.unlink()
            return relative_path
        # Se existe mas o hash não bate, o arquivo ficou corrompido (queda no meio de uma
        # gravação anterior) e a cópia nova, já conferida, toma o lugar dele.
        self._create_destination_directory(source_file, final_path.parent)
        temporary_path.replace(final_path)
        return relative_path

    def _create_destination_directory(self, source_file: SourceFile, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        if not should_restrict_directory(source_file.source):
            return
        # chmod a cada promoção, e não só na criação: corrige diretórios de antes da ADR-0006
        # e não depende do umask de quem rodou.
        source_directory = self._root_directory / source_file.source.value
        for restricted_directory in (source_directory, directory):
            restricted_directory.chmod(RESTRICTED_DIRECTORY_MODE)
