"""Trava de execução única por etapa do pipeline (BR-RUN-04, ADR-0005).

A trava é um lock do sistema operacional sobre um arquivo em data/ops/locks/. Quem a segura
é o processo: se ele morrer, o sistema solta a trava sozinho, então não existe trava velha
para detectar nem prazo para adivinhar.
"""

import errno
import os
import re
import sys
from pathlib import Path
from types import TracebackType

from finflow.common.errors import AnotherRunInProgressError

STEP_NAME_PATTERN = re.compile(r"[a-z][a-z0-9_]*")
LOCK_FILE_SUFFIX = ".lock"
# Basta travar um byte: o conteúdo do arquivo não importa, só quem segura a trava.
LOCKED_BYTE_COUNT = 1
LOCK_CONTENTION_ERRNOS = frozenset({errno.EACCES, errno.EAGAIN, errno.EDEADLK})

if sys.platform == "win32":
    import msvcrt

    def _try_lock_file(file_descriptor: int) -> None:
        os.lseek(file_descriptor, 0, os.SEEK_SET)
        msvcrt.locking(file_descriptor, msvcrt.LK_NBLCK, LOCKED_BYTE_COUNT)

    def _unlock_file(file_descriptor: int) -> None:
        os.lseek(file_descriptor, 0, os.SEEK_SET)
        msvcrt.locking(file_descriptor, msvcrt.LK_UNLCK, LOCKED_BYTE_COUNT)

else:
    import fcntl

    def _try_lock_file(file_descriptor: int) -> None:
        fcntl.flock(file_descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock_file(file_descriptor: int) -> None:
        fcntl.flock(file_descriptor, fcntl.LOCK_UN)


class StepLock:
    """Uma etapa (extract, bronze, silver...) roda em um único processo por vez."""

    def __init__(self, lock_directory: Path, step_name: str) -> None:
        if not STEP_NAME_PATTERN.fullmatch(step_name):
            raise ValueError(f"nome de etapa inválido para a trava: {step_name!r}")
        self.step_name = step_name
        self.lock_path = lock_directory / f"{step_name}{LOCK_FILE_SUFFIX}"
        self._file_descriptor: int | None = None

    @property
    def is_held(self) -> bool:
        return self._file_descriptor is not None

    def acquire(self) -> None:
        """Pega a trava sem esperar; se outro processo a tem, levanta AnotherRunInProgressError."""
        if self.is_held:
            raise RuntimeError(f"a trava de {self.step_name} já está com este objeto")
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        # O arquivo nunca é apagado: apagar abriria a corrida de dois processos travando
        # arquivos diferentes com o mesmo nome.
        file_descriptor = os.open(self.lock_path, os.O_RDWR | os.O_CREAT)
        try:
            _try_lock_file(file_descriptor)
        except OSError as error:
            os.close(file_descriptor)
            if error.errno in LOCK_CONTENTION_ERRNOS:
                raise AnotherRunInProgressError(self.step_name) from error
            raise
        self._file_descriptor = file_descriptor

    def release(self) -> None:
        if self._file_descriptor is None:
            return
        file_descriptor, self._file_descriptor = self._file_descriptor, None
        try:
            _unlock_file(file_descriptor)
        finally:
            os.close(file_descriptor)

    def __enter__(self) -> "StepLock":
        self.acquire()
        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.release()
