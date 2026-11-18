"""Verificações de texto compartilhadas pelos perfis."""


def is_valid_utf8(raw_line: bytes) -> bool:
    try:
        raw_line.decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True
