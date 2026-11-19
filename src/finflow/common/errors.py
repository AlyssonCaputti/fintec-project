"""Hierarquia de exceções do projeto."""

import re

DEFAULT_SOURCE_DELIMITER = ";"
IDENTIFIER_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
OMITTED_VALUE_PLACEHOLDER = "<valor omitido>"


class FinFlowError(Exception):
    """Base para erros esperados do pipeline."""


class ConfigurationError(FinFlowError):
    """Configuração ausente ou inválida."""


class SourceUnavailableError(FinFlowError):
    """A fonte respondeu com um erro que não adianta tentar de novo."""

    def __init__(self, url: str, status_code: int) -> None:
        super().__init__(f"fonte indisponível: HTTP {status_code} em {url}")
        self.url = url
        self.status_code = status_code


class RetriesExhaustedError(FinFlowError):
    """Todas as tentativas de acesso à fonte falharam."""

    def __init__(self, url: str, attempts: int, last_error: str) -> None:
        super().__init__(f"{attempts} tentativas sem sucesso em {url}: {last_error}")
        self.url = url
        self.attempts = attempts
        self.last_error = last_error


class DownloadFailedError(FinFlowError):
    """Resposta que não dá para aproveitar (corpo corrompido, redirecionamento em loop etc.)."""

    def __init__(self, url: str, reason: str) -> None:
        super().__init__(f"falha no download de {url}: {reason}")
        self.url = url
        self.reason = reason


class UnknownLayoutError(FinFlowError):
    """Cabeçalho de arquivo que não corresponde a nenhum contrato conhecido (BR-LAY-01)."""

    def __init__(self, header_line: str, delimiter: str = DEFAULT_SOURCE_DELIMITER) -> None:
        columns = header_line.strip().split(delimiter) if header_line.strip() else []
        safe_columns = ", ".join(_identifier_or_placeholder(column) for column in columns)
        super().__init__(f"layout desconhecido: {len(columns)} colunas [{safe_columns}]")
        # Fica só em memória para depuração; nunca entra na mensagem, que vai para log e relatório.
        self.header_line = header_line


def _identifier_or_placeholder(column: str) -> str:
    # Sem cabeçalho, a "primeira linha" é um registro de verdade e pode ter CPF ou nome de
    # pessoa física (BR-LGPD-03); só deixo passar o que tem cara de nome de coluna.
    stripped_column = column.strip()
    if IDENTIFIER_PATTERN.fullmatch(stripped_column):
        return stripped_column
    return OMITTED_VALUE_PLACEHOLDER


class UnexpectedNotModifiedError(FinFlowError):
    """O servidor respondeu 304 para um arquivo que nunca foi baixado."""


class MalformedCdiSeriesError(FinFlowError):
    """Resposta do SGS que não segue o contrato `[{"data", "valor"}]` (BR-NUM-01)."""

    def __init__(self, reason: str, entry_position: int | None = None) -> None:
        location = "" if entry_position is None else f" (item {entry_position})"
        super().__init__(f"série do CDI malformada{location}: {reason}")
        self.reason = reason
        self.entry_position = entry_position
