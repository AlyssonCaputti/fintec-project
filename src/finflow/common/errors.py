"""Hierarquia de exceções do projeto."""

from datetime import date

DEFAULT_SOURCE_DELIMITER = ";"
OMITTED_VALUE_PLACEHOLDER = "<valor omitido>"


class FinFlowError(Exception):
    """Base para erros esperados do pipeline."""


class ConfigurationError(FinFlowError):
    """Configuração ausente ou inválida."""


class JarChecksumError(FinFlowError):
    """Jar do Delta cujo SHA-256 difere do valor fixado na configuração."""

    def __init__(self, jar_url: str, expected_sha256: str, actual_sha256: str) -> None:
        super().__init__(
            f"checksum do jar diverge ({jar_url}): esperado {expected_sha256}, "
            f"obtido {actual_sha256}; o jar não será usado"
        )
        self.jar_url = jar_url
        self.expected_sha256 = expected_sha256
        self.actual_sha256 = actual_sha256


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
    """Cabeçalho de arquivo que não corresponde a nenhum contrato conhecido (BR-LAY-01).

    Sem cabeçalho, a "primeira linha" é um registro de verdade e pode ter CPF ou nome de
    pessoa física (BR-LGPD-03). Por isso a mensagem só mostra nomes que já existem em algum
    contrato; qualquer outro valor, mesmo de uma palavra só, vira marcador.
    """

    def __init__(
        self,
        header_line: str,
        known_column_names: frozenset[str] = frozenset(),
        delimiter: str = DEFAULT_SOURCE_DELIMITER,
    ) -> None:
        columns = [column.strip() for column in header_line.strip().split(delimiter)]
        columns = columns if header_line.strip() else []
        safe_columns = ", ".join(
            column if column in known_column_names else OMITTED_VALUE_PLACEHOLDER
            for column in columns
        )
        super().__init__(f"layout desconhecido: {len(columns)} colunas [{safe_columns}]")
        # Fica só em memória para depuração; nunca entra na mensagem, que vai para log e relatório.
        self.header_line = header_line


class UnexpectedNotModifiedError(FinFlowError):
    """O servidor respondeu 304 para um arquivo que nunca foi baixado."""


class MalformedCdiSeriesError(FinFlowError):
    """Resposta do SGS que não segue o contrato `[{"data", "valor"}]` (BR-NUM-01)."""

    def __init__(
        self, reason: str, entry_position: int | None = None, problem: str | None = None
    ) -> None:
        location = "" if entry_position is None else f" (item {entry_position})"
        super().__init__(f"série do CDI malformada{location}: {reason}")
        self.reason = reason
        self.entry_position = entry_position
        # Código de quarentena do item (BR-VAL), quando o erro é de um item e não da resposta.
        self.problem = problem


class CorruptedArchiveError(FinFlowError):
    """ZIP que não abre ou cujo conteúdo não confere (truncado, CRC inválido, sem CSV)."""

    def __init__(self, archive_name: str, reason: str) -> None:
        super().__init__(f"ZIP corrompido {archive_name}: {reason}")
        self.archive_name = archive_name
        self.reason = reason


class LandingIntegrityError(FinFlowError):
    """Arquivo da landing ausente ou com SHA-256 diferente do registrado na extração."""


class InsufficientDiskSpaceError(FinFlowError):
    """Sem espaço para descompactar a versão na staging; ela falha antes de escrever nada."""

    def __init__(self, archive_name: str, required_bytes: int, free_bytes: int) -> None:
        super().__init__(
            f"espaço insuficiente para descompactar {archive_name}: "
            f"{required_bytes} bytes necessários, {free_bytes} livres"
        )
        self.archive_name = archive_name
        self.required_bytes = required_bytes
        self.free_bytes = free_bytes


class BronzeWriteError(FinFlowError):
    """A escrita na Bronze falhou ou não fechou a contagem; a versão não avança (BR-RUN-03)."""


class CalendarCoverageError(FinFlowError):
    """Data fora dos anos cobertos pelo calendário de dias úteis (BR-REC-03)."""

    def __init__(
        self, requested_date: date, first_covered_year: int, last_covered_year: int
    ) -> None:
        super().__init__(
            f"{requested_date.isoformat()} fora do calendário de dias úteis "
            f"({first_covered_year}–{last_covered_year})"
        )
        self.requested_date = requested_date
        self.first_covered_year = first_covered_year
        self.last_covered_year = last_covered_year


class AnotherRunInProgressError(FinFlowError):
    """Outra execução da mesma etapa segura a trava; esta sai sem fazer nada (BR-RUN-04)."""

    def __init__(self, step_name: str) -> None:
        super().__init__(f"outra execução de {step_name} está em andamento; nada foi feito")
        self.step_name = step_name


class StepLockNotHeldError(RuntimeError):
    """Bug: operação que só é segura com a trava da etapa foi chamada sem ela (BR-RUN-04)."""

    def __init__(self, step_name: str, operation: str) -> None:
        super().__init__(f"{operation} exige a trava de {step_name}, que não está com o processo")
        self.step_name = step_name
        self.operation = operation


class InvalidLastModifiedError(FinFlowError):
    """Last-Modified registrado que não é uma data HTTP; sem ele não há precedência (BR-CDC-03)."""


class SilverWriteError(FinFlowError):
    """A escrita de uma competência na Silver falhou; os CSVs dela não contam como consumidos."""


class SilverBalanceError(FinFlowError):
    """Linhas da Bronze ≠ vigentes + substituídas + quarentena numa competência (BR-RUN-05)."""


class MissingPiiKeyError(ConfigurationError):
    """FINFLOW_PII_KEY ausente ou curta demais para pseudonimizar documentos (BR-LGPD-01)."""


class InvalidManagerDocumentError(FinFlowError):
    """Documento do gestor fora do formato; a mensagem nunca traz o valor (BR-LGPD-03)."""


class SnapshotOrderError(FinFlowError):
    """Snapshots do cadastro fora da ordem estrita de data de referência (BR-SCD-01)."""
