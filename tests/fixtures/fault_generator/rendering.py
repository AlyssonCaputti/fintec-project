"""Escreve linhas do informe no formato publicado pela CVM: CSV latin-1 com `;` dentro de um ZIP.

A saída é byte a byte reprodutível: o ZIP leva data fixa, sistema de origem fixo e nível de
compressão fixo, para que a mesma seed gere sempre o mesmo sha256.
"""

import io
import zipfile
from pathlib import Path

from finflow.contracts.fund_daily_layouts import (
    LAYOUT_COLUMNS,
    SOURCE_DELIMITER,
    SOURCE_ENCODING,
    FundDailyLayout,
)
from tests.fixtures.fault_generator.base_sample import FundDailyRow

CVM_LINE_TERMINATOR = "\r\n"
ZIP_COMPRESSION_LEVEL = 6
# Sem isso o ZipInfo marca o sistema de origem conforme o SO e o ZIP muda entre Windows e Linux.
ZIP_CREATE_SYSTEM_MSDOS = 0
ZipTimestamp = tuple[int, int, int, int, int, int]


class UnsupportedLayoutRowError(Exception):
    """A linha não tem como ser escrita no layout pedido."""

    def __init__(self, row: FundDailyRow, layout: FundDailyLayout) -> None:
        super().__init__(f"subclasse {row.subclass_id!r} não existe no layout {layout}")
        self.row = row
        self.layout = layout


def row_fields_for_layout(row: FundDailyRow, layout: FundDailyLayout) -> tuple[str, ...]:
    """Campos na ordem das colunas do layout (BR-LAY-02 ao contrário)."""
    if row.subclass_id and layout is not FundDailyLayout.V2_CLASS:
        raise UnsupportedLayoutRowError(row, layout)
    common_fields = (
        row.reference_date,
        row.total_value,
        row.quota_value,
        row.net_asset_value,
        row.inflow,
        row.outflow,
        row.shareholders,
    )
    identity_fields_by_layout = {
        FundDailyLayout.V0_HISTORY: (row.cnpj,),
        FundDailyLayout.V1_FUND: (row.fund_type, row.cnpj),
        FundDailyLayout.V2_CLASS: (row.fund_type, row.cnpj, row.subclass_id),
    }
    return (*identity_fields_by_layout[layout], *common_fields, *row.extra_fields)


def render_csv(
    rows: list[FundDailyRow],
    layout: FundDailyLayout,
    extra_header_columns: tuple[str, ...] = (),
) -> bytes:
    """CSV completo, com cabeçalho, codificado em latin-1 como o da CVM (BR-LAY-04)."""
    header_fields = (*LAYOUT_COLUMNS[layout], *extra_header_columns)
    lines = [SOURCE_DELIMITER.join(header_fields)]
    lines.extend(SOURCE_DELIMITER.join(row_fields_for_layout(row, layout)) for row in rows)
    text = CVM_LINE_TERMINATOR.join(lines) + CVM_LINE_TERMINATOR
    return text.encode(SOURCE_ENCODING)


def zip_single_csv(csv_name: str, csv_content: bytes, timestamp: ZipTimestamp) -> bytes:
    """ZIP com um único CSV, como os arquivos mensais do informe diário."""
    entry = zipfile.ZipInfo(csv_name, date_time=timestamp)
    entry.compress_type = zipfile.ZIP_DEFLATED
    entry.create_system = ZIP_CREATE_SYSTEM_MSDOS
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, mode="w") as archive:
        archive.writestr(entry, csv_content, compresslevel=ZIP_COMPRESSION_LEVEL)
    return buffer.getvalue()


def read_single_csv(zip_path: Path) -> bytes:
    """Conteúdo cru do único CSV de um ZIP do cenário, para os testes conferirem."""
    with zipfile.ZipFile(zip_path) as archive:
        (csv_name,) = archive.namelist()
        return archive.read(csv_name)
