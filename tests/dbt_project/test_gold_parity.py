"""Paridade da Gold: cada métrica dos marts contra o cálculo independente em Python (BR-MET).

Decimais comparam com `==` (diferença exatamente 0); só a volatilidade, que o BR-NUM-04 permite
em DOUBLE, usa tolerância relativa.
"""

import json
import math
import shutil
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from pathlib import Path

import duckdb
import pytest

from finflow.contracts.business_calendar import BusinessCalendar
from tests.dbt_project.conftest import BuiltGold
from tests.dbt_project.dbt_runner import DbtRunError, run_dbt
from tests.dbt_project.oracle import (
    SCALE,
    daily_returns,
    manager_attribution,
    monthly_performance,
    period_end_rule,
    round_to_cents,
    scaled_to_decimal,
    truncating_divide,
)
from tests.fixtures.silver_export.builder import load_business_calendar

pytestmark = pytest.mark.dbt

VOLATILITY_RELATIVE_TOLERANCE = 1e-12
MINIMUM_PASSING_DATA_TESTS = 70
EXPECTED_MART_COUNT = 11


@pytest.fixture(scope="module")
def calendar() -> BusinessCalendar:
    return load_business_calendar()


def test_dbt_build_passes_every_model_and_test(built_gold: BuiltGold) -> None:
    run_results = json.loads(
        (built_gold.workspace.target_directory / "run_results.json").read_text(encoding="utf-8")
    )
    statuses = Counter(result["status"] for result in run_results["results"])

    assert set(statuses) <= {"success", "pass"}
    assert statuses["pass"] >= MINIMUM_PASSING_DATA_TESTS


def test_daily_return_matches_the_independent_calculation_br_met_01(
    built_gold: BuiltGold, calendar: BusinessCalendar
) -> None:
    expected = daily_returns(built_gold.export.tables["fund_daily"], calendar)

    actual = {
        (cnpj, subclass_id, reference_date): daily_return
        for cnpj, subclass_id, reference_date, daily_return in built_gold.query(
            "select cnpj, subclass_id, reference_date, daily_return from fct_fund_daily"
            " where daily_return is not null"
        )
    }

    assert actual == {key: value for key, (_, value) in expected.items()}
    assert expected, "a fixture precisa ter retornos para a comparação valer"


def test_no_return_is_computed_across_a_business_day_gap_br_met_01(built_gold: BuiltGold) -> None:
    gap_rows = built_gold.query(
        "select count(*), count(daily_return) from fct_fund_daily where missing_business_days > 0"
    )

    assert gap_rows == [(2, 0)]


def test_monthly_returns_cdi_and_percent_match_br_met_02_03_04(
    built_gold: BuiltGold, calendar: BusinessCalendar
) -> None:
    expected = monthly_performance(
        built_gold.export.tables["fund_daily"], built_gold.export.tables["cdi_daily"], calendar
    )

    actual = {
        (cnpj, subclass_id, month): (period_return, cdi_return, percent_of_cdi, observations)
        for cnpj, subclass_id, month, period_return, cdi_return, percent_of_cdi, observations in (
            built_gold.query(
                "select cnpj, subclass_id, reference_month_start, period_return,"
                " cdi_accumulated_return, percent_of_cdi, return_observation_count"
                " from fct_fund_monthly_performance"
            )
        )
    }

    assert actual.keys() == expected.keys()
    for key, (period_return, cdi_return, percent_of_cdi, observations) in actual.items():
        assert period_return == expected[key]["period_return"], key
        assert cdi_return == expected[key]["cdi_accumulated_return"], key
        assert percent_of_cdi == expected[key]["percent_of_cdi"], key
        assert observations == expected[key]["return_observation_count"], key


def test_percent_of_cdi_is_null_when_cdi_is_not_positive_br_met_04(built_gold: BuiltGold) -> None:
    zero_cdi_rows = built_gold.query(
        "select period_return, cdi_accumulated_return, percent_of_cdi"
        " from fct_fund_monthly_performance"
        " where reference_month_start = date '2026-09-01' and cnpj like '91%'"
        " and period_return is not null"
    )

    assert zero_cdi_rows
    assert all(cdi == 0 and percent is None for _, cdi, percent in zero_cdi_rows)


def test_volatility_needs_21_observations_and_matches_br_met_05(
    built_gold: BuiltGold, calendar: BusinessCalendar
) -> None:
    expected = monthly_performance(
        built_gold.export.tables["fund_daily"], built_gold.export.tables["cdi_daily"], calendar
    )

    rows = built_gold.query(
        "select cnpj, subclass_id, reference_month_start, annualized_volatility"
        " from fct_fund_monthly_performance"
    )

    with_volatility = 0
    for cnpj, subclass_id, month, volatility in rows:
        expected_volatility = expected[(cnpj, subclass_id, month)]["annualized_volatility"]
        if expected_volatility is None:
            assert volatility is None, (cnpj, month)
            continue
        with_volatility += 1
        assert math.isclose(volatility, expected_volatility, rel_tol=VOLATILITY_RELATIVE_TOLERANCE)
    assert with_volatility >= 2


def test_max_drawdown_matches_br_met_06(built_gold: BuiltGold, calendar: BusinessCalendar) -> None:
    expected = monthly_performance(
        built_gold.export.tables["fund_daily"], built_gold.export.tables["cdi_daily"], calendar
    )

    rows = built_gold.query(
        "select cnpj, subclass_id, reference_month_start, max_drawdown"
        " from fct_fund_monthly_performance"
    )

    assert all(
        drawdown == expected[(cnpj, subclass_id, month)]["max_drawdown"]
        for cnpj, subclass_id, month, drawdown in rows
    )
    assert any(drawdown < 0 for *_, drawdown in rows)


def test_series_net_flow_matches_br_met_07(
    built_gold: BuiltGold, calendar: BusinessCalendar
) -> None:
    expected = monthly_performance(
        built_gold.export.tables["fund_daily"], built_gold.export.tables["cdi_daily"], calendar
    )

    rows = built_gold.query(
        "select cnpj, subclass_id, reference_month_start, net_flow"
        " from fct_fund_monthly_performance"
    )

    assert all(
        net_flow == expected[(cnpj, subclass_id, month)]["net_flow"]
        for cnpj, subclass_id, month, net_flow in rows
    )


def test_manager_flows_and_aum_match_br_met_07_08(
    built_gold: BuiltGold, calendar: BusinessCalendar
) -> None:
    tables = built_gold.export.tables
    attribution = manager_attribution(tables["fund_daily"], tables["fund_manager_scd2"], calendar)
    expected: dict[tuple[str, date], dict[str, Decimal]] = defaultdict(
        lambda: {"net_flow": Decimal(0), "aum": Decimal(0)}
    )
    with localcontext() as context:
        context.prec = 60
        for (manager_key, _, month), values in attribution.items():
            expected[(manager_key, month)]["net_flow"] += values["net_flow"]
            expected[(manager_key, month)]["aum"] += values["aum"]

    rows = built_gold.query(
        "select manager_key, reference_month_start, net_flow, assets_under_management"
        " from fct_manager_flows_monthly"
    )

    assert {(key, month) for key, month, *_ in rows} == set(expected)
    for manager_key, month, net_flow, aum in rows:
        assert net_flow == round_to_cents(expected[(manager_key, month)]["net_flow"])
        assert aum == round_to_cents(expected[(manager_key, month)]["aum"])


def test_aum_does_not_count_the_class_total_next_to_its_subclasses_br_met_08(
    built_gold: BuiltGold,
) -> None:
    class_total_row = built_gold.query(
        "select net_asset_value from fct_fund_daily"
        " where is_aggregate_of_subclasses and reference_date = date '2026-10-30'"
    )
    subclass_total = built_gold.query(
        "select sum(net_asset_value) from fct_fund_daily"
        " where subclass_id like 'SYNTHSUB%' and reference_date = date '2026-10-30'"
    )
    synthetic_class_cnpj = next(
        row["cnpj"]
        for row in built_gold.export.tables["fund_daily"]
        if row["subclass_id"] == "SYNTHSUBA"
    )
    counted_nav = built_gold.query(
        "select coalesce(sum(net_asset_value), 0) from fct_fund_daily"
        " where cnpj = ? and reference_date = date '2026-10-30'"
        " and not is_aggregate_of_subclasses",
        synthetic_class_cnpj,
    )

    assert class_total_row == subclass_total == counted_nav


def test_market_share_matches_br_met_09(built_gold: BuiltGold, calendar: BusinessCalendar) -> None:
    tables = built_gold.export.tables
    attribution = manager_attribution(tables["fund_daily"], tables["fund_manager_scd2"], calendar)
    aum_cents = {key: round_to_cents(values["aum"]) for key, values in attribution.items()}
    total_by_type_month: dict[tuple[str, date], Decimal] = defaultdict(Decimal)
    for (_, fund_type, month), aum in aum_cents.items():
        total_by_type_month[(fund_type, month)] += aum

    rows = built_gold.query(
        "select manager_key, fund_type, reference_month_start, market_share"
        " from fct_manager_market_share_monthly"
    )

    assert len(rows) == len(aum_cents)
    for manager_key, fund_type, month, market_share in rows:
        total = total_by_type_month[(fund_type, month)]
        if total <= 0:
            assert market_share is None
            continue
        aum = aum_cents[(manager_key, fund_type, month)]
        expected_share = scaled_to_decimal(
            truncating_divide(int(aum * 100) * SCALE, int(total * 100))
        )
        assert market_share == expected_share
    assert any(share not in (None, Decimal(1), Decimal(0)) for *_, share in rows)


def test_correction_rate_matches_br_met_10(built_gold: BuiltGold) -> None:
    tables = built_gold.export.tables
    published_keys = Counter(row["reference_date"].replace(day=1) for row in tables["fund_daily"])
    corrected_keys: dict[date, set[tuple[str, str, date]]] = defaultdict(set)
    for change in tables["fund_daily_changes"]:
        key = (change["cnpj"], change["subclass_id"], change["reference_date"])
        corrected_keys[change["reference_date"].replace(day=1)].add(key)

    rows = built_gold.query(
        "select reference_month_start, published_key_count, corrected_key_count, correction_rate"
        " from fct_source_correction_rate_monthly"
    )

    assert {month for month, *_ in rows} == set(published_keys)
    for month, published, corrected, rate in rows:
        assert published == published_keys[month]
        assert corrected == len(corrected_keys[month])
        assert rate == scaled_to_decimal(truncating_divide(corrected * SCALE, published))
    assert any(corrected == 1 for _, _, corrected, _ in rows)


def test_period_end_follows_the_documented_rule_br_met_08(
    built_gold: BuiltGold, calendar: BusinessCalendar
) -> None:
    expected = period_end_rule(built_gold.export.tables["fund_daily"], calendar)

    rows = built_gold.query(
        "select reference_month_start, is_closed_month, period_end_date, active_series_count,"
        " series_reporting_at_period_end, series_without_period_end_report"
        " from int_period_end_dates"
    )

    assert {month: values for month, *values in rows} == {
        month: [
            details["is_closed_month"],
            details["period_end_date"],
            details["active_series_count"],
            details["series_reporting_at_period_end"],
            details["series_without_period_end_report"],
        ]
        for month, details in expected.items()
    }
    closed_period_ends = {
        month: details["period_end_date"]
        for month, details in expected.items()
        if details["is_closed_month"]
    }
    assert closed_period_ends[date(2026, 10, 1)] == date(2026, 10, 30)
    assert expected[date(2026, 11, 1)]["period_end_date"] == date(2026, 11, 26)


def test_series_without_period_end_report_is_counted_br_met_08(
    built_gold: BuiltGold, calendar: BusinessCalendar
) -> None:
    tables = built_gold.export.tables
    attribution = manager_attribution(tables["fund_daily"], tables["fund_manager_scd2"], calendar)
    expected: dict[tuple[str, date], int] = defaultdict(int)
    for (manager_key, _, month), values in attribution.items():
        expected[(manager_key, month)] += len(values["unreported_series"])

    rows = built_gold.query(
        "select manager_key, reference_month_start, series_without_period_end_report"
        " from fct_manager_flows_monthly"
    )

    assert {(key, month): count for key, month, count in rows} == dict(expected)
    assert sum(count for *_, count in rows) > 0


def test_closed_month_check_fails_with_the_default_threshold_br_met_08(
    built_gold: BuiltGold,
) -> None:
    # A amostra real só cobre metade de outubro; o limite padrão de 10% tem de acusar isso.
    strict_workspace = replace(built_gold.workspace, dbt_vars=None)

    with pytest.raises(DbtRunError, match="assert_closed_months_have_period_end_reports"):
        run_dbt(
            strict_workspace, "test", "--select", "assert_closed_months_have_period_end_reports"
        )


@pytest.mark.parametrize(
    ("cnpj", "subclass_id", "first_quota", "last_quota"),
    [
        # Cotas publicadas pela CVM em inf_diario_fi_202610 (1º e 15 de outubro de 2026).
        ("02727085000130", "", "278.989909500000", "324.255339650000"),
        ("02918931000107", "", "168.754326200000", "172.274954400000"),
        ("09412694000149", "GBXJM1765577160", "1.556918080000", "1.600481660000"),
    ],
)
def test_october_return_equals_published_quota_ratio_by_hand(
    built_gold: BuiltGold, cnpj: str, subclass_id: str, first_quota: str, last_quota: str
) -> None:
    # Sem lacuna no mês, o produto dos retornos diários vira cota final / cota inicial - 1.
    # Fiz a conta à mão: 324,25533965 / 278,9899095 - 1 = 0,16224755307861770535..., e assim por
    # diante. O produto encadeado trunca em 18 casas a cada dia, daí a tolerância de 1e-15.
    hand_calculated_return = Fraction(Decimal(last_quota)) / Fraction(Decimal(first_quota)) - 1

    ((period_return, observations),) = built_gold.query(
        "select period_return, return_observation_count from fct_fund_monthly_performance"
        " where cnpj = ? and subclass_id = ? and reference_month_start = date '2026-10-01'",
        cnpj,
        subclass_id,
    )

    assert observations == 9
    assert abs(Fraction(period_return) - hand_calculated_return) < Fraction(1, 10**15)


def test_first_fund_month_literal_value(built_gold: BuiltGold) -> None:
    ((period_return,),) = built_gold.query(
        "select period_return from fct_fund_monthly_performance"
        " where cnpj = '02727085000130' and reference_month_start = date '2026-10-01'"
    )

    assert abs(period_return - Decimal("0.16224755307861770535")) < Decimal("1e-15")


def test_marts_use_no_floating_point_except_volatility(built_gold: BuiltGold) -> None:
    floating_columns = built_gold.query(
        "select table_name, column_name from information_schema.columns"
        " where table_schema = 'main' and (table_name like 'fct_%' or table_name like 'dim_'"
        " or table_name like 'dim_%' or table_name = 'bridge_fund_manager')"
        " and data_type in ('DOUBLE', 'FLOAT')"
    )

    assert floating_columns == [("fct_fund_monthly_performance", "annualized_volatility")]


def test_dbt_build_twice_gives_identical_marts(built_gold: BuiltGold) -> None:
    mart_names = [
        name
        for (name,) in built_gold.query(
            "select table_name from information_schema.tables"
            " where table_schema = 'main' and (table_name like 'fct_%' or table_name like 'dim_%')"
            " order by 1"
        )
    ]
    before = {name: _table_digest(built_gold, name) for name in mart_names}

    run_dbt(built_gold.workspace, "build")

    assert {name: _table_digest(built_gold, name) for name in mart_names} == before


def test_dbt_docs_generate_publishes_the_catalog_with_grain_per_mart(
    built_gold: BuiltGold,
) -> None:
    run_dbt(built_gold.workspace, "docs", "generate")
    target = built_gold.workspace.target_directory
    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    catalog = json.loads((target / "catalog.json").read_text(encoding="utf-8"))

    marts = [
        node
        for node in manifest["nodes"].values()
        if node["resource_type"] == "model" and node["path"].startswith("marts")
    ]
    assert len(marts) == EXPECTED_MART_COUNT
    assert all(mart["meta"].get("grain") for mart in marts)
    assert {mart["unique_id"] for mart in marts} <= set(catalog["nodes"])


def test_a_corrupted_reconciliation_status_makes_the_dbt_test_fail_br_rec_07(
    built_gold: BuiltGold, tmp_path: Path
) -> None:
    corrupted_warehouse = tmp_path / "corrupted.duckdb"
    shutil.copy(built_gold.workspace.warehouse_path, corrupted_warehouse)
    connection = duckdb.connect(str(corrupted_warehouse))
    connection.execute(
        "update int_nav_reconciliation set reconciliation_status = 'MATCHED'"
        " where reconciliation_status = 'GAP'"
    )
    connection.close()
    workspace = built_gold.workspace.__class__(
        export_directory=built_gold.workspace.export_directory,
        warehouse_path=corrupted_warehouse,
        target_directory=tmp_path / "target",
        log_directory=tmp_path / "logs",
    )

    with pytest.raises(DbtRunError, match="assert_reconciliation_status_follows_flags_precedence"):
        run_dbt(
            workspace, "test", "--select", "assert_reconciliation_status_follows_flags_precedence"
        )


def _table_digest(built_gold: BuiltGold, table_name: str) -> int:
    rows = built_gold.query(f"select * from {table_name}")  # noqa: S608 - nome vem do catálogo
    return hash(tuple(sorted(map(repr, rows))))
