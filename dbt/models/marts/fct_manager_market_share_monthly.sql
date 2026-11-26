-- Participação da gestora no AUM do tipo de fundo, por mês (BR-MET-09). A SPEC §6 dá o grão
-- gestora × mês aos fluxos; a participação exige o tipo de fundo no grão, por isso é outro mart.
with manager_aum_by_fund_type as (

    select
        manager_key,
        fund_type,
        reference_month_start,
        cast(round(assets_under_management, 2) as decimal(38, 2)) as assets_under_management
    from {{ ref('int_manager_attribution_monthly') }}

),

aum_with_fund_type_total as (

    select
        manager_key,
        fund_type,
        reference_month_start,
        assets_under_management,
        cast(
            sum(assets_under_management) over (partition by fund_type, reference_month_start)
            as decimal(38, 2)
        ) as fund_type_assets_under_management
    from manager_aum_by_fund_type

)

select
    manager_key,
    fund_type,
    reference_month_start,
    assets_under_management,
    fund_type_assets_under_management,
    case
        when fund_type_assets_under_management > 0
            then {{ divide_decimal('assets_under_management', 2, 'fund_type_assets_under_management', 2) }}
    end as market_share
from aum_with_fund_type_total
