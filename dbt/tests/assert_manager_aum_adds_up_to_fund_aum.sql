-- Sem dupla contagem classe/subclasse nem fundo dividido a mais entre gestoras (BR-MET-08): o AUM
-- somado das gestoras fecha com o PL das séries no fim do período, a menos do arredondamento a
-- centavos de cada linha de gestora. O total das séries é filtrado aqui por um caminho
-- independente da marca is_aggregate_of_subclasses: descarta a linha com subclasse vazia quando
-- existe outra linha da mesma classe e data com subclasse preenchida.
with manager_totals as (

    select
        reference_month_start,
        sum(assets_under_management) as managers_assets,
        count(*) as manager_row_count
    from {{ ref('fct_manager_flows_monthly') }}
    group by reference_month_start

),

series_totals as (

    select
        stg_fund_daily.reference_month_start,
        sum(stg_fund_daily.net_asset_value) as series_assets
    from {{ ref('stg_fund_daily') }} as stg_fund_daily
    inner join {{ ref('int_period_end_dates') }} as period_end_dates
        on stg_fund_daily.reference_month_start = period_end_dates.reference_month_start
        and stg_fund_daily.reference_date = period_end_dates.period_end_date
    where not (
        stg_fund_daily.subclass_id = ''
        and exists (
            select 1
            from {{ ref('stg_fund_daily') }} as sibling_subclass
            where sibling_subclass.cnpj = stg_fund_daily.cnpj
                and sibling_subclass.reference_date = stg_fund_daily.reference_date
                and sibling_subclass.subclass_id <> ''
        )
    )
    group by stg_fund_daily.reference_month_start

)

select
    manager_totals.reference_month_start,
    manager_totals.managers_assets,
    series_totals.series_assets
from manager_totals
left join series_totals
    on manager_totals.reference_month_start = series_totals.reference_month_start
where abs(manager_totals.managers_assets - coalesce(series_totals.series_assets, 0))
    > 0.005 * manager_totals.manager_row_count
