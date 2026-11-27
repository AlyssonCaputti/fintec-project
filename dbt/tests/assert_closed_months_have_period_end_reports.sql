-- BR-MET-08: em mês fechado, o fim do período é o último dia útil do calendário e a fração de
-- séries ativas sem informe nesse dia não passa do limite (variável do projeto). Passar do limite
-- é série que parou de informar ou arquivo incompleto: o AUM do mês estaria subestimado.
select
    reference_month_start,
    period_end_date,
    active_series_count,
    series_without_period_end_report
from {{ ref('int_period_end_dates') }}
where is_closed_month
    and series_without_period_end_report
        > {{ var('maximum_series_without_period_end_share') }} * active_series_count
