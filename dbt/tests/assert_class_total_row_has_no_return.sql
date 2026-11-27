-- BR-MET-08: a linha de total de classe não gera retorno. Quem a mantém fora de AUM e fluxo de
-- gestora é conferido por assert_manager_aum_adds_up_to_fund_aum e
-- assert_manager_net_flow_adds_up_to_fund_net_flow, que filtram o total por outro caminho.
select
    cnpj,
    subclass_id,
    reference_date
from {{ ref('fct_fund_daily') }}
where is_aggregate_of_subclasses
    and (is_comparable_to_previous_day or daily_return is not null)
