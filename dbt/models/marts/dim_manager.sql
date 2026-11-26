-- Uma linha por gestora, com o nome da versão mais recente. Gestor pessoa física vem sem nome
-- (BR-LGPD-02); `NOT_INFORMED` recebe o que não tem gestora no cadastro.
with manager_versions as (

    select
        manager_key,
        manager_name,
        manager_person_type,
        valid_from,
        cnpj,
        subclass_id,
        is_current,
        row_number() over (partition by manager_key order by valid_from desc, cnpj, subclass_id) as recency_rank
    from {{ ref('stg_fund_manager') }}

),

latest_manager_attributes as (

    select
        manager_key,
        manager_name,
        manager_person_type
    from manager_versions
    where recency_rank = 1

),

current_series_per_manager as (

    select
        manager_key,
        count(distinct cnpj || '|' || subclass_id) filter (where is_current) as current_series_count
    from manager_versions
    group by manager_key

),

registered_managers as (

    select
        latest_manager_attributes.manager_key,
        latest_manager_attributes.manager_name,
        latest_manager_attributes.manager_person_type,
        current_series_per_manager.current_series_count
    from latest_manager_attributes
    inner join current_series_per_manager
        on latest_manager_attributes.manager_key = current_series_per_manager.manager_key

),

unassigned_manager as (

    select
        'NOT_INFORMED' as manager_key,
        'Gestora não informada' as manager_name,
        'UNKNOWN' as manager_person_type,
        0 as current_series_count

)

select
    manager_key,
    manager_name,
    manager_person_type,
    current_series_count
from registered_managers
union all
select
    manager_key,
    manager_name,
    manager_person_type,
    current_series_count
from unassigned_manager
