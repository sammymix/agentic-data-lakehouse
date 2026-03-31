
    
    

with all_values as (

    select
        risk_tier as value_field,
        count(*) as n_records

    from "lakehouse"."dbt_dev"."mart_merchant_health"
    group by risk_tier

)

select *
from all_values
where value_field not in (
    'high','medium','low'
)


