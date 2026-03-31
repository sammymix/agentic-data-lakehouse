
    
    

with all_values as (

    select
        engagement_tier as value_field,
        count(*) as n_records

    from "lakehouse"."dbt_dev"."int_user_merchant_interactions"
    group by engagement_tier

)

select *
from all_values
where value_field not in (
    'high','medium','low'
)


