
    
    

with all_values as (

    select
        is_retained as value_field,
        count(*) as n_records

    from "lakehouse"."dbt_dev"."mart_user_cohorts"
    group by is_retained

)

select *
from all_values
where value_field not in (
    'True','False'
)


