
    
    

with all_values as (

    select
        is_active_user as value_field,
        count(*) as n_records

    from "lakehouse"."dbt_dev"."stg_user_sessions"
    group by is_active_user

)

select *
from all_values
where value_field not in (
    'True','False'
)


