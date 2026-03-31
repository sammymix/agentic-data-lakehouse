
    
    

select
    merchant_id as unique_field,
    count(*) as n_records

from "lakehouse"."dbt_dev"."mart_merchant_health"
where merchant_id is not null
group by merchant_id
having count(*) > 1


