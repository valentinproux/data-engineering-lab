{{
    config(
        materialized='table'
    )
}}

/*
    Démographie des passagers avec métriques de survie.
    
    Dimensions : tranche d'âge, genre, classe.
*/

with passengers as (
    select * from {{ ref('stg_titanic') }}
),

categorized as (
    select 
        *,
        case 
            when age < 12 then '01_Child'
            when age < 18 then '02_Teenager'
            when age < 35 then '03_Young_Adult'
            when age < 60 then '04_Adult'
            else '05_Senior'
        end as age_group
    from passengers
)

select 
    age_group,
    gender,
    ticket_class,
    count(*) as passenger_count,
    round(avg(case when survived then 1.0 else 0.0 end) * 100, 1) as survival_rate_pct,
    round(avg(fare_amount), 2) as avg_fare,
    round(avg(family_size), 1) as avg_family_size,
    round(avg(age), 1) as avg_age
from categorized
group by age_group, gender, ticket_class
order by age_group, gender, ticket_class
