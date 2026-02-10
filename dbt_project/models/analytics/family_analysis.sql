{{
    config(
        materialized='table'
    )
}}

/*
    Analyse de l'impact de la structure familiale sur la survie.
*/

with passengers as (
    select * from {{ ref('stg_titanic') }}
),

family_categorized as (
    select 
        *,
        case 
            when family_size = 0 then 'Solo'
            when family_size = 1 then 'Couple'
            when family_size <= 3 then 'Small Family'
            else 'Large Family'
        end as family_type
    from passengers
)

select 
    family_type,
    ticket_class,
    count(*) as passenger_count,
    round(avg(case when survived then 1.0 else 0.0 end) * 100, 1) as survival_rate_pct,
    round(avg(fare_amount), 2) as avg_fare,
    round(avg(age), 1) as avg_age,
    sum(case when survived then 1 else 0 end) as survivors,
    sum(case when not survived then 1 else 0 end) as non_survivors
from family_categorized
group by family_type, ticket_class
order by family_type, ticket_class
