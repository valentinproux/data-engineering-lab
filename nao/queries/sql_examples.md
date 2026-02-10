# Exemples de requêtes SQL

## Taux de survie par classe

```sql
SELECT
    ticket_class,
    COUNT(*) AS total_passengers,
    SUM(CASE WHEN survived THEN 1 ELSE 0 END) AS survivors,
    ROUND(100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*), 1) AS survival_rate_pct
FROM staging.stg_titanic
GROUP BY ticket_class
ORDER BY ticket_class;
```

## Taux de survie par genre

```sql
SELECT
    gender,
    COUNT(*) AS total,
    ROUND(100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*), 1) AS survival_rate_pct
FROM staging.stg_titanic
GROUP BY gender;
```

## Voyageurs seuls vs en famille

```sql
SELECT
    CASE WHEN family_size = 0 THEN 'Seul' ELSE 'En famille' END AS travel_type,
    COUNT(*) AS total,
    ROUND(100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*), 1) AS survival_rate_pct
FROM staging.stg_titanic
GROUP BY travel_type;
```

## Distribution des âges par classe

```sql
SELECT
    ticket_class,
    ROUND(AVG(age), 1) AS age_moyen,
    ROUND(MIN(age), 1) AS age_min,
    ROUND(MAX(age), 1) AS age_max,
    ROUND(MEDIAN(age), 1) AS age_median
FROM staging.stg_titanic
GROUP BY ticket_class
ORDER BY ticket_class;
```

## Passagers par port d'embarquement

```sql
SELECT
    embarkation_port,
    COUNT(*) AS total,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER(), 1) AS pct_total
FROM staging.stg_titanic
GROUP BY embarkation_port
ORDER BY total DESC;
```

## Taux de survie enfants vs adultes

```sql
SELECT
    CASE
        WHEN age < 12 THEN 'Enfant (<12)'
        WHEN age < 18 THEN 'Adolescent (12-17)'
        ELSE 'Adulte (18+)'
    END AS age_category,
    COUNT(*) AS total,
    ROUND(100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*), 1) AS survival_rate_pct
FROM staging.stg_titanic
GROUP BY age_category
ORDER BY age_category;
```

## Titanic enrichi avec données pays

```sql
SELECT
    embarkation_country,
    embarkation_city,
    country_population,
    COUNT(*) AS passengers,
    ROUND(100.0 * SUM(CASE WHEN survived THEN 1 ELSE 0 END) / COUNT(*), 1) AS survival_rate_pct
FROM analytics.analytics_titanic_enriched
GROUP BY embarkation_country, embarkation_city, country_population
ORDER BY passengers DESC;
```

## Météo des ports du Titanic

```sql
SELECT
    port_city,
    COUNT(*) AS nb_days,
    ROUND(AVG(temp_mean_celsius), 1) AS avg_temp,
    ROUND(SUM(precipitation_mm), 1) AS total_precip_mm,
    ROUND(MAX(wind_max_kmh), 1) AS max_wind
FROM staging.stg_weather
GROUP BY port_city;
```

## Top 10 tarifs les plus élevés

```sql
SELECT
    passenger_id,
    full_name,
    ticket_class,
    fare_amount,
    survived,
    embarkation_port
FROM staging.stg_titanic
ORDER BY fare_amount DESC
LIMIT 10;
```
