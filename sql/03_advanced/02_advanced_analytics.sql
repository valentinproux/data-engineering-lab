-- ============================================================================
-- 02 - ANALYTICS AVANCÉES : Techniques de Data Engineering
-- ============================================================================
-- Techniques avancées utilisées quotidiennement en Data Engineering.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. GROUPING SETS - Agrégations multiples en une seule requête
-- ---------------------------------------------------------------------------
SELECT 
    Pclass,
    Sex,
    COUNT(*) AS nb_passagers,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie_pct,
    ROUND(AVG(Fare), 2) AS tarif_moyen
FROM raw.titanic
GROUP BY GROUPING SETS (
    (Pclass, Sex),    -- Par classe et sexe
    (Pclass),          -- Par classe seulement
    (Sex),             -- Par sexe seulement
    ()                 -- Total global
)
ORDER BY Pclass NULLS LAST, Sex NULLS LAST;

-- ---------------------------------------------------------------------------
-- 2. CUBE et ROLLUP
-- ---------------------------------------------------------------------------
-- ROLLUP : hiérarchie (Pclass → Sex → total)
SELECT 
    Pclass,
    Sex,
    Embarked,
    COUNT(*) AS nb,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie
FROM raw.titanic
WHERE Embarked IS NOT NULL
GROUP BY ROLLUP (Pclass, Sex, Embarked)
ORDER BY Pclass NULLS LAST, Sex NULLS LAST, Embarked NULLS LAST;

-- ---------------------------------------------------------------------------
-- 3. QUALIFY - Filtrer sur les fonctions de fenêtrage
-- ---------------------------------------------------------------------------
-- Top 2 des passagers les plus chers par classe et sexe
SELECT 
    Name, Pclass, Sex, Fare,
    RANK() OVER (PARTITION BY Pclass, Sex ORDER BY Fare DESC) AS rang
FROM raw.titanic
QUALIFY rang <= 2
ORDER BY Pclass, Sex, rang;

-- ---------------------------------------------------------------------------
-- 4. SAMPLE et TABLESAMPLE - Échantillonnage
-- ---------------------------------------------------------------------------
-- 10% aléatoire des données
SELECT * FROM raw.titanic USING SAMPLE 10%;

-- 50 lignes aléatoires
SELECT * FROM raw.titanic USING SAMPLE 50 ROWS;

-- ---------------------------------------------------------------------------
-- 5. Expressions régulières (REGEXP)
-- ---------------------------------------------------------------------------
-- Extraire les titres des noms
SELECT 
    Name,
    REGEXP_EXTRACT(Name, ', ([A-Za-z]+)\.', 1) AS titre,
    REGEXP_EXTRACT(Name, '^([^,]+)', 1) AS nom_famille
FROM raw.titanic
LIMIT 15;

-- Statistiques par titre
SELECT 
    REGEXP_EXTRACT(Name, ', ([A-Za-z]+)\.', 1) AS titre,
    COUNT(*) AS nb,
    ROUND(AVG(Age), 1) AS age_moyen,
    ROUND(AVG(Survived) * 100, 1) AS taux_survie_pct
FROM raw.titanic
GROUP BY titre
HAVING COUNT(*) >= 5
ORDER BY nb DESC;

-- ---------------------------------------------------------------------------
-- 6. Exporter en différents formats (DuckDB)
-- ---------------------------------------------------------------------------
-- Exporter en CSV
-- COPY (SELECT * FROM raw.titanic) TO 'data/exports/titanic_export.csv' (HEADER, DELIMITER ',');

-- Exporter en Parquet (format colonne, très efficace)
-- COPY (SELECT * FROM raw.titanic) TO 'data/exports/titanic_export.parquet' (FORMAT PARQUET);

-- Exporter en JSON
-- COPY (SELECT * FROM raw.titanic LIMIT 10) TO 'data/exports/titanic_sample.json';

-- ---------------------------------------------------------------------------
-- 7. Créer des vues matérialisées (pattern staging)
-- ---------------------------------------------------------------------------
-- Vue staging nettoyée
CREATE OR REPLACE VIEW staging.titanic AS
SELECT 
    PassengerId AS passenger_id,
    TRIM(Name) AS full_name,
    REGEXP_EXTRACT(Name, ', ([A-Za-z]+)\.', 1) AS title,
    CASE Sex WHEN 'male' THEN 'M' ELSE 'F' END AS gender,
    COALESCE(Age, 29.7) AS age,
    Pclass AS ticket_class,
    ROUND(Fare, 2) AS fare_amount,
    COALESCE(Embarked, 'S') AS embarkation_port,
    SibSp + Parch AS family_size,
    CASE WHEN Cabin IS NOT NULL THEN TRUE ELSE FALSE END AS has_cabin,
    Survived::BOOLEAN AS survived
FROM raw.titanic;

-- Vérifier la vue
SELECT * FROM staging.titanic LIMIT 5;

-- Vue analytics avec métriques
CREATE OR REPLACE VIEW analytics.passenger_summary AS
SELECT 
    ticket_class,
    gender,
    title,
    COUNT(*) AS passenger_count,
    ROUND(AVG(age), 1) AS avg_age,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    SUM(CASE WHEN survived THEN 1 ELSE 0 END) AS survivors,
    ROUND(AVG(CASE WHEN survived THEN 1.0 ELSE 0.0 END) * 100, 1) AS survival_rate_pct,
    ROUND(AVG(family_size), 1) AS avg_family_size
FROM staging.titanic
GROUP BY ticket_class, gender, title;

SELECT * FROM analytics.passenger_summary
ORDER BY survival_rate_pct DESC;

-- ---------------------------------------------------------------------------
-- 8. Analyse de qualité des données (Data Quality)
-- ---------------------------------------------------------------------------
SELECT 
    'raw.titanic' AS table_name,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT PassengerId) AS unique_ids,
    -- Complétude par colonne
    ROUND(COUNT(Age)::FLOAT / COUNT(*) * 100, 1) AS age_completeness_pct,
    ROUND(COUNT(Cabin)::FLOAT / COUNT(*) * 100, 1) AS cabin_completeness_pct,
    ROUND(COUNT(Embarked)::FLOAT / COUNT(*) * 100, 1) AS embarked_completeness_pct,
    -- Valeurs aberrantes potentielles
    SUM(CASE WHEN Age < 0 OR Age > 120 THEN 1 ELSE 0 END) AS age_outliers,
    SUM(CASE WHEN Fare < 0 THEN 1 ELSE 0 END) AS negative_fares,
    -- Doublons
    COUNT(*) - COUNT(DISTINCT PassengerId) AS duplicate_ids
FROM raw.titanic;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Utiliser GROUPING SETS pour calculer le taux de survie par :
--        (Pclass, Embarked), (Pclass), (Embarked), et total

-- EX2 : Extraire le prénom de chaque passager avec REGEXP et afficher
--        les 10 prénoms les plus courants

-- EX3 : Créer une vue analytics.survival_dashboard qui combine
--        toutes les dimensions d'analyse en un seul rapport

-- EX4 : Écrire une requête de data quality qui vérifie :
--        - Pas de doublons sur PassengerId
--        - Survived est toujours 0 ou 1
--        - Pclass est toujours 1, 2 ou 3
--        - Fare est toujours >= 0
