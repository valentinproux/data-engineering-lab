-- ============================================================================
-- 01 - PIVOT / UNPIVOT : Restructurer les données
-- ============================================================================
-- DuckDB supporte nativement PIVOT et UNPIVOT, des outils essentiels
-- pour transformer la forme des données.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. PIVOT - Transformer des lignes en colonnes
-- ---------------------------------------------------------------------------
-- Taux de survie par classe et sexe (format tableau croisé)
PIVOT (
    SELECT 
        Pclass,
        Sex,
        ROUND(AVG(Survived) * 100, 1) AS taux_survie
    FROM raw.titanic
    GROUP BY Pclass, Sex
)
ON Sex
USING FIRST(taux_survie)
ORDER BY Pclass;

-- Nombre de passagers par port et classe
PIVOT (
    SELECT 
        Embarked,
        Pclass,
        COUNT(*) AS nb
    FROM raw.titanic
    WHERE Embarked IS NOT NULL
    GROUP BY Embarked, Pclass
)
ON Pclass
USING SUM(nb)
ORDER BY Embarked;

-- ---------------------------------------------------------------------------
-- 2. PIVOT avec plusieurs métriques
-- ---------------------------------------------------------------------------
-- Tableau récapitulatif complet par classe
SELECT 
    Pclass,
    COUNT(*) AS total,
    SUM(CASE WHEN Sex = 'male' THEN 1 ELSE 0 END) AS hommes,
    SUM(CASE WHEN Sex = 'female' THEN 1 ELSE 0 END) AS femmes,
    ROUND(AVG(CASE WHEN Sex = 'male' THEN Survived END) * 100, 1) AS survie_hommes_pct,
    ROUND(AVG(CASE WHEN Sex = 'female' THEN Survived END) * 100, 1) AS survie_femmes_pct,
    ROUND(AVG(Age), 1) AS age_moyen,
    ROUND(AVG(Fare), 2) AS tarif_moyen
FROM raw.titanic
GROUP BY Pclass
ORDER BY Pclass;

-- ---------------------------------------------------------------------------
-- 3. UNPIVOT - Transformer des colonnes en lignes
-- ---------------------------------------------------------------------------
-- Créer une vue "longue" des métriques numériques
WITH passenger_metrics AS (
    SELECT 
        PassengerId,
        Name,
        Age,
        Fare,
        CAST(SibSp AS DOUBLE) AS SibSp,
        CAST(Parch AS DOUBLE) AS Parch
    FROM raw.titanic
    WHERE Age IS NOT NULL
    LIMIT 5
)
UNPIVOT passenger_metrics
ON Age, Fare, SibSp, Parch
INTO NAME metric VALUE value;

-- ---------------------------------------------------------------------------
-- 4. Application Data Engineering : créer un rapport dynamique
-- ---------------------------------------------------------------------------
WITH survival_by_category AS (
    SELECT 
        'Classe 1' AS categorie,
        ROUND(AVG(CASE WHEN Pclass = 1 THEN Survived END) * 100, 1) AS taux
    FROM raw.titanic
    UNION ALL
    SELECT 'Classe 2', ROUND(AVG(CASE WHEN Pclass = 2 THEN Survived END) * 100, 1)
    FROM raw.titanic
    UNION ALL
    SELECT 'Classe 3', ROUND(AVG(CASE WHEN Pclass = 3 THEN Survived END) * 100, 1)
    FROM raw.titanic
    UNION ALL
    SELECT 'Femmes', ROUND(AVG(CASE WHEN Sex = 'female' THEN Survived END) * 100, 1)
    FROM raw.titanic
    UNION ALL
    SELECT 'Hommes', ROUND(AVG(CASE WHEN Sex = 'male' THEN Survived END) * 100, 1)
    FROM raw.titanic
    UNION ALL
    SELECT 'Enfants (<12)', ROUND(AVG(CASE WHEN Age < 12 THEN Survived END) * 100, 1)
    FROM raw.titanic
    UNION ALL
    SELECT 'Adultes (12-60)', ROUND(AVG(CASE WHEN Age BETWEEN 12 AND 60 THEN Survived END) * 100, 1)
    FROM raw.titanic
    UNION ALL
    SELECT 'Seniors (>60)', ROUND(AVG(CASE WHEN Age > 60 THEN Survived END) * 100, 1)
    FROM raw.titanic
)
SELECT 
    categorie,
    taux AS taux_survie_pct,
    BAR(taux, 0, 100, 30) AS barre_visuelle
FROM survival_by_category
ORDER BY taux DESC;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Créer un tableau croisé avec en lignes les ports d'embarquement
--        et en colonnes les classes, avec le tarif moyen dans chaque cellule

-- EX2 : Créer un rapport UNPIVOT qui montre pour chaque passager (les 10 premiers)
--        toutes ses caractéristiques numériques en format long

-- EX3 : Produire un "dashboard SQL" qui affiche avec BAR() :
--        le taux de survie par port d'embarquement
