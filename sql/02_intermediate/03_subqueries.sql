-- ============================================================================
-- 03 - SUBQUERIES : Requêtes imbriquées
-- ============================================================================
-- Les sous-requêtes permettent d'utiliser le résultat d'une requête
-- comme filtre, colonne ou table dans une autre requête.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- 1. Sous-requête dans WHERE (filtre scalaire)
-- ---------------------------------------------------------------------------
-- Passagers qui ont payé plus que la moyenne
SELECT Name, Fare, Pclass
FROM raw.titanic
WHERE Fare > (SELECT AVG(Fare) FROM raw.titanic)
ORDER BY Fare DESC
LIMIT 15;

-- Passagers plus âgés que l'âge moyen de leur classe
SELECT Name, Age, Pclass
FROM raw.titanic t
WHERE Age > (
    SELECT AVG(Age) 
    FROM raw.titanic 
    WHERE Pclass = t.Pclass AND Age IS NOT NULL
)
ORDER BY Pclass, Age DESC
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 2. Sous-requête avec IN
-- ---------------------------------------------------------------------------
-- Passagers partageant un ticket avec au moins une autre personne
SELECT Name, Ticket, Pclass
FROM raw.titanic
WHERE Ticket IN (
    SELECT Ticket 
    FROM raw.titanic 
    GROUP BY Ticket 
    HAVING COUNT(*) > 1
)
ORDER BY Ticket
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 3. Sous-requête avec EXISTS
-- ---------------------------------------------------------------------------
-- Passagers qui ont un "compagnon de cabine" (même cabine, personne différente)
SELECT t1.Name, t1.Cabin, t1.Pclass
FROM raw.titanic t1
WHERE t1.Cabin IS NOT NULL
  AND EXISTS (
    SELECT 1 
    FROM raw.titanic t2 
    WHERE t2.Cabin = t1.Cabin 
      AND t2.PassengerId != t1.PassengerId
)
ORDER BY t1.Cabin
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 4. Sous-requête dans SELECT (colonne calculée)
-- ---------------------------------------------------------------------------
SELECT 
    Name,
    Pclass,
    Fare,
    (SELECT AVG(Fare) FROM raw.titanic) AS fare_moy_globale,
    (SELECT AVG(Fare) FROM raw.titanic WHERE Pclass = t.Pclass) AS fare_moy_classe,
    ROUND(Fare - (SELECT AVG(Fare) FROM raw.titanic WHERE Pclass = t.Pclass), 2) AS ecart
FROM raw.titanic t
ORDER BY ecart DESC
LIMIT 15;

-- ---------------------------------------------------------------------------
-- 5. Sous-requête dans FROM (table dérivée)
-- ---------------------------------------------------------------------------
-- Statistiques sur les statistiques (méta-analyse)
SELECT 
    AVG(taux_survie) AS taux_survie_moyen_des_classes,
    MIN(taux_survie) AS pire_classe,
    MAX(taux_survie) AS meilleure_classe
FROM (
    SELECT 
        Pclass,
        ROUND(AVG(Survived) * 100, 1) AS taux_survie
    FROM raw.titanic
    GROUP BY Pclass
) stats_par_classe;

-- ---------------------------------------------------------------------------
-- 6. CTE vs Sous-requête : même résultat, style différent
-- ---------------------------------------------------------------------------

-- Version sous-requête (moins lisible)
SELECT *
FROM raw.titanic
WHERE Fare = (SELECT MAX(Fare) FROM raw.titanic);

-- Version CTE (plus lisible - PRÉFÉRER cette approche)
WITH max_fare AS (
    SELECT MAX(Fare) AS fare FROM raw.titanic
)
SELECT t.*
FROM raw.titanic t, max_fare
WHERE t.Fare = max_fare.fare;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Trouver les passagers dont l'âge est supérieur à la médiane
--        de leur sexe (sous-requête corrélée)

-- EX2 : Lister les ports d'embarquement où le taux de survie est 
--        supérieur au taux de survie global (sous-requête dans WHERE)

-- EX3 : Pour chaque passager, afficher le pourcentage de son tarif
--        par rapport au tarif total de sa classe (sous-requête dans SELECT)
