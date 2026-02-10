-- ============================================================================
-- 01 - SELECT : Les bases de la lecture de données
-- ============================================================================
-- Dataset : raw.titanic (891 passagers du Titanic)
-- Colonnes : PassengerId, Survived, Pclass, Name, Sex, Age, SibSp, Parch,
--            Ticket, Fare, Cabin, Embarked
-- ============================================================================

-- Connexion : duckdb data/warehouse.duckdb

-- ---------------------------------------------------------------------------
-- 1. Sélectionner toutes les colonnes
-- ---------------------------------------------------------------------------
SELECT * FROM raw.titanic LIMIT 10;

-- ---------------------------------------------------------------------------
-- 2. Sélectionner des colonnes spécifiques
-- ---------------------------------------------------------------------------
SELECT Name, Age, Sex, Pclass
FROM raw.titanic
LIMIT 10;

-- ---------------------------------------------------------------------------
-- 3. Renommer les colonnes avec AS (alias)
-- ---------------------------------------------------------------------------
SELECT 
    Name        AS nom_passager,
    Age         AS age,
    Pclass      AS classe,
    Fare        AS prix_billet,
    Survived    AS a_survecu
FROM raw.titanic
LIMIT 10;

-- ---------------------------------------------------------------------------
-- 4. Colonnes calculées
-- ---------------------------------------------------------------------------
SELECT 
    Name,
    Age,
    Age * 12 AS age_en_mois,
    ROUND(Fare * 15.5, 2) AS prix_en_euros_2024,
    SibSp + Parch AS famille_a_bord
FROM raw.titanic
LIMIT 10;

-- ---------------------------------------------------------------------------
-- 5. DISTINCT - Valeurs uniques
-- ---------------------------------------------------------------------------
-- Quelles classes existent ?
SELECT DISTINCT Pclass FROM raw.titanic ORDER BY Pclass;

-- Quels ports d'embarquement ?
SELECT DISTINCT Embarked FROM raw.titanic;

-- Combinaisons uniques classe / sexe
SELECT DISTINCT Pclass, Sex 
FROM raw.titanic
ORDER BY Pclass, Sex;

-- ---------------------------------------------------------------------------
-- 6. Compter les lignes
-- ---------------------------------------------------------------------------
SELECT COUNT(*) AS total_passagers FROM raw.titanic;

-- ---------------------------------------------------------------------------
-- 7. ORDER BY - Trier les résultats
-- ---------------------------------------------------------------------------
-- Les 10 passagers les plus âgés
SELECT Name, Age, Pclass
FROM raw.titanic
WHERE Age IS NOT NULL
ORDER BY Age DESC
LIMIT 10;

-- Les billets les plus chers
SELECT Name, Fare, Pclass, Embarked
FROM raw.titanic
ORDER BY Fare DESC
LIMIT 10;

-- ---------------------------------------------------------------------------
-- EXERCICES
-- ---------------------------------------------------------------------------

-- EX1 : Afficher le nom, l'âge et le prix du billet des 20 premiers passagers

-- EX2 : Lister tous les noms de passagers triés par ordre alphabétique

-- EX3 : Afficher les combinaisons uniques de (Survived, Pclass)

-- EX4 : Créer une colonne "prix_par_personne" = Fare / (1 + SibSp + Parch)
--        pour les 15 premiers passagers
