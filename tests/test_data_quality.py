"""
Tests de qualité des données - raw.titanic
============================================
Exécution : pytest tests/ -v
"""

import pytest


class TestRawTitanicCompleteness:
    """Tests de complétude sur raw.titanic."""

    def test_row_count(self, raw_titanic):
        """Le dataset Titanic doit avoir exactement 891 lignes."""
        assert len(raw_titanic) == 891

    def test_column_count(self, raw_titanic):
        """Le dataset doit avoir 12 colonnes."""
        assert len(raw_titanic.columns) == 12

    def test_passenger_id_not_null(self, raw_titanic):
        """PassengerId ne doit jamais être NULL."""
        assert raw_titanic['PassengerId'].notna().all()

    def test_name_not_null(self, raw_titanic):
        """Name ne doit jamais être NULL."""
        assert raw_titanic['Name'].notna().all()

    def test_survived_not_null(self, raw_titanic):
        """Survived ne doit jamais être NULL."""
        assert raw_titanic['Survived'].notna().all()


class TestRawTitanicUniqueness:
    """Tests d'unicité sur raw.titanic."""

    def test_passenger_id_unique(self, raw_titanic):
        """PassengerId doit être unique."""
        assert raw_titanic['PassengerId'].is_unique

    def test_no_full_duplicates(self, raw_titanic):
        """Pas de lignes complètement dupliquées."""
        assert raw_titanic.duplicated().sum() == 0


class TestRawTitanicValidity:
    """Tests de validité des valeurs."""

    def test_survived_values(self, raw_titanic):
        """Survived doit être 0 ou 1."""
        assert set(raw_titanic['Survived'].unique()).issubset({0, 1})

    def test_pclass_values(self, raw_titanic):
        """Pclass doit être 1, 2 ou 3."""
        assert set(raw_titanic['Pclass'].unique()).issubset({1, 2, 3})

    def test_sex_values(self, raw_titanic):
        """Sex doit être 'male' ou 'female'."""
        assert set(raw_titanic['Sex'].unique()).issubset({'male', 'female'})

    def test_embarked_values(self, raw_titanic):
        """Embarked doit être S, C, Q ou NULL."""
        valid = raw_titanic['Embarked'].dropna().unique()
        assert set(valid).issubset({'S', 'C', 'Q'})

    def test_age_range(self, raw_titanic):
        """L'âge doit être entre 0 et 120."""
        ages = raw_titanic['Age'].dropna()
        assert (ages >= 0).all()
        assert (ages <= 120).all()

    def test_fare_non_negative(self, raw_titanic):
        """Le tarif doit être >= 0."""
        assert (raw_titanic['Fare'] >= 0).all()

    def test_sibsp_non_negative(self, raw_titanic):
        """SibSp doit être >= 0."""
        assert (raw_titanic['SibSp'] >= 0).all()

    def test_parch_non_negative(self, raw_titanic):
        """Parch doit être >= 0."""
        assert (raw_titanic['Parch'] >= 0).all()


class TestRawTitanicStatistics:
    """Tests statistiques (sanity checks)."""

    def test_survival_rate_reasonable(self, raw_titanic):
        """Le taux de survie doit être entre 30% et 40%."""
        rate = raw_titanic['Survived'].mean()
        assert 0.30 <= rate <= 0.40

    def test_average_age_reasonable(self, raw_titanic):
        """L'âge moyen doit être entre 25 et 35 ans."""
        avg_age = raw_titanic['Age'].mean()
        assert 25 <= avg_age <= 35

    def test_class_distribution(self, raw_titanic):
        """Chaque classe doit avoir au moins 100 passagers."""
        for pclass in [1, 2, 3]:
            count = (raw_titanic['Pclass'] == pclass).sum()
            assert count >= 100, f"Classe {pclass} n'a que {count} passagers"

    def test_gender_distribution(self, raw_titanic):
        """Il doit y avoir plus d'hommes que de femmes."""
        males = (raw_titanic['Sex'] == 'male').sum()
        females = (raw_titanic['Sex'] == 'female').sum()
        assert males > females
