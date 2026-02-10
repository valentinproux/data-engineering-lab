"""
Tests des transformations - staging.stg_titanic
=================================================
Ces tests vérifient que le pipeline de transformation 
fonctionne correctement.

Prérequis : Exécuter d'abord scripts/02_transform_data.py

Exécution : pytest tests/test_transformations.py -v
"""

import pytest


class TestStagingCompleteness:
    """Tests de complétude sur staging.stg_titanic."""

    def test_no_rows_lost(self, raw_titanic, staging_titanic):
        """Le staging ne doit pas perdre de lignes."""
        assert len(staging_titanic) == len(raw_titanic)

    def test_no_null_age(self, staging_titanic):
        """L'âge doit être imputé (aucun NULL)."""
        assert staging_titanic['age'].notna().all()

    def test_no_null_embarkation(self, staging_titanic):
        """Le port d'embarquement ne doit pas être NULL."""
        assert staging_titanic['embarkation_port'].notna().all()

    def test_no_null_gender(self, staging_titanic):
        """Le genre ne doit pas être NULL."""
        assert staging_titanic['gender'].notna().all()


class TestStagingTransformations:
    """Tests des transformations appliquées."""

    def test_gender_standardized(self, staging_titanic):
        """Le genre doit être M ou F."""
        assert set(staging_titanic['gender'].unique()) == {'M', 'F'}

    def test_title_group_values(self, staging_titanic):
        """title_group doit être dans les valeurs attendues."""
        expected = {'Mr', 'Mrs', 'Miss', 'Master', 'Other'}
        actual = set(staging_titanic['title_group'].unique())
        assert actual.issubset(expected)

    def test_embarkation_port_values(self, staging_titanic):
        """embarkation_port doit être S, C ou Q."""
        expected = {'S', 'C', 'Q'}
        actual = set(staging_titanic['embarkation_port'].unique())
        assert actual.issubset(expected)

    def test_family_size_calculation(self, staging_titanic):
        """family_size = siblings_spouses + parents_children."""
        computed = staging_titanic['siblings_spouses'] + staging_titanic['parents_children']
        assert (staging_titanic['family_size'] == computed).all()

    def test_ticket_class_preserved(self, raw_titanic, staging_titanic):
        """La classe doit être préservée telle quelle."""
        raw_classes = set(raw_titanic['Pclass'].unique())
        stg_classes = set(staging_titanic['ticket_class'].unique())
        assert raw_classes == stg_classes

    def test_passenger_id_preserved(self, raw_titanic, staging_titanic):
        """Tous les PassengerId doivent être préservés."""
        raw_ids = set(raw_titanic['PassengerId'])
        stg_ids = set(staging_titanic['passenger_id'])
        assert raw_ids == stg_ids


class TestStagingImputations:
    """Tests spécifiques à l'imputation."""

    def test_imputation_flag_exists(self, staging_titanic):
        """Le flag age_was_imputed doit exister."""
        assert 'age_was_imputed' in staging_titanic.columns

    def test_imputation_count_matches(self, raw_titanic, staging_titanic):
        """Le nombre d'imputations doit correspondre aux NULL originaux."""
        original_nulls = raw_titanic['Age'].isna().sum()
        imputed_count = staging_titanic['age_was_imputed'].sum()
        assert original_nulls == imputed_count

    def test_imputed_ages_reasonable(self, staging_titanic):
        """Les âges imputés doivent être raisonnables (0-80)."""
        imputed = staging_titanic[staging_titanic['age_was_imputed']]['age']
        if len(imputed) > 0:
            assert (imputed >= 0).all()
            assert (imputed <= 80).all()
