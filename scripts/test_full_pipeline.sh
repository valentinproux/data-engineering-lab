#!/bin/bash
# ============================================================
# Test du pipeline complet
# ============================================================
# Vérifie que tous les composants fonctionnent avant de lancer
# le master pipeline en production.
#
# Usage :
#   chmod +x scripts/test_full_pipeline.sh
#   ./scripts/test_full_pipeline.sh

set -e

PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PYTHON="$PROJECT_ROOT/.venv/bin/python"
DBT="$PROJECT_ROOT/.venv/bin/dbt"
NAO="$PROJECT_ROOT/nao/.venv/bin/nao"

echo "========================================"
echo "  TEST PIPELINE COMPLET"
echo "========================================"
echo ""

PASS=0
FAIL=0

run_test() {
    local name="$1"
    local cmd="$2"
    
    echo -n "  Testing $name... "
    if eval "$cmd" > /dev/null 2>&1; then
        echo "✅ OK"
        PASS=$((PASS + 1))
    else
        echo "❌ FAIL"
        FAIL=$((FAIL + 1))
    fi
}

# ── 1. Environnement ─────────────────────────────────────────
echo "1. Environnement"
run_test "Python (.venv)" "$PYTHON --version"
run_test "DuckDB database" "test -f $PROJECT_ROOT/data/warehouse.duckdb"
run_test "dbt binary" "$DBT --version"
run_test "NAO binary" "$NAO --version"
run_test "Ollama running" "curl -s http://localhost:11434/api/tags > /dev/null"
echo ""

# ── 2. DuckDB ────────────────────────────────────────────────
echo "2. DuckDB (données)"
run_test "raw.titanic exists" "$PYTHON -c \"import duckdb; c=duckdb.connect('$PROJECT_ROOT/data/warehouse.duckdb',read_only=True); print(c.execute('SELECT COUNT(*) FROM raw.titanic').fetchone()[0]); c.close()\""
run_test "staging.stg_titanic" "$PYTHON -c \"import duckdb; c=duckdb.connect('$PROJECT_ROOT/data/warehouse.duckdb',read_only=True); c.execute('SELECT 1 FROM staging.stg_titanic LIMIT 1'); c.close()\""
echo ""

# ── 3. dbt ───────────────────────────────────────────────────
echo "3. dbt"
run_test "dbt debug" "cd $PROJECT_ROOT/dbt_project && $DBT debug"
run_test "dbt run" "cd $PROJECT_ROOT/dbt_project && $DBT run"
echo ""

# ── 4. NAO client ────────────────────────────────────────────
echo "4. NAO client"
run_test "NAO client import" "$PYTHON -c \"import sys; sys.path.insert(0,'$PROJECT_ROOT'); from nao.client import NAOClient; c=NAOClient(); print(c.health_check())\""
run_test "NAO SQL direct" "$PYTHON -c \"import sys; sys.path.insert(0,'$PROJECT_ROOT'); from nao.client import NAOClient; c=NAOClient(); r=c.execute_sql('SELECT COUNT(*) FROM staging.stg_titanic'); assert r.success\""
echo ""

# ── 5. Pipeline (dry run - skip API) ────────────────────────
echo "5. Pipeline (rapport seul)"
run_test "NAO report flow" "cd $PROJECT_ROOT && $PYTHON flows/nao_integration_flow.py"
echo ""

# ── Résumé ───────────────────────────────────────────────────
TOTAL=$((PASS + FAIL))
echo "========================================"
echo "  RÉSULTATS : $PASS/$TOTAL tests OK"
if [ $FAIL -eq 0 ]; then
    echo "  ✅ Tous les tests passent !"
    echo "  Tu peux lancer : make flow-master"
else
    echo "  ⚠️  $FAIL test(s) échoué(s)"
    echo "  Corrige les erreurs avant de lancer le pipeline."
fi
echo "========================================"

exit $FAIL
