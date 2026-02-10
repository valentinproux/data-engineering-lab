#!/bin/bash
# ============================================================
# Setup NAO - Agent Analytics Conversationnel
# ============================================================
# Ce script installe et configure NAO pour le projet
# Data Engineering Lab.
#
# NAO requiert Python >= 3.10. Ce script utilise un venv séparé
# dans nao/.venv avec Python 3.12 (Homebrew).
#
# Usage :
#   chmod +x scripts/setup_nao.sh
#   ./scripts/setup_nao.sh

set -e

echo "========================================"
echo "  Setup NAO - Data Engineering Lab"
echo "========================================"
echo ""

PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NAO_DIR="$PROJECT_ROOT/nao"

# ── 1. Trouver Python 3.10+ ─────────────────────────────────
echo "1. Recherche de Python 3.10+..."
PYTHON312=$(which python3.12 2>/dev/null || true)
PYTHON311=$(which python3.11 2>/dev/null || true)
PYTHON310=$(which python3.10 2>/dev/null || true)

if [ -n "$PYTHON312" ]; then
    PYTHON_FOR_NAO="$PYTHON312"
elif [ -n "$PYTHON311" ]; then
    PYTHON_FOR_NAO="$PYTHON311"
elif [ -n "$PYTHON310" ]; then
    PYTHON_FOR_NAO="$PYTHON310"
else
    echo "   ❌ Python 3.10+ non trouvé !"
    echo "   Installe Python 3.12 avec : brew install python@3.12"
    exit 1
fi

echo "   ✅ Trouvé : $PYTHON_FOR_NAO ($($PYTHON_FOR_NAO --version))"
echo ""

# ── 2. Créer le venv NAO ────────────────────────────────────
echo "2. Création du venv NAO (nao/.venv)..."
if [ ! -f "$NAO_DIR/.venv/bin/python" ]; then
    $PYTHON_FOR_NAO -m venv "$NAO_DIR/.venv"
    echo "   ✅ Venv créé"
else
    echo "   ✅ Venv existe déjà"
fi
echo ""

# ── 3. Installer nao-core ───────────────────────────────────
echo "3. Installation de nao-core..."
"$NAO_DIR/.venv/bin/pip" install --quiet --upgrade pip
"$NAO_DIR/.venv/bin/pip" install --quiet nao-core
echo "   ✅ nao-core installé ($("$NAO_DIR/.venv/bin/nao" --version 2>/dev/null || echo 'version inconnue'))"
echo ""

# ── 4. Créer le fichier .env ────────────────────────────────
echo "4. Configuration du fichier .env..."
if [ ! -f "$NAO_DIR/.env" ]; then
    cp "$NAO_DIR/.env.example" "$NAO_DIR/.env"
    echo "   ✅ .env créé depuis .env.example"
    echo "   ⚠️  N'oublie pas d'ajouter ta clé API dans nao/.env"
else
    echo "   ✅ .env existe déjà"
fi
echo ""

# ── 5. Vérifier la base DuckDB ──────────────────────────────
echo "5. Vérification de la base DuckDB..."
DB_PATH="$PROJECT_ROOT/data/warehouse.duckdb"
if [ -f "$DB_PATH" ]; then
    echo "   ✅ Base trouvée : $DB_PATH ($(du -h "$DB_PATH" | cut -f1))"
else
    echo "   ⚠️  Base non trouvée : $DB_PATH"
    echo "   Exécute d'abord : make init-db && make flow-api"
fi
echo ""

# ── 6. Vérifier la structure NAO ────────────────────────────
echo "6. Vérification des fichiers de contexte..."

check_file() {
    if [ -f "$1" ]; then
        echo "   ✅ $2"
    else
        echo "   ❌ $2 (manquant)"
    fi
}

check_file "$NAO_DIR/nao_config.yaml" "nao_config.yaml (config principale)"
check_file "$NAO_DIR/RULES.md" "RULES.md (règles de l'agent)"
check_file "$NAO_DIR/docs/titanic_description.md" "docs/titanic_description.md"
check_file "$NAO_DIR/docs/business_context.md" "docs/business_context.md"
check_file "$NAO_DIR/queries/sql_examples.md" "queries/sql_examples.md"
check_file "$NAO_DIR/agent/semantics/enrichment.md" "agent/semantics/enrichment.md"
echo ""

# ── Résumé ───────────────────────────────────────────────────
echo "========================================"
echo "  Setup terminé !"
echo "========================================"
echo ""
echo "Prochaines étapes :"
echo "  1. Ajouter ta clé API dans nao/.env"
echo "     OPENAI_API_KEY=sk-..."
echo ""
echo "  2. Vérifier la configuration :"
echo "     make nao-debug"
echo ""
echo "  3. Synchroniser le contexte :"
echo "     make nao-sync"
echo ""
echo "  4. Lancer le chat :"
echo "     make nao-chat"
echo "     → http://localhost:5005"
echo ""
echo "========================================"
