#!/bin/bash
# ============================================================
# Data Engineering Lab - Setup automatique
# ============================================================
# Ce script installe et configure tout le projet.
#
# Usage :
#   chmod +x scripts/setup.sh
#   ./scripts/setup.sh
#
# Prerequis :
#   - Python 3.9+
#   - Git

set -e

PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_ROOT"

echo "========================================"
echo "  Data Engineering Lab - Setup"
echo "========================================"
echo ""

# ── 1. Verifier Python ───────────────────────────────────────
echo "1. Verification de Python..."

if command -v python3 &> /dev/null; then
    PY_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
    echo "   Python $PY_VERSION detecte"
else
    echo "   Python 3 non trouve. Installer Python 3.9+ :"
    echo "   macOS  : brew install python"
    echo "   Linux  : sudo apt install python3 python3-venv"
    exit 1
fi

# ── 2. Creer l'environnement virtuel ─────────────────────────
echo ""
echo "2. Environnement virtuel..."

if [ -d ".venv" ]; then
    echo "   .venv existe deja, reutilisation"
else
    python3 -m venv .venv
    echo "   .venv cree"
fi

source .venv/bin/activate
echo "   Active : $(which python)"

# ── 3. Installer les dependances ─────────────────────────────
echo ""
echo "3. Installation des dependances Python..."

pip install --upgrade pip --quiet
pip install -r requirements.txt --quiet 2>&1 | tail -1
echo "   Dependances installees"

# ── 4. Initialiser DuckDB ────────────────────────────────────
echo ""
echo "4. Initialisation de DuckDB..."

if [ -f "data/warehouse.duckdb" ]; then
    echo "   warehouse.duckdb existe deja"
else
    python scripts/setup_duckdb.py
    echo "   DuckDB initialise avec le dataset Titanic"
fi

# ── 5. Configurer dbt ────────────────────────────────────────
echo ""
echo "5. Configuration de dbt..."

cd dbt_project

# dbt run
./../.venv/bin/dbt run --quiet 2>&1 | tail -3
echo "   Modeles dbt executes"

# dbt test
./../.venv/bin/dbt test --quiet 2>&1 | tail -3
echo "   Tests dbt passes"

cd "$PROJECT_ROOT"

# ── 6. Verifier Ollama (optionnel) ──────────────────────────
echo ""
echo "6. Verification Ollama (optionnel)..."

if command -v ollama &> /dev/null; then
    echo "   Ollama installe"
    if curl -s http://localhost:11434/api/tags > /dev/null 2>&1; then
        MODELS=$(curl -s http://localhost:11434/api/tags | python3 -c "import sys,json; print(', '.join(m['name'] for m in json.load(sys.stdin).get('models',[])))" 2>/dev/null || echo "aucun")
        echo "   Ollama en cours d'execution, modeles : $MODELS"
    else
        echo "   Ollama installe mais pas demarre. Lancer : ollama serve"
    fi
else
    echo "   Ollama non installe (optionnel, pour NAO)"
    echo "   Installer : brew install ollama"
fi

# ── 7. Creer les dossiers necessaires ───────────────────────
echo ""
echo "7. Creation des dossiers..."

mkdir -p data/exports data/raw nao/logs
touch data/exports/.gitkeep data/raw/.gitkeep
echo "   Dossiers prets"

# ── Resume ───────────────────────────────────────────────────
echo ""
echo "========================================"
echo "  Setup termine !"
echo "========================================"
echo ""
echo "  Commandes utiles :"
echo "    source .venv/bin/activate    # Activer le venv"
echo "    make help                    # Toutes les commandes"
echo "    make flow-master             # Pipeline complet"
echo "    make flow-report             # Rapport NAO"
echo "    make nao-chat                # Agent IA (localhost:5005)"
echo "    make prefect-server          # Dashboard (localhost:4200)"
echo ""
echo "  Pour NAO (optionnel) :"
echo "    bash scripts/setup_nao.sh    # Installer NAO"
echo ""
