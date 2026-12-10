# Raccourcis du TP Indusense (fichiers Docker dans .docker/)
# Utilisation : make help, puis make up, make migrate...
# Attention : chaque recette commence par une TABULATION, pas des espaces.

COMPOSE = docker compose -p indusense -f .docker/docker-compose.yml
RUN     = uv run --env-file .env

.PHONY: help install up stop status logs db-check migration migrate current bronze bronze-check report notebook

help:
	@echo "--- Base (Docker) ---"
	@echo "make up        : démarre PostgreSQL et pgAdmin"
	@echo "make stop      : arrête les conteneurs (les données sont gardées)"
	@echo "make status    : affiche l'état des conteneurs"
	@echo "make logs      : affiche les derniers messages de PostgreSQL"
	@echo "make db-check  : teste la connexion à la base (affiche 1 si ok)"
	@echo "--- Projet Python ---"
	@echo "make install   : installe les bibliothèques (uv sync)"
	@echo "make notebook  : ouvre Jupyter Lab"
	@echo "--- Migrations (Alembic) ---"
	@echo "make migrate   : met la base à jour (applique les migrations manquantes)"
	@echo "make current   : affiche la version actuelle de la base"
	@echo 'make migration m="description" : prépare une NOUVELLE migration (à relire !)'
	@echo "--- Bronze (étape 5) ---"
	@echo "make bronze       : lance l'ingestion"
	@echo "make bronze-check : vérifie les sources sans rien écrire"
	@echo "make report       : génère le rapport Markdown"

install:
	uv sync

up:
	$(COMPOSE) up -d

stop:
	$(COMPOSE) stop

status:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs --tail 50 db

db-check:
	$(RUN) python -c "import os; from sqlalchemy import create_engine, text; e=create_engine(os.environ['DATABASE_URL']); print(e.connect().execute(text('select 1')).scalar_one())"

migration:
	@test -n "$(m)" || (echo 'Usage : make migration m="description"'; exit 1)
	$(RUN) alembic revision --autogenerate -m "$(m)"

migrate:
	$(RUN) alembic upgrade head

current:
	$(RUN) alembic current

bronze:
	$(RUN) python -m bronze.ingest

bronze-check:
	$(RUN) python -m bronze.ingest --check

report:
	$(RUN) python -m bronze.report

notebook:
	$(RUN) jupyter lab
