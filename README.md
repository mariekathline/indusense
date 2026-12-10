# Indusense — couche Bronze

TP de formation ML Engineer. Trois fichiers sources sont chargés dans le schéma PostgreSQL `bronze`, sans conversion, avec SQLAlchemy, Alembic et un notebook.

## Prérequis

- Python 3.15 et [uv](https://docs.astral.sh/uv/)
- Docker avec Docker Compose
- `make`

## Ce qui n'est pas dans le dépôt

Trois éléments sont exclus par le `.gitignore`. Il faut les ajouter à la main.

### 1. Le dossier `.docker/` (PostgreSQL et pgAdmin)

Il vient d'un dépôt séparé, fourni par le formateur. Le cloner à la racine du projet, sous le nom `.docker` :

```bash
git clone https://github.com/dacodemaniak/cisia-postgres-docker.git .docker
cp .docker/.env.sample .docker/.env
```

Dans `.docker/.env`, choisir le nom de la base, l'utilisateur, le mot de passe et le port (`DB_PORT`, 5432 par défaut).

### 2. Les données `datas/`

Les sources contiennent des données sur les opérateurs. Elles ne sont donc pas versionnées. Placer ces trois fichiers dans `datas/` :

- `telemetry.csv`
- `releves_incidents.csv`
- `machine.sql`

### 3. Le fichier `.env`

À la racine du projet, avec les valeurs choisies dans `.docker/.env` :

```bash
DATABASE_URL=postgresql+psycopg://UTILISATEUR:MOT_DE_PASSE@localhost:PORT/NOM_BASE
```

## Démarrer

```bash
make install    # installe les bibliothèques (uv sync)
make up         # démarre PostgreSQL et pgAdmin
make db-check   # affiche 1 si la connexion fonctionne
make migrate    # crée le schéma bronze et ses tables
make bronze     # charge un lot
make report     # écrit le rapport dans artifacts/bronze/
make notebook   # ouvre Jupyter Lab (notebooks/01_bronze.ipynb)
```

`make help` liste toutes les commandes.

## Organisation

| Dossier | Contenu |
| --- | --- |
| `bronze/` | lecture des sources, types proposés, ingestion, rapport |
| `alembic/` | migrations du schéma `bronze` |
| `notebooks/` | notebook du TP, parties A à E |
| `artifacts/bronze/` | rapports des lots chargés |
