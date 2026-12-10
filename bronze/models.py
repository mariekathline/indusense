"""Modèles SQLAlchemy du schéma PostgreSQL `bronze`.

Contrat (validé par l'inventaire de l'étape 2) :
- une table par source logique ;
- pour chaque champ source `x` : `x` (TEXT, valeur brute), `x__orthogonal` et `x__semantic`
  (TEXT NOT NULL, types proposés) ;
- colonnes techniques communes : batch_id, source_record_index, row_checksum, completeness_ratio ;
- clé primaire (batch_id, source_record_index).

Les tables ne sont jamais créées ici : seules les migrations Alembic modifient la base.
"""

import datetime as dt  # pas `from datetime import datetime` : la colonne `datetime` cacherait le type
from decimal import Decimal
from uuid import UUID

from sqlalchemy import CHAR, DateTime, ForeignKey, Integer, Numeric, Text, Uuid
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

SCHEMA = "bronze"

# Champs source, dans l'ordre exact des fichiers (en-têtes CSV ou colonnes des INSERT).
# Les colonnes du DDL d'origine absentes des INSERT (created_at, updated_at, is_active) n'y sont pas.
CHAMPS_SOURCE: dict[str, list[str]] = {
    "telemetry": [
        "machine_id", "timestamp", "temperature_c", "pressure_bar",
        "voltage_mean_v", "rotation_mean_rpm", "pieces_produced",
    ],
    "releves_incidents": [
        "incident_id", "date", "time", "operator_name", "machine_id", "severity",
        "operator_badge", "comment", "shift", "type_surchauffe", "type_baisse_pression",
        "type_vibration", "type_bruit_mecanique", "type_surconsommation",
        "type_blocage_mecanique", "type_alarme_capteur", "type_arret_urgence",
        "type_defaut_qualite",
    ],
    "machine": [
        "machine_code", "commissioning_date", "max_daily_capacity",
        "max_hourly_capacity_pieces", "model", "production_line", "location", "criticality",
    ],
    "maintenance": [
        "maintenance_id", "machine_code", "maintenance_at", "maintenance_type", "action_type",
        "component", "description", "related_incident_id", "duration_hours",
    ],
}

COLONNES_TECHNIQUES = ("batch_id", "source_record_index", "row_checksum", "completeness_ratio")
SUFFIXES_TYPES = ("__orthogonal", "__semantic")


class Base(DeclarativeBase):
    pass


class IngestionBatch(Base):
    """Une ligne par exécution de l'ingestion."""

    __tablename__ = "ingestion_batch"
    __table_args__ = {"schema": SCHEMA}

    batch_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    datetime: Mapped[dt.datetime] = mapped_column(DateTime(timezone=True), nullable=False)  # début, UTC
    ended_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    total_duration: Mapped[Decimal | None] = mapped_column(Numeric(12, 3))  # secondes
    status: Mapped[str] = mapped_column(Text, nullable=False)  # RUNNING, SUCCEEDED, PARTIAL, FAILED
    sources_summary: Mapped[str | None] = mapped_column(Text)  # JSON sérialisé, par structure


class ColonnesTechniques:
    """Colonnes communes aux 4 tables source (ajoutées en tête de table)."""

    batch_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey(f"{SCHEMA}.ingestion_batch.batch_id"),
        primary_key=True, sort_order=-4,
    )
    source_record_index: Mapped[int] = mapped_column(Integer, primary_key=True, sort_order=-3)
    row_checksum: Mapped[str] = mapped_column(CHAR(64), nullable=False, sort_order=-2)
    completeness_ratio: Mapped[Decimal] = mapped_column(Numeric(6, 5), nullable=False, sort_order=-1)


def verifier_noms(table: str, champs: list[str]) -> None:
    """Refuse un nom source qui entrerait en collision avec une colonne technique ou de type."""
    if len(set(champs)) != len(champs):
        raise ValueError(f"{table} : nom de champ source dupliqué")
    for champ in champs:
        if champ in COLONNES_TECHNIQUES or champ.endswith(SUFFIXES_TYPES):
            raise ValueError(f"{table} : le champ source {champ!r} entre en collision avec un nom technique")


def _modele_source(nom_classe: str, table: str):
    """Construit un modèle : 3 colonnes TEXT par champ source, + colonnes techniques."""
    champs = CHAMPS_SOURCE[table]
    verifier_noms(table, champs)
    attributs: dict = {"__tablename__": table, "__table_args__": {"schema": SCHEMA}}
    for champ in champs:
        attributs[champ] = mapped_column(Text, nullable=True)  # valeur brute, jamais convertie
        attributs[f"{champ}__orthogonal"] = mapped_column(Text, nullable=False)
        attributs[f"{champ}__semantic"] = mapped_column(Text, nullable=False)
    return type(nom_classe, (ColonnesTechniques, Base), attributs)


Telemetry = _modele_source("Telemetry", "telemetry")
ReleveIncident = _modele_source("ReleveIncident", "releves_incidents")
Machine = _modele_source("Machine", "machine")
Maintenance = _modele_source("Maintenance", "maintenance")

MODELES_SOURCE = {
    "telemetry": Telemetry,
    "releves_incidents": ReleveIncident,
    "machine": Machine,
    "maintenance": Maintenance,
}
