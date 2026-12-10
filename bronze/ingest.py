"""Ingestion des sources dans le schéma `bronze`.

Utilisation :
    python -m bronze.ingest            # charge un nouveau lot
    python -m bronze.ingest --check    # lit et calcule tout, sans rien écrire

Déroulé d'une exécution (un lot) :
  1. un batch_id (uuid4) est créé UNE fois, et le registre ingestion_batch reçoit une ligne RUNNING ;
  2. pour chaque source : 1re lecture pour proposer les types (il faut voir toute la colonne),
     2e lecture pour insérer, en flux ;
  3. insertion par paquets de 1 000 objets ORM maximum ;
  4. le registre est clos : SUCCEEDED, PARTIAL ou FAILED, avec les compteurs de chaque source.

Frontières de transaction :
  - le registre est écrit dans sa propre transaction, validée AVANT les données (les lignes y font
    référence par clé étrangère) et mise à jour à la fin, même en cas d'échec ;
  - chaque paquet de 1 000 lignes est UNE transaction : tout le paquet est validé, ou rien ;
  - si un paquet échoue, sa transaction est annulée (rollback), puis ses lignes sont rejouées une à
    une, chacune dans un savepoint (begin_nested) : une ligne fautive est annulée seule, les autres
    sont validées. Sur PostgreSQL, après une erreur SQL, la transaction est bloquée : un simple
    try/except ne suffit pas, il faut ce rollback ou ce savepoint.

Rien n'est supprimé ni dédupliqué. Un nouveau lancement crée un nouveau lot, sans toucher aux anciens.
"""

import argparse
import json
import os
import sys
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from sqlalchemy import Engine, create_engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from bronze.infer import CHECKSUM_VERSION, REGLES_VERSION, checksum_row, completeness, inferer_table
from bronze.models import CHAMPS_SOURCE, MODELES_SOURCE, IngestionBatch
from bronze.sources import FICHIERS, detecter_encodage, empreinte_fichier, lire_source

TAILLE_PAQUET = 1_000
DOSSIER_ARTEFACTS = Path("artifacts/bronze")


@dataclass
class BilanSource:
    """Compteurs et horodatages d'une structure (une table)."""
    table: str
    fichier: str
    taille_octets: int = 0
    encodage: str = ""
    empreinte_fichier: str = ""
    debut: str = ""
    fin: str = ""
    duree_s: float = 0.0
    lues: int = 0
    inserees: int = 0
    erreurs: int = 0
    statut: str = "EN_ATTENTE"          # OK, ERREURS, ECHEC
    motif_echec: str = ""              # catégorie, si toute la source a été refusée

    @property
    def coherent(self) -> bool:
        """Toute ligne lue est soit insérée, soit enregistrée comme erreur."""
        return self.lues == self.inserees + self.erreurs


@dataclass
class ResultatLot:
    batch_id: uuid.UUID
    mode: str                          # "ingestion" ou "check"
    statut: str
    debut: datetime
    fin: datetime | None = None
    duree_s: float = 0.0
    sources: dict[str, BilanSource] = field(default_factory=dict)
    fichier_erreurs: Path | None = None


class JournalErreurs:
    """Écrit une ligne JSON par erreur : source, table, rang, catégorie, batch_id. Jamais de valeur."""

    def __init__(self, batch_id: uuid.UUID, actif: bool):
        self.batch_id = batch_id
        self.chemin = DOSSIER_ARTEFACTS / f"errors_{batch_id}.jsonl"
        self.actif = actif
        self._fichier = None

    def noter(self, source: str, table: str, rang: int | None, categorie: str, etape: str) -> None:
        if not self.actif:
            return
        if self._fichier is None:
            DOSSIER_ARTEFACTS.mkdir(parents=True, exist_ok=True)
            self._fichier = self.chemin.open("a", encoding="utf-8")
        ligne = {"batch_id": str(self.batch_id), "source": source, "table": table,
                 "rang": rang, "etape": etape, "categorie": categorie}
        self._fichier.write(json.dumps(ligne, ensure_ascii=False) + "\n")

    def fermer(self) -> None:
        if self._fichier:
            self._fichier.close()


def maintenant() -> datetime:
    return datetime.now(UTC)


def construire_ligne(table: str, batch_id: uuid.UUID, rang: int, valeurs: dict[str, str | None],
                     types: dict[str, tuple[str, str]]) -> dict:
    """Prépare les colonnes d'une ligne Bronze : valeurs brutes, types proposés, colonnes techniques."""
    champs = CHAMPS_SOURCE[table]
    ordonnees = [valeurs[c] for c in champs]
    ligne = {
        "batch_id": batch_id,
        "source_record_index": rang,
        "row_checksum": checksum_row(ordonnees),
        "completeness_ratio": completeness(ordonnees),
    }
    for champ in champs:
        ligne[champ] = valeurs[champ]                     # texte d'origine, jamais converti
        ligne[f"{champ}__orthogonal"], ligne[f"{champ}__semantic"] = types[champ]
    return ligne


def paquets(lignes: Iterator[dict], taille: int) -> Iterator[list[dict]]:
    paquet = []
    for ligne in lignes:
        paquet.append(ligne)
        if len(paquet) == taille:
            yield paquet
            paquet = []
    if paquet:
        yield paquet


def inserer_paquet(session: Session, modele, paquet: list[dict], journal: JournalErreurs,
                   bilan: BilanSource) -> None:
    """Insère un paquet ; en cas d'échec, le rejoue ligne à ligne pour isoler les lignes fautives."""
    try:
        session.add_all([modele(**ligne) for ligne in paquet])
        session.commit()                                  # flush + validation du paquet entier
        bilan.inserees += len(paquet)
    except SQLAlchemyError:
        session.rollback()                                # annule tout le paquet
        for ligne in paquet:
            try:
                with session.begin_nested():              # savepoint : une ligne à la fois
                    session.add(modele(**ligne))
                bilan.inserees += 1
            except SQLAlchemyError as exc:
                categorie = type(getattr(exc, "orig", None) or exc).__name__   # nom d'erreur, pas le message
                bilan.erreurs += 1
                journal.noter(bilan.fichier, bilan.table, ligne["source_record_index"], categorie, "insertion")
        session.commit()                                  # valide les lignes saines du paquet
    finally:
        session.expunge_all()                             # libère les objets du paquet


def traiter_source(table: str, fichier: Path, batch_id: uuid.UUID, session: Session | None,
                   journal: JournalErreurs) -> BilanSource:
    bilan = BilanSource(table=table, fichier=str(fichier))
    t0 = time.perf_counter()
    bilan.debut = maintenant().isoformat()
    try:
        bilan.taille_octets = fichier.stat().st_size
        bilan.encodage = detecter_encodage(fichier)
        bilan.empreinte_fichier = empreinte_fichier(fichier)

        # 1re lecture : types proposés, à partir de toutes les lignes lisibles
        lisibles = [e.valeurs for e in lire_source(table, fichier) if e.valeurs is not None]
        types = {c: (i.orthogonal, i.semantic) for c, i in inferer_table(CHAMPS_SOURCE[table], lisibles).items()}
        del lisibles

        # 2e lecture, en flux : erreurs de lecture journalisées, lignes valides préparées
        def lignes_valides() -> Iterator[dict]:
            for enregistrement in lire_source(table, fichier):
                bilan.lues += 1
                if enregistrement.erreur:
                    bilan.erreurs += 1
                    journal.noter(str(fichier), table, enregistrement.rang, enregistrement.erreur, "lecture")
                    continue
                yield construire_ligne(table, batch_id, enregistrement.rang, enregistrement.valeurs, types)

        for paquet in paquets(lignes_valides(), TAILLE_PAQUET):
            if session is None:                           # mode --check : rien n'est écrit
                continue
            inserer_paquet(session, MODELES_SOURCE[table], paquet, journal, bilan)
        bilan.statut = "ERREURS" if bilan.erreurs else "OK"
    except (ValueError, OSError) as exc:                  # en-tête faux, fichier absent, SQL illisible...
        bilan.statut = "ECHEC"
        bilan.motif_echec = type(exc).__name__
        journal.noter(str(fichier), table, None, f"source_refusee:{type(exc).__name__}", "lecture")
    bilan.fin = maintenant().isoformat()
    bilan.duree_s = round(time.perf_counter() - t0, 3)
    return bilan


def statut_final(sources: dict[str, BilanSource], mode: str) -> str:
    echecs = [b for b in sources.values() if b.statut == "ECHEC"]
    if len(echecs) == len(sources):
        return "FAILED"
    incoherent = mode == "ingestion" and not all(b.coherent for b in sources.values() if b.statut != "ECHEC")
    if echecs or incoherent or any(b.erreurs for b in sources.values()):
        return "PARTIAL"
    return "SUCCEEDED"


def ingerer(check: bool = False, fichiers: dict[str, Path] | None = None,
            moteur: Engine | None = None) -> ResultatLot:
    """Lance un lot. `fichiers` permet de pointer une source vers une copie de travail."""
    fichiers = {**FICHIERS, **(fichiers or {})}
    batch_id = uuid.uuid4()                               # une seule fois par exécution
    mode = "check" if check else "ingestion"
    resultat = ResultatLot(batch_id, mode, "RUNNING", maintenant())
    journal = JournalErreurs(batch_id, actif=not check)
    t0 = time.perf_counter()

    if check:
        for table in CHAMPS_SOURCE:
            resultat.sources[table] = traiter_source(table, fichiers[table], batch_id, None, journal)
    else:
        moteur = moteur or create_engine(os.environ["DATABASE_URL"])
        with Session(moteur, expire_on_commit=False) as session:
            registre = IngestionBatch(batch_id=batch_id, datetime=resultat.debut, status="RUNNING")
            session.add(registre)
            session.commit()                              # le lot existe avant ses lignes
            try:
                for table in CHAMPS_SOURCE:
                    resultat.sources[table] = traiter_source(table, fichiers[table], batch_id, session, journal)
            finally:
                # Clôture du registre, même si une erreur imprévue interrompt le lot
                session.rollback()
                resultat.fin = maintenant()
                resultat.duree_s = round(time.perf_counter() - t0, 3)
                complet = len(resultat.sources) == len(CHAMPS_SOURCE)
                resultat.statut = statut_final(resultat.sources, mode) if complet else "FAILED"
                registre = session.get(IngestionBatch, batch_id)
                registre.status = resultat.statut
                registre.ended_at = resultat.fin
                registre.total_duration = Decimal(str(resultat.duree_s))
                registre.sources_summary = json.dumps(
                    {
                        "checksum_version": CHECKSUM_VERSION,
                        "regles_types_version": REGLES_VERSION,
                        "structures": {t: vars(b) for t, b in resultat.sources.items()},
                    },
                    ensure_ascii=False,
                )
                session.commit()
                journal.fermer()

    if check:
        resultat.fin = maintenant()
        resultat.duree_s = round(time.perf_counter() - t0, 3)
        resultat.statut = statut_final(resultat.sources, mode)
    if journal.chemin.exists():
        resultat.fichier_erreurs = journal.chemin
    return resultat


def afficher(resultat: ResultatLot) -> None:
    titre = "Vérification (--check, rien n'est écrit)" if resultat.mode == "check" else "Lot chargé"
    print(f"{titre} — batch_id {resultat.batch_id}")
    print(f"Statut : {resultat.statut} ; durée : {resultat.duree_s} s")
    print(f"{'table':20} {'lues':>8} {'insérées':>9} {'erreurs':>8}  statut")
    for b in resultat.sources.values():
        inserees = "—" if resultat.mode == "check" else b.inserees
        print(f"{b.table:20} {b.lues:>8} {inserees:>9} {b.erreurs:>8}  {b.statut} {b.motif_echec}")
    if resultat.fichier_erreurs:
        print(f"Erreurs détaillées : {resultat.fichier_erreurs}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingestion Bronze")
    parser.add_argument("--check", action="store_true", help="lire et calculer sans rien écrire")
    args = parser.parse_args()
    resultat = ingerer(check=args.check)
    afficher(resultat)
    return 0 if resultat.statut == "SUCCEEDED" else 1   # un lot incomplet ne passe pas en silence


if __name__ == "__main__":
    sys.exit(main())
