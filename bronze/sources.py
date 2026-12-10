"""Lecture des sources, sans conversion ni exécution.

Un seul code de lecture, partagé par l'inférence de types, l'ingestion et le notebook.
Chaque enregistrement lu porte son rang dans la source logique (1 = première ligne de
données, en-tête CSV exclu) et, s'il est illisible, une catégorie d'erreur au lieu de valeurs.
"""

import csv
import hashlib
from collections.abc import Iterator
from dataclasses import dataclass
from functools import cache
from pathlib import Path

import sqlglot
from sqlglot import exp

from bronze.models import CHAMPS_SOURCE

DATAS = Path("datas")

# Source logique -> fichier d'origine
FICHIERS: dict[str, Path] = {
    "telemetry": DATAS / "telemetry.csv",
    "releves_incidents": DATAS / "releves_incidents.csv",
    "machine": DATAS / "machine.sql",
    "maintenance": DATAS / "machine.sql",
}


@dataclass(frozen=True)
class Enregistrement:
    rang: int                                # source_record_index
    valeurs: dict[str, str | None] | None    # None si l'enregistrement est illisible
    erreur: str | None = None                # catégorie d'erreur, jamais le contenu


def lire_source(table: str, fichier: Path | None = None) -> Iterator[Enregistrement]:
    """Parcourt une source logique, enregistrement par enregistrement.

    `fichier` permet de lire une copie de travail à la place du fichier de référence.
    """
    fichier = Path(fichier) if fichier else FICHIERS[table]
    if fichier.suffix == ".csv":
        yield from _lire_csv(table, fichier)
    else:
        yield from _lire_insert(table, fichier)


def _lire_csv(table: str, fichier: Path) -> Iterator[Enregistrement]:
    attendu = CHAMPS_SOURCE[table]
    with fichier.open(encoding="utf-8", newline="") as f:
        lecteur = csv.reader(f)
        entete = next(lecteur)
        # Un en-tête faux rend tout le fichier inexploitable : on refuse le fichier entier.
        if len(set(entete)) != len(entete):
            raise ValueError(f"{fichier} : en-tête avec des colonnes dupliquées")
        if entete != attendu:
            raise ValueError(f"{fichier} : en-tête différent du contrat (colonnes manquantes, en trop ou déplacées)")
        for rang, ligne in enumerate(lecteur, start=1):
            if len(ligne) != len(entete):
                yield Enregistrement(rang, None, "largeur_incorrecte")
            else:
                yield Enregistrement(rang, dict(zip(entete, ligne, strict=True)))


@cache
def _analyser_sql(fichier: Path, _version: int) -> tuple[tuple[str, tuple[str, ...], exp.Tuple], ...]:
    """Analyse le script une seule fois par version du fichier (sans l'exécuter).

    Renvoie (table, colonnes, tuple) par ligne ; `_version` (date de modification) invalide le cache.
    """
    lignes = []
    for instruction in sqlglot.parse(fichier.read_text(encoding="utf-8"), read="postgres"):
        if not isinstance(instruction, exp.Insert):
            continue  # BEGIN, CREATE TABLE, CREATE INDEX, COMMIT : décrivent l'ancien système
        if not isinstance(instruction.this, exp.Schema) or not isinstance(instruction.expression, exp.Values):
            raise ValueError(f"{fichier} : seuls les INSERT INTO table (colonnes) VALUES (...) sont acceptés")
        table = instruction.this.this.name
        colonnes = tuple(c.name for c in instruction.this.expressions)
        for tuple_sql in instruction.expression.expressions:
            lignes.append((table, colonnes, tuple_sql))
    return tuple(lignes)


def _lire_insert(table: str, fichier: Path) -> Iterator[Enregistrement]:
    attendu = CHAMPS_SOURCE[table]
    rang = 0
    for nom_table, colonnes, tuple_sql in _analyser_sql(fichier, fichier.stat().st_mtime_ns):
        if nom_table != table:
            continue
        rang += 1
        if list(colonnes) != attendu:
            raise ValueError(f"{fichier} : colonnes de l'INSERT {table} différentes du contrat")
        if len(tuple_sql.expressions) != len(colonnes):
            yield Enregistrement(rang, None, "largeur_incorrecte")
            continue
        valeurs: list[str | None] = []
        for expression in tuple_sql.expressions:
            if isinstance(expression, exp.Null):
                valeurs.append(None)  # NULL SQL : reste un vrai vide, distinct du texte "NULL"
            elif isinstance(expression, exp.Boolean):
                valeurs.append("true" if expression.this else "false")
            elif isinstance(expression, exp.Literal):
                valeurs.append(str(expression.this))
            else:
                break  # fonction, calcul, cast... : non deviné
        if len(valeurs) != len(colonnes):
            yield Enregistrement(rang, None, "expression_sql_non_prise_en_charge")
        else:
            yield Enregistrement(rang, dict(zip(colonnes, valeurs, strict=True)))


# --- Informations sur un fichier (pour l'inventaire, le registre et le rapport) ------------------

def detecter_encodage(fichier: Path) -> str:
    """Essaie de décoder tout le fichier : ASCII, puis UTF-8."""
    octets = Path(fichier).read_bytes()
    if octets.startswith(b"\xef\xbb\xbf"):
        return "utf-8 avec BOM"
    for encodage in ("ascii", "utf-8"):
        try:
            octets.decode(encodage)
            return encodage
        except UnicodeDecodeError:
            continue
    return "inconnu"


def empreinte_fichier(fichier: Path) -> str:
    """SHA-256 du fichier entier : prouve quelle version exacte du fichier a été chargée."""
    return hashlib.sha256(Path(fichier).read_bytes()).hexdigest()
