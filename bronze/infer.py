"""Proposition de types pour les colonnes source du Bronze.

Une seule paire (type orthogonal, type sémantique) par colonne, répétée sur toutes ses lignes.
Ce sont des HYPOTHÈSES documentées : la valeur conservée n'est jamais convertie.

Familles orthogonales (comment la valeur pourrait être stockée) : int, float, bool, text.
Catégories sémantiques (ce qu'elle représente) : IDENTIFIER, NUMBER, DATETIME, CATEGORIAL,
FREE_TEXT, UNKNOWN.

Règles, testées dans l'ordre (la première qui s'applique gagne), sur TOUTES les valeurs non vides :
  R0  colonne entièrement vide                        -> text / UNKNOWN      (à relire)
  R1  nom en _id, _code ou _badge                     -> text / IDENTIFIER   (même si que des chiffres)
  R2  nom de texte libre (comment, description, _name) -> text / FREE_TEXT
  R3  toutes les valeurs sont des dates/heures valides -> text / DATETIME     (reste du texte en Bronze)
  R4  uniquement 0/1 ou true/false                    -> bool / CATEGORIAL
  R5  uniquement des entiers                          -> int  / NUMBER     (à relire si zéros en tête
                                                                           ou <= 10 valeurs distinctes)
  R6  uniquement des nombres, dont au moins un décimal -> float / NUMBER
  R7  des nombres ET des valeurs non numériques       -> text / UNKNOWN      (à relire : jamais la majorité)
  R8  au plus 20 valeurs distinctes                   -> text / CATEGORIAL
  R9  sinon                                           -> text / UNKNOWN      (à relire)
Absent = None ou "" uniquement ; "NA", "0" et "NULL" sont des valeurs présentes.

Ce module contient aussi les deux calculs par ligne (fonctions pures) :
  checksum_row  : SHA-256 du tableau JSON ordonné des seules valeurs source (json-values-v1)
  completeness  : champs source non vides / nombre de champs source
"""

import hashlib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import ROUND_HALF_UP, Decimal

REGLES_VERSION = "infer-rules-v1"

SUFFIXES_IDENTIFIANT = ("_id", "_code", "_badge")
NOMS_TEXTE_LIBRE = {"comment", "description"}
SUFFIXES_TEXTE_LIBRE = ("_name",)
MAX_DISTINCTS_CATEGORIE = 20
MAX_DISTINCTS_ECHELLE = 10   # un entier avec si peu de valeurs ressemble à une échelle ou un code
NB_CONTRADICTIONS_MAX = 5

RE_ENTIER = re.compile(r"[+-]?\d+")
RE_DECIMAL = re.compile(r"[+-]?(\d+\.\d*|\.\d+)")
RE_HEURE = re.compile(r"\d{2}:\d{2}(:\d{2})?")


@dataclass
class Inference:
    colonne: str
    orthogonal: str
    semantic: str
    regle: str
    n_valeurs: int                 # toutes les lignes lues
    n_non_vides: int               # taille de l'échantillon contrôlé = toutes les valeurs non vides
    n_compatibles: int             # valeurs non vides compatibles avec l'hypothèse
    contradictions: list[str] = field(default_factory=list)  # exemples de valeurs incompatibles
    a_relire: bool = False
    remarque: str = ""

    @property
    def taux_compatible(self) -> float:
        return self.n_compatibles / self.n_non_vides if self.n_non_vides else 0.0


def est_vide(valeur: str | None) -> bool:
    return valeur is None or valeur == ""


def est_date_heure(valeur: str) -> bool:
    """Date (2025-06-01), date-heure (2025-06-01 10:00:00, +00 accepté) ou heure (05:42)."""
    if RE_HEURE.fullmatch(valeur):
        try:
            time.fromisoformat(valeur)
            return True
        except ValueError:
            return False
    if len(valeur) < 10 or not valeur[:4].isdigit() or valeur[4] != "-":
        return False
    try:
        if len(valeur) == 10:
            date.fromisoformat(valeur)
        else:
            datetime.fromisoformat(valeur)
        return True
    except ValueError:
        return False


def est_entier(valeur: str) -> bool:
    return bool(RE_ENTIER.fullmatch(valeur))


def est_nombre(valeur: str) -> bool:
    return est_entier(valeur) or bool(RE_DECIMAL.fullmatch(valeur))


def _contradictions(valeurs: list[str], test) -> list[str]:
    exemples = []
    for v in valeurs:
        if not test(v) and v not in exemples:
            exemples.append(v)
            if len(exemples) == NB_CONTRADICTIONS_MAX:
                break
    return exemples


def inferer_colonne(colonne: str, valeurs: Iterable[str | None]) -> Inference:
    """Propose (orthogonal, sémantique) pour une colonne, à partir de son nom et de toutes ses valeurs."""
    toutes = list(valeurs)
    presentes = [v for v in toutes if not est_vide(v)]
    n, nv = len(toutes), len(presentes)
    distinctes = set(presentes)

    def resultat(ortho, sem, regle, n_compat=nv, contra=None, a_relire=False, remarque=""):
        return Inference(colonne, ortho, sem, regle, n, nv, n_compat, contra or [], a_relire, remarque)

    if nv == 0:
        return resultat("text", "UNKNOWN", "R0", 0, a_relire=True, remarque="colonne entièrement vide")
    if colonne.endswith(SUFFIXES_IDENTIFIANT):
        return resultat("text", "IDENTIFIER", "R1")
    if colonne in NOMS_TEXTE_LIBRE or colonne.endswith(SUFFIXES_TEXTE_LIBRE):
        return resultat("text", "FREE_TEXT", "R2")
    if all(est_date_heure(v) for v in distinctes):
        avec_heure = [v for v in distinctes if len(v) > 10 or RE_HEURE.fullmatch(v)]
        sans_fuseau = avec_heure and not any("+" in v[10:] or v.endswith("Z") for v in avec_heure)
        remarque = "aucun fuseau horaire dans les valeurs" if sans_fuseau else ""
        return resultat("text", "DATETIME", "R3", remarque=remarque)
    if distinctes <= {"0", "1"} or distinctes <= {"true", "false"}:
        return resultat("bool", "CATEGORIAL", "R4")
    if all(est_entier(v) for v in distinctes):
        remarques = []
        if any(len(v.lstrip("+-")) > 1 and v.lstrip("+-").startswith("0") for v in distinctes):
            remarques.append("zéros en tête : une conversion en nombre les perdrait (identifiant ?)")
        if len(distinctes) <= MAX_DISTINCTS_ECHELLE:
            remarques.append(f"seulement {len(distinctes)} valeurs distinctes : peut-être une échelle ou un code")
        remarque = " ; ".join(remarques)
        return resultat("int", "NUMBER", "R5", a_relire=bool(remarque), remarque=remarque)
    if all(est_nombre(v) for v in distinctes):
        return resultat("float", "NUMBER", "R6")
    n_nombres = sum(est_nombre(v) for v in presentes)
    if n_nombres > 0:
        return resultat(
            "text", "UNKNOWN", "R7", n_nombres, _contradictions(presentes, est_nombre), a_relire=True,
            remarque=f"{n_nombres}/{nv} valeurs numériques : formats mélangés, pas de décision à la majorité",
        )
    if len(distinctes) <= MAX_DISTINCTS_CATEGORIE:
        return resultat("text", "CATEGORIAL", "R8")
    return resultat("text", "UNKNOWN", "R9", a_relire=True, remarque="aucune règle ne s'applique")


def inferer_table(champs: list[str], lignes: list[dict[str, str | None]]) -> dict[str, Inference]:
    """Une inférence par champ source, dans l'ordre du contrat."""
    return {champ: inferer_colonne(champ, (ligne[champ] for ligne in lignes)) for champ in champs}


# --- Calculs par ligne -------------------------------------------------------------------------

CHECKSUM_VERSION = "json-values-v1"
PRECISION_COMPLETUDE = Decimal("0.00001")  # 5 décimales, comme la colonne NUMERIC(6, 5)


def checksum_row(values: list[str | None]) -> str:
    """Empreinte SHA-256 des seules valeurs source, dans l'ordre des colonnes déclaré.

    Le JSON garde toutes les nuances : None -> null, "" -> "", "NULL" -> "NULL", "001" != "1".
    Ni batch_id, ni types inférés, ni autre champ technique : deux lots identiques donnent la même empreinte.
    """
    serialise = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(serialise.encode("utf-8")).hexdigest()


def completeness(values: list[str | None]) -> Decimal:
    """Part des champs source non vides. Seuls None et "" sont absents ("NA", "0", "NULL" sont présents)."""
    if not values:
        raise ValueError("aucun champ source")
    presents = sum(not est_vide(v) for v in values)
    return (Decimal(presents) / Decimal(len(values))).quantize(PRECISION_COMPLETUDE, rounding=ROUND_HALF_UP)
