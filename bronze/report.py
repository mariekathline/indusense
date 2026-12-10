"""Rapport Markdown d'un lot Bronze.

Utilisation :
    python -m bronze.report               # dernier lot chargé
    python -m bronze.report <batch_id>    # un lot précis

Le rapport est une LECTURE DU LOT CHARGÉ : les valeurs sont relues dans PostgreSQL (filtrées par
batch_id), pas dans les fichiers. Les statistiques sont des lectures : rien n'est converti ni écrit
en base. Min / max / moyenne / médiane ne sont calculés que pour les colonnes proposées NUMBER ;
jamais pour un identifiant, une catégorie ou une date.
"""

import json
import os
import statistics
import sys
import uuid
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path

from sqlalchemy import Engine, create_engine, func, select, text
from sqlalchemy.orm import Session

from bronze.infer import CHECKSUM_VERSION, REGLES_VERSION, est_vide, inferer_table
from bronze.models import CHAMPS_SOURCE, MODELES_SOURCE, SCHEMA, IngestionBatch

DOSSIER_ARTEFACTS = Path("artifacts/bronze")
COLONNES_SENSIBLES = {"operator_name", "operator_badge", "comment"}   # exemples masqués


@dataclass
class Colonne:
    nom: str
    type_sql: str
    orthogonal: str
    semantic: str
    non_vides: int
    vides: int
    exemple: str
    numerique: dict | None = None        # n, non_convertibles, min, max, moyenne, mediane
    bornes: tuple[str, str] | None = None
    remarque: str = ""


@dataclass
class Table:
    nom: str
    resume: dict                          # entrée de sources_summary (fichier, compteurs, durées)
    en_base: int
    colonnes: list[Colonne] = field(default_factory=list)
    completude: dict[str, int] = field(default_factory=dict)   # "7/7" -> nombre de lignes
    lignes_incompletes: int = 0

    @property
    def coherent(self) -> bool:
        r = self.resume
        return r["lues"] == r["inserees"] + r["erreurs"] and r["inserees"] == self.en_base


@dataclass
class AnalyseLot:
    batch_id: uuid.UUID
    statut: str
    debut: str
    fin: str
    duree_s: float
    versions: dict
    tables: dict[str, Table]


def dernier_lot(session: Session) -> uuid.UUID:
    lot = session.scalars(select(IngestionBatch).order_by(IngestionBatch.datetime.desc())).first()
    if lot is None:
        raise LookupError("aucun lot dans bronze.ingestion_batch : lancer d'abord l'ingestion")
    return lot.batch_id


def en_decimal(valeur: str) -> Decimal | None:
    try:
        nombre = Decimal(valeur)
        return nombre if nombre.is_finite() else None
    except InvalidOperation:
        return None


def statistiques(valeurs: list[str]) -> dict:
    """Min / max / moyenne / médiane des valeurs présentes et convertibles, sans rien modifier."""
    nombres = [n for n in (en_decimal(v) for v in valeurs) if n is not None]
    if not nombres:
        return {"n": 0, "non_convertibles": len(valeurs)}
    return {
        "n": len(nombres),
        "non_convertibles": len(valeurs) - len(nombres),
        "min": min(nombres),
        "max": max(nombres),
        "moyenne": sum(nombres) / len(nombres),
        "mediane": statistics.median(nombres),
    }


def types_sql(session: Session, table: str) -> dict[str, str]:
    lignes = session.execute(
        text("SELECT column_name, data_type FROM information_schema.columns "
             "WHERE table_schema = :schema AND table_name = :table"),
        {"schema": SCHEMA, "table": table},
    )
    return {nom: type_.upper() for nom, type_ in lignes}


def analyser_table(session: Session, table: str, batch_id: uuid.UUID, resume: dict) -> Table:
    modele = MODELES_SOURCE[table]
    champs = CHAMPS_SOURCE[table]
    colonnes_valeurs = [getattr(modele, c) for c in champs]
    colonnes_types = [getattr(modele, f"{c}__{s}") for c in champs for s in ("orthogonal", "semantic")]

    # Une seule paire de types par colonne et par lot : on la relit en base
    types = session.execute(select(*colonnes_types).where(modele.batch_id == batch_id).limit(1)).one()
    lignes = session.execute(
        select(*colonnes_valeurs, modele.completeness_ratio)
        .where(modele.batch_id == batch_id).order_by(modele.source_record_index)
    ).all()
    sql = types_sql(session, table)
    remarques = inferer_table(champs, [dict(zip(champs, l[:-1])) for l in lignes])

    resultat = Table(table, resume, en_base=len(lignes))
    for i, champ in enumerate(champs):
        valeurs = [l[i] for l in lignes]
        presentes = [v for v in valeurs if not est_vide(v)]
        orthogonal, semantic = types[2 * i], types[2 * i + 1]
        colonne = Colonne(
            nom=champ, type_sql=sql[champ], orthogonal=orthogonal, semantic=semantic,
            non_vides=len(presentes), vides=len(valeurs) - len(presentes),
            exemple="***" if champ in COLONNES_SENSIBLES else (presentes[0] if presentes else ""),
            remarque=remarques[champ].remarque,
        )
        if semantic == "NUMBER" and orthogonal in ("int", "float"):
            colonne.numerique = statistiques(presentes)
        elif semantic == "DATETIME" and presentes and all(len(v) >= 10 for v in presentes):
            # Dates au format ISO : l'ordre du texte est chronologique. Pas de bornes pour une heure seule.
            colonne.bornes = (min(presentes), max(presentes))
        resultat.colonnes.append(colonne)

    nb_champs = len(champs)
    repartition = Counter(round(l[-1] * nb_champs) for l in lignes)
    resultat.completude = {f"{k}/{nb_champs}": n for k, n in sorted(repartition.items(), reverse=True)}
    resultat.lignes_incompletes = sum(n for k, n in repartition.items() if k < nb_champs)
    return resultat


def analyser_lot(batch_id: uuid.UUID | None = None, moteur: Engine | None = None) -> AnalyseLot:
    moteur = moteur or create_engine(os.environ["DATABASE_URL"])
    with Session(moteur) as session:
        batch_id = batch_id or dernier_lot(session)
        lot = session.get(IngestionBatch, batch_id)
        if lot is None:
            raise LookupError(f"lot {batch_id} introuvable")
        resume = json.loads(lot.sources_summary or "{}")
        structures = resume.get("structures", {})
        tables = {}
        for table, modele in MODELES_SOURCE.items():
            if table not in structures:
                continue
            en_base = session.scalar(select(func.count()).select_from(modele).where(modele.batch_id == batch_id))
            if en_base:
                tables[table] = analyser_table(session, table, batch_id, structures[table])
            else:
                tables[table] = Table(table, structures[table], en_base=0)
        return AnalyseLot(
            batch_id=batch_id, statut=lot.status,
            debut=lot.datetime.isoformat(), fin=lot.ended_at.isoformat() if lot.ended_at else "",
            duree_s=float(lot.total_duration or 0),
            versions={"checksum": resume.get("checksum_version", CHECKSUM_VERSION),
                      "regles_types": resume.get("regles_types_version", REGLES_VERSION)},
            tables=tables,
        )


# --- Mise en forme Markdown ----------------------------------------------------------------------

def fr(nombre, decimales: int = 3) -> str:
    """48183.4 -> '48 183,400' (séparateurs français)."""
    if nombre is None:
        return "—"
    texte = f"{nombre:,.{decimales}f}" if decimales else f"{nombre:,.0f}"
    return texte.replace(",", " ").replace(".", ",")


def fr_stat(valeur, entier: bool) -> str:
    """Un entier reste affiché sans décimales s'il est entier (min, max, médiane d'une colonne int)."""
    if entier and valeur == valeur.to_integral_value():
        return fr(valeur, 0)
    return fr(valeur)


def rendre_table(t: Table) -> list[str]:
    r = t.resume
    md = [
        f"## {SCHEMA}.{t.nom}", "",
        f"- Source : `{r['fichier']}`",
        f"- Taille : {fr(r['taille_octets'], 0)} octets ; encodage : {r['encodage']}",
        f"- Empreinte du fichier (SHA-256) : `{r['empreinte_fichier']}`",
        f"- Début / fin : {r['debut']} → {r['fin']} ; durée : {fr(r['duree_s'])} s",
        f"- Lignes lues : {fr(r['lues'], 0)} ; insérées : {fr(r['inserees'], 0)} ; en erreur : {fr(r['erreurs'], 0)}"
        f" ; en base pour ce lot : {fr(t.en_base, 0)}",
        f"- Champs source : {len(CHAMPS_SOURCE[t.nom])} ; contrôle lues = insérées + erreurs = en base : "
        f"{'conforme' if t.coherent else 'ÉCART'}",
    ]
    if r.get("statut") == "ECHEC":
        md += [f"- Source refusée : {r.get('motif_echec', '')}", ""]
        return md
    md += [
        "",
        "| Colonne | SQL | Orthogonal | Sémantique | Non vides | Vides | Exemple | n | Non convertibles | Min | Max | Moyenne | Médiane |",
        "| --- | --- | --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for c in t.colonnes:
        s = c.numerique
        if s and s["n"]:
            entier = c.orthogonal == "int"
            stats = [fr(s["n"], 0), fr(s["non_convertibles"], 0), fr_stat(s["min"], entier), fr_stat(s["max"], entier),
                     fr(s["moyenne"]), fr_stat(s["mediane"], entier)]
        else:
            stats = ["—"] * 6
        md.append(f"| {c.nom} | {c.type_sql} | {c.orthogonal} | {c.semantic} | {fr(c.non_vides, 0)} | "
                  f"{fr(c.vides, 0)} | `{c.exemple}` | " + " | ".join(stats) + " |")
    bornes = [c for c in t.colonnes if c.bornes]
    if bornes:
        md += ["", "Bornes chronologiques (texte au format ISO, non converti) :"]
        md += [f"- `{c.nom}` : {c.bornes[0]} → {c.bornes[1]}" + (f" ({c.remarque})" if c.remarque else "")
               for c in bornes]
    nb = len(CHAMPS_SOURCE[t.nom])
    md += ["", "Complétude : " + " ; ".join(f"{fr(n, 0)} lignes à {k}" for k, n in t.completude.items()) + ".",
           f"Lignes comportant au moins un champ vide : {fr(t.lignes_incompletes, 0)} (sur {nb} champs)."]
    a_relire = [c for c in t.colonnes if c.remarque and not c.bornes]
    if a_relire:
        md += ["", "Points à relire :"] + [f"- `{c.nom}` ({c.orthogonal} / {c.semantic}) : {c.remarque}" for c in a_relire]
    return md + [""]


def rendre_markdown(a: AnalyseLot) -> str:
    md = [
        f"# Rapport Bronze — lot {a.batch_id}", "",
        f"- Statut : **{a.statut}**",
        f"- Début / fin (UTC) : {a.debut} → {a.fin} ; durée totale : {fr(a.duree_s)} s",
        "",
        "## Conventions", "",
        "- Valeurs source conservées en `TEXT`, sans conversion ; types orthogonal / sémantique proposés, "
        f"jamais appliqués (règles `{a.versions['regles_types']}`, détaillées dans `bronze/infer.py`).",
        "- Lecture : CSV avec le module `csv` (UTF-8) ; `machine.sql` analysé avec SQLGlot, jamais exécuté, "
        "seules les valeurs littérales des `INSERT` sont retenues.",
        "- Absence : seules la chaîne vide `\"\"` et le `NULL` SQL comptent comme vides ; `\"NA\"`, `\"0\"` et "
        "`\"NULL\"` sont des valeurs présentes.",
        f"- Empreinte de ligne : SHA-256 / `{a.versions['checksum']}` (liste JSON ordonnée des seules valeurs source).",
        "- Statistiques : lectures sur les valeurs présentes et convertibles des seules colonnes `NUMBER` ; "
        "`n` = valeurs convertibles. Aucune moyenne pour un identifiant, une catégorie ou une date.",
        "- Exemples de `operator_name`, `operator_badge` et `comment` masqués (`***`).",
        "",
        "## Contrôle du lot", "",
        "| Table | Lues | Insérées | Erreurs | En base | Contrôle |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    for t in a.tables.values():
        r = t.resume
        md.append(f"| {SCHEMA}.{t.nom} | {fr(r['lues'], 0)} | {fr(r['inserees'], 0)} | {fr(r['erreurs'], 0)} | "
                  f"{fr(t.en_base, 0)} | {'conforme' if t.coherent else 'ÉCART'} |")
    md.append("")
    for t in a.tables.values():
        md += rendre_table(t)
    md += [
        "## Ambiguïtés et limites", "",
        "- Les types sont des hypothèses issues de règles : à relire avant Silver (voir « Points à relire »).",
        "- Les dates sans fuseau horaire ne peuvent pas être situées dans le temps sans règle explicite.",
        "- L'empreinte repère les copies exactes uniquement ; des relevés proches (même machine, même heure, "
        "mesures différentes) ne sont pas détectés.",
        "- La complétude mesure le remplissage, pas la justesse des valeurs.",
        "",
    ]
    return "\n".join(md)


def generer_rapport(batch_id: uuid.UUID | None = None, moteur: Engine | None = None) -> tuple[Path, AnalyseLot]:
    analyse = analyser_lot(batch_id, moteur)
    DOSSIER_ARTEFACTS.mkdir(parents=True, exist_ok=True)
    chemin = DOSSIER_ARTEFACTS / f"rapport_{analyse.batch_id}.md"
    chemin.write_text(rendre_markdown(analyse), encoding="utf-8")
    return chemin, analyse


def main() -> int:
    batch_id = uuid.UUID(sys.argv[1]) if len(sys.argv) > 1 else None
    chemin, analyse = generer_rapport(batch_id)
    print(f"Rapport du lot {analyse.batch_id} ({analyse.statut}) : {chemin}")
    return 0 if all(t.coherent for t in analyse.tables.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
