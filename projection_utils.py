"""
projection_utils.py

Projection → effectif prévisionnel de la saison prochaine (table Supabase
`projection_effectif`, cf. sql/2026-11-26_projection_effectif.sql) : statut projeté de
chaque joueuse (reste, monte en Seniors, départ…), recrues ciblées ou signées, catégorie
d'âge la saison projetée, synthèse par ligne.
Sans dépendance Streamlit (tests : tests/test_projection_utils.py).
"""

from __future__ import annotations

from datetime import date
from typing import Optional

import pandas as pd

A_DEFINIR = "À définir"
STATUTS = [A_DEFINIR, "Reste", "Monte en Seniors", "Incertaine", "Prêt", "Départ",
           "Recrue ciblée", "Recrue signée"]
STATUTS_RECRUE = ["Recrue ciblée", "Recrue signée"]
# Regroupement pour la synthèse
PRESENTES = {"Reste", "Recrue signée"}
PISTES = {"Incertaine", "Recrue ciblée", A_DEFINIR}
SORTANTES = {"Monte en Seniors", "Prêt", "Départ"}
COULEURS_STATUT = {
    A_DEFINIR: "#8A9BB8", "Reste": "#2ECC71", "Monte en Seniors": "#1FA8E0", "Incertaine": "#F5A623",
    "Prêt": "#B57EDC", "Départ": "#E74C3C", "Recrue ciblée": "#F5A623", "Recrue signée": "#2ECC71",
}

LIGNES = ["Gardiennes", "Défenseures", "Milieux", "Attaquantes"]
NIVEAUX = ["Niveau 1", "Niveau 2", "Niveau 3"]
EQUIPES = ["U19", "U23", "D1"]
CONTRATS = ["Contrat pro", "Convention", "Non conventionnée"]
TRIS = {
    "Niveau (1 → 3)": ("niveau", True), "Niveau (3 → 1)": ("niveau", False),
    "Âge (plus âgée → plus jeune)": ("age", True), "Âge (plus jeune → plus âgée)": ("age", False),
}
VIGNETTES_PAR_POSTE = 5

# Terrain 4-3-3 pointe basse en paysage (attaque vers la droite) : poste de l'app →
# (libellé, centre horizontal %, haut de la colonne de vignettes %)
TERRAIN_433 = {
    "Gardienne de But": ("Gardienne", 9, 39),
    "Latérale Gauche": ("Latérale gauche", 27, 1.5),
    "Défenseure Centrale Gauche": ("Centrale gauche", 27, 26),
    "Défenseure Centrale Droit": ("Centrale droite", 27, 51.5),
    "Latérale Droit": ("Latérale droite", 27, 77),
    "Milieu Défensif": ("Sentinelle", 45.5, 39),
    "Milieu Offensive Gauche": ("Relayeuse gauche", 63.5, 13),
    "Milieu Offensive Droit": ("Relayeuse droite", 63.5, 65),
    "Attaquante Excentrée Gauche": ("Ailière gauche", 82.5, 3),
    "Attaquante": ("Avant-centre", 82.5, 39),
    "Attaquante Excentrée Droit": ("Ailière droite", 82.5, 75),
}
AGE_MAX_U19 = 19  # âge atteint dans l'année civile de fin de saison


def saison_courante(aujourd_hui: Optional[date] = None) -> int:
    """Année de début de la saison en cours (juillet → juin) : 2026 pour 2026-27."""
    t = aujourd_hui or date.today()
    return t.year if t.month >= 7 else t.year - 1


def code_saison(annee_debut: int) -> str:
    """2027 → « 2728 » (format des saisons de l'app)."""
    return f"{annee_debut % 100:02d}{(annee_debut + 1) % 100:02d}"


def libelle_saison(code: str) -> str:
    """« 2728 » → « 2027-28 »."""
    return f"20{code[:2]}-{code[2:]}" if len(str(code)) == 4 else str(code)


def annee_debut(code: str) -> int:
    return 2000 + int(str(code)[:2])


def annee_naissance(ddn) -> Optional[int]:
    """Date de naissance (« 12/03/2009 », Timestamp, 2009…) → année, None si illisible."""
    if ddn is None or (not isinstance(ddn, str) and pd.isna(ddn)) or str(ddn).strip() == "":
        return None
    if isinstance(ddn, int) or (isinstance(ddn, float) and float(ddn).is_integer()):
        a = int(ddn)
        return a if 1950 < a < 2100 else None
    s = str(ddn).strip()
    if s.isdigit() and len(s) == 4:
        return int(s)
    d = pd.to_datetime(s, errors="coerce", dayfirst=True)
    return None if pd.isna(d) else int(d.year)


def categorie_age(annee_nais: Optional[int], code: str) -> str:
    """Catégorie d'âge la saison `code` : U19 tant que la joueuse a 19 ans au plus dans
    l'année civile de fin de saison (2027-28 → nées en 2009 et après), sinon Seniors."""
    if annee_nais is None:
        return ""
    age = annee_debut(code) + 1 - annee_nais
    return "U19" if age <= AGE_MAX_U19 else "Seniors"


def annee_u19(annee_nais: Optional[int], code: str) -> str:
    """« 1re année », « 2e année », « 3e année » de U19 (vide hors U19)."""
    if annee_nais is None:
        return ""
    age = annee_debut(code) + 1 - annee_nais
    rang = {AGE_MAX_U19 - 2: "1re année", AGE_MAX_U19 - 1: "2e année", AGE_MAX_U19: "3e année"}
    return rang.get(age, "")


def ligne_poste(poste: str) -> str:
    p = str(poste or "").lower()
    if "gardien" in p:
        return "Gardiennes"
    if "milieu" in p:  # avant « défens » : « Milieu Défensif » est une milieu
        return "Milieux"
    if "défens" in p or "defens" in p or "latéral" in p or "lateral" in p:
        return "Défenseures"
    if "attaqu" in p:
        return "Attaquantes"
    return ""


def tableau_projection(effectif: list, fiches: dict, enregistrees: pd.DataFrame, code: str) -> pd.DataFrame:
    """Une ligne par joueuse : l'effectif actuel (statut « À définir » tant que rien n'est
    enregistré) puis les recrues enregistrées pour la saison `code`.
    `fiches` : {nom: {"ddn", "poste1"}} ; `enregistrees` : lignes de projection_effectif."""
    sauv = {}
    if enregistrees is not None and not enregistrees.empty:
        e = enregistrees[enregistrees["saison"].astype(str) == str(code)]
        sauv = {r["joueuse"]: r for r in e.to_dict("records")}
    rows = []
    for nom in effectif:
        f = fiches.get(nom, {}) or {}
        s = sauv.pop(nom, {})
        rows.append({
            "joueuse": nom, "recrue": False,
            "naissance": annee_naissance(f.get("ddn")),
            "poste": s.get("poste") or f.get("poste1") or "",
            "statut": s.get("statut") or A_DEFINIR,
            "niveau": s.get("niveau") or "",
            "equipe": s.get("equipe") or "", "contrat": s.get("contrat") or "",
            "commentaire": s.get("commentaire") or "",
        })
    for nom, s in sorted(sauv.items()):
        # Recrues (ou joueuses sorties de l'effectif depuis l'enregistrement)
        rows.append({
            "joueuse": nom, "recrue": bool(s.get("recrue")),
            "naissance": annee_naissance(s.get("annee_naissance")),
            "poste": s.get("poste") or "", "statut": s.get("statut") or A_DEFINIR,
            "niveau": s.get("niveau") or "", "equipe": s.get("equipe") or "",
            "contrat": s.get("contrat") or "", "commentaire": s.get("commentaire") or "",
        })
    df = pd.DataFrame(rows, columns=["joueuse", "recrue", "naissance", "poste", "statut", "niveau", "equipe",
                                     "contrat", "commentaire"])
    df["categorie"] = [categorie_age(a, code) for a in df["naissance"]]
    df["annee_u19"] = [annee_u19(a, code) for a in df["naissance"]]
    df["ligne"] = df["poste"].map(ligne_poste)
    return df


def alertes(df: pd.DataFrame) -> list[str]:
    """Incohérences à signaler : joueuse projetée « Reste » alors qu'elle n'a plus l'âge U19."""
    if df is None or df.empty:
        return []
    hors = df[(df["statut"] == "Reste") & (df["categorie"] == "Seniors")]
    return [f"{r.joueuse} : projetée « Reste » mais plus en âge U19 (née en {r.naissance})."
            for r in hors.itertuples()]


def synthese(df: pd.DataFrame) -> dict:
    """Comptes globaux et par ligne : présentes (reste + recrues signées), pistes
    (incertaines, ciblées, à définir), sortantes."""
    vide = {"presentes": 0, "pistes": 0, "sortantes": 0, "par_ligne": {l: {"presentes": 0, "pistes": 0}
                                                                      for l in LIGNES}}
    if df is None or df.empty:
        return vide
    out = {
        "presentes": int(df["statut"].isin(PRESENTES).sum()),
        "pistes": int(df["statut"].isin(PISTES).sum()),
        "sortantes": int(df["statut"].isin(SORTANTES).sum()),
        "par_ligne": {},
    }
    for l in LIGNES:
        d = df[df["ligne"] == l]
        out["par_ligne"][l] = {"presentes": int(d["statut"].isin(PRESENTES).sum()),
                               "pistes": int(d["statut"].isin(PISTES).sum())}
    return out


def lignes_supabase(df: pd.DataFrame, code: str, maj_par: str = "") -> list[dict]:
    """Tableau édité → lignes à upserter dans projection_effectif (clé saison + joueuse)."""
    rows = []
    for r in df.to_dict("records"):
        nom = str(r.get("joueuse") or "").strip()
        if not nom:
            continue
        nais = r.get("naissance")
        rows.append({
            "saison": str(code), "joueuse": nom,
            "statut": r.get("statut") or A_DEFINIR,
            "niveau": (str(r.get("niveau") or "").strip() or None),
            "equipe": (str(r.get("equipe") or "").strip() or None),
            "contrat": (str(r.get("contrat") or "").strip() or None),
            "poste": (str(r.get("poste") or "").strip() or None),
            "commentaire": (str(r.get("commentaire") or "").strip() or None),
            "recrue": bool(r.get("recrue")),
            "annee_naissance": int(nais) if nais is not None and not pd.isna(nais) else None,
            "maj_par": maj_par or None,
        })
    return rows


# ── Visualisation : terrain 4-3-3 ──────────────────────────────────────────

def composition(df: pd.DataFrame, equipe: Optional[str] = None, tri: str = "Niveau (1 → 3)") -> dict:
    """{poste: [joueuses…]} pour le terrain : joueuses non sortantes avec un niveau ou une équipe
    renseignés (seulement celles de `equipe` si elle est donnée), triées selon `tri` (clé de
    TRIS : niveau 1 → 3 ou 3 → 1, puis de la plus âgée à la plus jeune ; ou âge dans un sens ou
    dans l'autre, puis niveau). Sans niveau / année : en fin de liste."""
    out = {p: [] for p in TERRAIN_433}
    if df is None or df.empty:
        return out
    d = df.copy()
    for c in ("niveau", "equipe"):
        if c not in d.columns:
            d[c] = ""
        d[c] = d[c].fillna("")
    d = d[(d["niveau"].isin(NIVEAUX) | d["equipe"].isin(EQUIPES)) & ~d["statut"].isin(SORTANTES)
          & d["poste"].isin(TERRAIN_433)]
    if equipe:
        d = d[d["equipe"] == equipe]
    cle, asc = TRIS.get(tri, ("niveau", True))
    d["_n"] = d["niveau"].map(lambda v: NIVEAUX.index(v) if v in NIVEAUX else None)
    d["_a"] = pd.to_numeric(d["naissance"], errors="coerce")
    # Valeurs manquantes toujours en fin de liste, quel que soit le sens
    d["_nk"] = d["_n"].fillna(99) if asc else (-d["_n"]).fillna(99)
    d["_ak"] = d["_a"].fillna(9999) if asc else (-d["_a"]).fillna(9999)
    ordre = ["_nk", "_a", "joueuse"] if cle == "niveau" else ["_ak", "_n", "joueuse"]
    d["_a"] = d["_a"].fillna(9999)
    d["_n"] = d["_n"].fillna(99)
    for r in d.sort_values(ordre, kind="stable").to_dict("records"):
        out[r["poste"]].append(r)
    return out


def teinte(annee: Optional[int], plus_vieille: int, plus_jeune: int) -> tuple[str, str]:
    """(fond, texte) d'une vignette : plus la joueuse est âgée, plus le fond est foncé
    (bleu clair → bleu nuit). Année inconnue : gris."""
    if annee is None or pd.isna(annee):
        return "#B8C2D1", "#0B1F3F"
    clair, fonce = (198, 233, 250), (8, 32, 78)
    t = 1.0 if plus_jeune == plus_vieille else (plus_jeune - annee) / (plus_jeune - plus_vieille)
    t = min(max(t, 0.0), 1.0)
    rgb = tuple(round(c + (f - c) * t) for c, f in zip(clair, fonce))
    return "#%02X%02X%02X" % rgb, ("#FFFFFF" if t >= 0.45 else "#0B1F3F")
