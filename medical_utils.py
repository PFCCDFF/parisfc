"""
medical_utils.py

Médical → dossier de la joueuse (pathologies, consultations enrichies) et résumé pour le staff.

- Accès (`niveau_acces`) : médecin (profil « all » ou droit `medical`) = tout ; kiné (droit
  `kine`) = séances kiné + lecture du dossier ; reste du staff = résumé uniquement (état,
  zone, côté, retour prévu — jamais le texte des consultations).
- Pathologies (table `pathologies`, sql/2026-12-03_dossier_medical.sql) : une blessure ou une
  maladie suivie dans le temps ; les consultations (`visites_medicales.pathologie_id`) s'y
  rattachent. Les pathologies traumatiques alimentent les antécédents traumatiques.
- Consultation : conclusion (état de la joueuse), délai prévisionnel → date de retour prévue,
  conduite à tenir, poids.

Sans dépendance Streamlit (tests : tests/test_medical_utils.py).
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Optional

import pandas as pd

# ── Accès ──────────────────────────────────────────────────────────────────
MEDECIN, KINE, STAFF = "medecin", "kine", "staff"
DROIT_MEDECIN, DROIT_KINE = "medical", "kine"


def niveau_acces(droits: list, role: str) -> Optional[str]:
    """Niveau d'accès à la rubrique Médical d'après la colonne « Permissions » du fichier des
    profils : « all » ou « medical » → médecin ; « kine » → kiné ; autre profil staff → staff
    (résumé) ; joueuse → None."""
    d = {str(x).strip().lower() for x in (droits or [])}
    if "all" in d or DROIT_MEDECIN in d:
        return MEDECIN
    if DROIT_KINE in d:
        return KINE
    if str(role or "").lower() == "joueuse":
        return None
    return STAFF


# ── Listes de valeurs ──────────────────────────────────────────────────────
COTES = ["Gauche", "Droit", "Bilatéral", "Non applicable"]
NATURES = ["Traumatique", "Atraumatique"]
STATUTS_PATHO = ["En cours", "Guérie"]
# Conclusion de consultation = état de la joueuse (du plus restrictif au plus disponible)
ETATS = ["Off", "Soins kiné", "Réathlé", "Terrain aménagé", "Terrain"]
ETATS_DISPONIBLES = {"Terrain"}
ETATS_PARTIELS = {"Terrain aménagé"}
COULEURS_ETAT = {"Off": "#E74C3C", "Soins kiné": "#F08A24", "Réathlé": "#F5C518",
                 "Terrain aménagé": "#7FD3F7", "Terrain": "#2ECC71"}


def date_retour(date_consult, delai_jours) -> Optional[date]:
    """Date de retour prévue = date de la consultation + délai (jours) ; None sans délai."""
    try:
        n = int(delai_jours)
    except (TypeError, ValueError):
        return None
    if n <= 0:
        return None
    d = pd.to_datetime(date_consult, errors="coerce")
    return None if pd.isna(d) else (d + timedelta(days=n)).date()


def _vide(v) -> bool:
    return v is None or (isinstance(v, float) and pd.isna(v)) or (not isinstance(v, str) and pd.isna(v)) \
        or str(v).strip() == ""


def etat_actuel(visites: pd.DataFrame, joueuse: str, aujourd_hui: Optional[date] = None) -> dict:
    """État d'une joueuse = conclusion de sa dernière consultation qui en a une :
    {"etat", "date", "retour_prevu", "zone", "cote", "pathologie_id", "en_retard"} ;
    {} si aucune conclusion. en_retard = date de retour prévue dépassée sans retour « Terrain »."""
    t = aujourd_hui or date.today()
    if visites is None or visites.empty or "conclusion" not in visites.columns:
        return {}
    v = visites[(visites["joueuse"] == joueuse) & visites["conclusion"].notna()
                & (visites["conclusion"].astype(str).str.strip() != "")]
    if v.empty:
        return {}
    r = v.assign(_d=pd.to_datetime(v["date"])).sort_values(["_d", "id"] if "id" in v.columns else ["_d"]).iloc[-1]
    retour = r.get("date_retour_prevue")
    retour = None if _vide(retour) else pd.to_datetime(retour).date()
    return {
        "etat": r["conclusion"], "date": pd.to_datetime(r["date"]).date(), "retour_prevu": retour,
        "zone": None if _vide(r.get("partie_corps")) else r.get("partie_corps"),
        "cote": None if _vide(r.get("cote")) else r.get("cote"),
        "pathologie_id": None if _vide(r.get("pathologie_id")) else int(r.get("pathologie_id")),
        "en_retard": bool(retour and retour < t and r["conclusion"] not in ETATS_DISPONIBLES),
    }


def resume_staff(visites: pd.DataFrame, pathologies: pd.DataFrame, effectif: list,
                 aujourd_hui: Optional[date] = None) -> pd.DataFrame:
    """Résumé partageable avec tout le staff : une ligne par joueuse de l'Effectif ayant un
    état médical ou une pathologie en cours — état, localisation, côté, date de retour prévue.
    Aucun texte libre (commentaire, conduite à tenir, intitulé de pathologie)."""
    rows = []
    for j in effectif:
        e = etat_actuel(visites, j, aujourd_hui)
        p_cours = pd.DataFrame()
        if pathologies is not None and not pathologies.empty:
            p_cours = pathologies[(pathologies["joueuse"] == j) & (pathologies["statut"] == "En cours")]
        if not e and p_cours.empty:
            continue
        if e.get("etat") in ETATS_DISPONIBLES and p_cours.empty:
            continue  # rétablie : n'encombre pas le résumé
        zone, cote = e.get("zone"), e.get("cote")
        if p_cours is not None and not p_cours.empty and not zone:
            last = p_cours.sort_values("date_debut").iloc[-1]
            zone, cote = last.get("zone"), last.get("cote")
        rows.append({"Joueuse": j, "État": e.get("etat") or "À évaluer",
                     "Localisation": zone or "—", "Côté": cote if cote and cote != "Non applicable" else "—",
                     "Retour prévu": e.get("retour_prevu"), "Retour dépassé": bool(e.get("en_retard")),
                     "Depuis": e.get("date")})
    out = pd.DataFrame(rows, columns=["Joueuse", "État", "Localisation", "Côté", "Retour prévu",
                                      "Retour dépassé", "Depuis"])
    if not out.empty:
        out["_o"] = out["État"].map(lambda x: ETATS.index(x) if x in ETATS else -1)
        out = out.sort_values(["_o", "Joueuse"]).drop(columns="_o").reset_index(drop=True)
    return out


def consultations_pathologie(visites: pd.DataFrame, pathologie_id: int) -> pd.DataFrame:
    if visites is None or visites.empty or "pathologie_id" not in visites.columns:
        return pd.DataFrame()
    v = visites[pd.to_numeric(visites["pathologie_id"], errors="coerce") == pathologie_id]
    return v.sort_values("date")


def antecedents_traumatiques(pathologies: pd.DataFrame, joueuse: str) -> pd.DataFrame:
    """Pathologies traumatiques de la joueuse (les atraumatiques — viroses… — n'y figurent pas)."""
    if pathologies is None or pathologies.empty:
        return pd.DataFrame()
    p = pathologies[(pathologies["joueuse"] == joueuse) & (pathologies["nature"] == "Traumatique")]
    return p.sort_values("date_debut", ascending=False)


def libelle_pathologie(r) -> str:
    d = pd.to_datetime(r.get("date_debut"), errors="coerce")
    cote = r.get("cote")
    cote = f" {str(cote).lower()}" if cote and not _vide(cote) and cote != "Non applicable" else ""
    return (f"{r.get('libelle') or 'Pathologie'} · {r.get('zone') or '?'}{cote}"
            + (f" · {d:%d/%m/%Y}" if not pd.isna(d) else "") + f" ({r.get('statut') or '—'})")
