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


# ── Disponibilités de l'effectif ────────────────────────────────────────────
DISPONIBLE, AMENAGEE, INDISPONIBLE = "Disponible", "Aménagée", "Indisponible"
KINE_RECENT_JOURS = 14  # une séance kiné plus vieille ne dit plus rien de l'état actuel


def disponibilites(visites: pd.DataFrame, kine: pd.DataFrame, effectif: list,
                   aujourd_hui: Optional[date] = None) -> pd.DataFrame:
    """Statut de chaque joueuse de l'Effectif : Disponible / Aménagée (terrain aménagé) /
    Indisponible, avec la date de retour prévue et l'origine de l'information.
    Référence = conclusion de la dernière consultation ; une séance kiné plus récente (moins de
    14 jours) avec « Indisponible » ou « À réévaluer » rend la joueuse indisponible ; sans
    conclusion, la dernière séance kiné récente décide ; sinon disponible."""
    t = aujourd_hui or date.today()
    rows = []
    for j in effectif:
        e = etat_actuel(visites, j, t)
        k = pd.DataFrame()
        if kine is not None and not kine.empty:
            k = kine[(kine["joueuse"] == j) & (pd.to_datetime(kine["date"]).dt.date <= t)]
        k_last = k.assign(_d=pd.to_datetime(k["date"])).sort_values(["_d"] + (["id"] if "id" in k.columns else [])).iloc[-1] \
            if not k.empty else None
        k_date = pd.to_datetime(k_last["date"]).date() if k_last is not None else None
        k_recent = k_date is not None and (t - k_date).days <= KINE_RECENT_JOURS
        k_indispo = k_recent and str(k_last.get("statut") or "") in ("Indisponible", "À réévaluer")
        statut, retour, source = DISPONIBLE, None, ""
        if e:
            retour = e.get("retour_prevu")
            statut = (DISPONIBLE if e["etat"] in ETATS_DISPONIBLES else
                      AMENAGEE if e["etat"] in ETATS_PARTIELS else INDISPONIBLE)
            source = f"Médecin ({e['etat']}, {e['date']:%d/%m})"
            if k_indispo and k_date >= e["date"] and statut != INDISPONIBLE:
                statut, source = INDISPONIBLE, f"Kiné ({k_last.get('statut')}, {k_date:%d/%m})"
        elif k_indispo:
            statut, source = INDISPONIBLE, f"Kiné ({k_last.get('statut')}, {k_date:%d/%m})"
        rows.append({"Joueuse": j, "Statut": statut, "Retour prévu": retour, "Source": source})
    return pd.DataFrame(rows, columns=["Joueuse", "Statut", "Retour prévu", "Source"])


def projection_disponibilites(dispo: pd.DataFrame, debut: Optional[date] = None, semaines: int = 13,
                              marge_jours: int = 14) -> pd.DataFrame:
    """Effectif disponible semaine par semaine : une joueuse indisponible ou aménagée redevient
    disponible à sa date de retour prévue + `marge_jours` ; sans date de retour, elle reste
    dans son statut actuel sur toute la période (« retour non daté »)."""
    t = debut or date.today()
    rows = []
    for w in range(semaines + 1):
        d = t + timedelta(weeks=w)
        c = {DISPONIBLE: 0, AMENAGEE: 0, INDISPONIBLE: 0}
        for r in dispo.itertuples(index=False):
            st_ = r.Statut
            ret = r[2]
            if st_ != DISPONIBLE and ret is not None and not pd.isna(ret) \
                    and d >= pd.Timestamp(ret).date() + timedelta(days=marge_jours):
                st_ = DISPONIBLE
            c[st_] += 1
        rows.append({"Semaine du": d, "Disponibles": c[DISPONIBLE], "Aménagées": c[AMENAGEE],
                     "Indisponibles": c[INDISPONIBLE]})
    return pd.DataFrame(rows)


def consultations_pathologie(visites: pd.DataFrame, pathologie_id: int) -> pd.DataFrame:
    if visites is None or visites.empty or "pathologie_id" not in visites.columns:
        return pd.DataFrame()
    v = visites[pd.to_numeric(visites["pathologie_id"], errors="coerce") == pathologie_id]
    return v.sort_values("date")


EXAMENS = ["Radiographie", "Échographie", "IRM", "Scanner", "Bilan sanguin", "ECG", "Échographie cardiaque",
           "Épreuve d'effort", "Isocinétisme", "Autre"]
STATUTS_EXAMEN = ["À prescrire", "Ordonnance remise", "RDV pris", "Résultats à récupérer", "Résultats reçus"]
STATUTS_EXAMEN_CLOS = {"Résultats reçus"}


def examens_en_attente(examens: pd.DataFrame, joueuse: Optional[str] = None) -> pd.DataFrame:
    """Examens non clos (tout statut sauf « Résultats reçus »), du plus ancien au plus récent."""
    if examens is None or examens.empty:
        return pd.DataFrame()
    e = examens[~examens["statut"].isin(STATUTS_EXAMEN_CLOS)]
    if joueuse is not None:
        e = e[e["joueuse"] == joueuse]
    return e.sort_values("id")


def rdv_a_venir(visites: pd.DataFrame, aujourd_hui: Optional[date] = None, details: bool = False) -> pd.DataFrame:
    """RDV complémentaires à venir (date ≥ aujourd'hui), triés par date et heure. details=False :
    seulement joueuse, date et heure (vue staff : le spécialiste peut révéler la pathologie)."""
    t = pd.Timestamp(aujourd_hui or date.today())
    cols = ["Joueuse", "Date", "Heure"] + (["Spécialiste", "Médecin", "Lieu"] if details else [])
    if visites is None or visites.empty or "rdv_date" not in visites.columns:
        return pd.DataFrame(columns=cols)
    v = visites[visites["rdv_date"].notna()].copy()
    v["_d"] = pd.to_datetime(v["rdv_date"], errors="coerce")
    v = v[v["_d"] >= t.normalize()]
    if v.empty:
        return pd.DataFrame(columns=cols)
    v["_h"] = v["rdv_heure"].fillna("") if "rdv_heure" in v.columns else ""
    v = v.sort_values(["_d", "_h"])
    out = pd.DataFrame({"Joueuse": v["joueuse"].values, "Date": v["_d"].dt.date.values, "Heure": v["_h"].values})
    if details:
        out["Spécialiste"] = v.get("rdv_specialiste").values
        out["Médecin"] = v.get("rdv_medecin", pd.Series([None] * len(v))).values
        out["Lieu"] = v.get("rdv_adresse", pd.Series([None] * len(v))).values
    return out[cols].reset_index(drop=True)


# ── Kiné : axes de rééducation et alertes au médecin ─────────────────────────
AXES_REEDUCATION = ["Renforcement musculaire", "Mobilité", "Proprioception", "Endurance fondamentale", "Pliométrie",
                    "Course", "Réathlétisation / terrain", "Travail avec ballon", "Soins / récupération", "Prévention"]
# Séances saisies avant les axes : axe déduit du « Type de séance » (kine_utils.TYPES_SEANCE)
ACTION_VERS_AXE = {
    "Renforcement musculaire": "Renforcement musculaire", "Travail de mobilité": "Mobilité",
    "Proprioception / Stabilité": "Proprioception", "Travail cardio (vélo)": "Endurance fondamentale",
    "Réathlétisation": "Réathlétisation / terrain", "Retour terrain": "Réathlétisation / terrain",
    "Massage / Récupération": "Soins / récupération", "Récupération / Drainage": "Soins / récupération",
    "Cryothérapie": "Soins / récupération", "Strapping / Tape": "Soins / récupération",
    "Rééducation fonctionnelle": "Renforcement musculaire", "Travail préventif": "Prévention",
}


def axes_seance(r) -> list:
    """Axes d'une séance : ceux cochés, sinon celui déduit du type de séance."""
    a = r.get("axes") if hasattr(r, "get") else None
    if isinstance(a, (list, tuple)) and a:
        return [x for x in a if x]
    if isinstance(a, str) and a.strip():
        return [x.strip() for x in a.strip("{}").split(",") if x.strip()]
    ax = ACTION_VERS_AXE.get(str(r.get("action") or ""))
    return [ax] if ax else []


def resume_axes(seances: pd.DataFrame, joueuse: Optional[str] = None, pathologie_id: Optional[int] = None,
                depuis=None) -> pd.DataFrame:
    """Grandes lignes de la rééducation : nombre de séances par axe et date de la dernière."""
    cols = ["Axe", "Séances", "Dernière"]
    if seances is None or seances.empty:
        return pd.DataFrame(columns=cols)
    s = seances
    if joueuse is not None:
        s = s[s["joueuse"] == joueuse]
    if pathologie_id is not None:
        s = s[pd.to_numeric(s.get("pathologie_id"), errors="coerce") == pathologie_id] if "pathologie_id" in s.columns \
            else s.iloc[0:0]
    if depuis is not None:
        s = s[pd.to_datetime(s["date"]) >= pd.Timestamp(depuis)]
    rows = {}
    for _, r in s.iterrows():
        d = pd.to_datetime(r["date"]).date()
        for ax in axes_seance(r):
            n, der = rows.get(ax, (0, d))
            rows[ax] = (n + 1, max(der, d))
    out = pd.DataFrame([{"Axe": a, "Séances": n, "Dernière": d} for a, (n, d) in rows.items()], columns=cols)
    if not out.empty:
        out["_o"] = out["Axe"].map(lambda a: AXES_REEDUCATION.index(a) if a in AXES_REEDUCATION else 99)
        out = out.sort_values(["Séances", "_o"], ascending=[False, True]).drop(columns="_o").reset_index(drop=True)
    return out


def alertes_kine(seances: pd.DataFrame) -> pd.DataFrame:
    """Demandes d'évaluation du kiné non encore traitées par le médecin, de la plus ancienne à
    la plus récente."""
    if seances is None or seances.empty or "alerte_medecin" not in seances.columns:
        return pd.DataFrame()
    a = seances[(seances["alerte_medecin"] == True) & (seances.get("alerte_traitee") != True)]  # noqa: E712
    return a.sort_values(["date", "id"])


TYPES_ANTECEDENT = ["Médical", "Chirurgical", "Traumatique"]
PERTINENCES = ["Majeure", "Modérée", "Mineure"]


def antecedents_joueuse(manuels: pd.DataFrame, pathologies: pd.DataFrame, joueuse: str,
                        pertinence_min: str = "Mineure") -> pd.DataFrame:
    """Antécédents d'une joueuse : saisis à la main (table antecedents) + pathologies
    traumatiques du dossier (toujours affichées, sans pertinence). `pertinence_min` filtre les
    antécédents manuels (« Majeure » = seulement les majeurs). Colonnes : id, Type, Libellé,
    Date, Pertinence, Source (« Saisie » / « Pathologie »), Commentaire."""
    cols = ["id", "Type", "Libellé", "Date", "Pertinence", "Source", "Commentaire"]
    rows = []
    seuil = PERTINENCES.index(pertinence_min) if pertinence_min in PERTINENCES else len(PERTINENCES) - 1
    if manuels is not None and not manuels.empty:
        for _, r in manuels[manuels["joueuse"] == joueuse].iterrows():
            pert = r.get("pertinence")
            if pert in PERTINENCES and PERTINENCES.index(pert) > seuil:
                continue
            rows.append({"id": int(r["id"]), "Type": r.get("type"), "Libellé": r.get("libelle"),
                         "Date": None if _vide(r.get("date_evt")) else pd.to_datetime(r.get("date_evt")).date(),
                         "Pertinence": pert, "Source": "Saisie",
                         "Commentaire": None if _vide(r.get("commentaire")) else r.get("commentaire")})
    for _, r in antecedents_traumatiques(pathologies, joueuse).iterrows():
        cote = r.get("cote")
        cote = f" {str(cote).lower()}" if cote and not _vide(cote) and cote != "Non applicable" else ""
        rows.append({"id": int(r["id"]), "Type": "Traumatique",
                     "Libellé": f"{r.get('libelle')} · {r.get('zone') or '?'}{cote}",
                     "Date": None if _vide(r.get("date_debut")) else pd.to_datetime(r.get("date_debut")).date(),
                     "Pertinence": None, "Source": "Pathologie", "Commentaire": None})
    out = pd.DataFrame(rows, columns=cols)
    if not out.empty:
        out["_t"] = out["Type"].map(lambda x: TYPES_ANTECEDENT.index(x) if x in TYPES_ANTECEDENT else 9)
        out["_d"] = pd.to_datetime(out["Date"], errors="coerce")
        out = out.sort_values(["_t", "_d"], ascending=[True, False], na_position="last").drop(columns=["_t", "_d"])
    return out.reset_index(drop=True)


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
