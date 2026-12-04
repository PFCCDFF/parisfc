"""
nutrition_utils.py

Médical → 🥗 Nutrition : calculs du classeur « Suivi nutrition.xlsx » demandé par le médecin
(besoins quotidiens, plan de jour de match, pesées avant/après), confrontés aux deux
consensus qu'il a fournis :

- UEFA : Collins J et al. « UEFA expert group statement on nutrition in elite football ».
  Br J Sports Med 2021;55:416–442 (doi:10.1136/bjsports-2019-101961).
- CIO : Maughan RJ et al. « IOC consensus statement: dietary supplements and the
  high-performance athlete ». Br J Sports Med 2018;52:439–455 (doi:10.1136/bjsports-2018-099027).

Choix validés avec le staff (04/12/2026) :
- glucides selon le type de jour (fourchettes UEFA), 6 g/kg du classeur = entraînement standard ;
- créatine et caféine seulement sur prescription du médecin, joueuse par joueuse (UEFA,
  joueuses juniors < 18 ans : usage général des compléments à restreindre, évaluation
  individuelle par le médecin ou un nutritionniste) ;
- volet visible par tout le staff, paramètres et prescriptions réservés au médecin.

Outil d'aide : ne remplace pas l'avis d'un diététicien-nutritionniste du sport.
Sans dépendance Streamlit (tests : tests/test_nutrition_utils.py).
"""

from __future__ import annotations

from datetime import date
from typing import Optional

import pandas as pd

UEFA = "UEFA 2021"
CIO = "CIO 2018"

# ── Paramètres (onglet « Paramètres » du classeur) ─────────────────────────────────────
# cle -> (valeur par défaut, unité, libellé, commentaire / source)
PARAMETRES = {
    "proteines_gkg":     (1.6, "g/kg/j", "Protéines",
                          f"Classeur. {UEFA} : 1,6–2,2 g/kg/j (adultes) ; jusqu'à 1,6 g/kg/j pour les juniors, "
                          "atteignable par l'alimentation sans complément."),
    "nb_prises_prot":    (4, "prises/j", "Nombre de prises de protéines",
                          f"Classeur. {UEFA} : 3–4 repas protéinés, ~0,3–0,4 g/kg par repas."),
    "portion_prot_g":    (25, "g", "Protéines par portion",
                          "Classeur : 1 portion viande / poisson / œuf / protéine végétale = 25 g."),
    "creatine_g":        (5, "g/j", "Créatine (si prescrite)",
                          f"Classeur. {UEFA} / {CIO} : entretien 3–5 g/j (charge éventuelle ~20 g/j pendant 5–7 j). "
                          "Preuves modestes ; prise de poids liée à l'eau."),
    "repas_pre_gkg":     (2, "g/kg", "Repas pré-match (glucides)",
                          f"Classeur. {UEFA} : 1–3 g/kg, 3–4 h avant le coup d'envoi, sans fibres."),
    "delai_repas_h":     (3, "h", "Délai du repas avant le coup d'envoi",
                          f"Classeur : 3 h. {UEFA} : 3–4 h. Information."),
    "cafeine_mgkg":      (3, "mg/kg", "Caféine avant match (si prescrite)",
                          f"Classeur. {CIO} / {UEFA} : 3–6 mg/kg ~60 min avant, ou < 3 mg/kg avant et à la mi-temps. "
                          "Attention au sommeil si match le soir."),
    "nb_gels":           (2, "gels", "Nombre de gels pendant le match",
                          "Classeur : 1 en fin d'échauffement + 1 à la mi-temps."),
    "gluc_gel_g":        (25, "g", "Glucides par gel",
                          f"Classeur (HYPOTHÈSE, à vérifier sur l'étiquette). {UEFA} : ~30–60 g en fin d'échauffement "
                          "et ~30–60 g à la mi-temps (gel + boisson d'effort)."),
    "hydra_pre_mlkg":    (6, "mL/kg", "Boisson 2–4 h avant le match",
                          f"Ajout {UEFA} : 5–7 mL/kg dans les 2–4 h avant le coup d'envoi."),
    "recup_gkgh":        (1, "g/kg/h", "Glucides de récupération (4 h après)",
                          f"Ajout {UEFA} : ~1 g/kg/h pendant 4 h après le match."),
    "rehydrat_lkg":      (1.5, "L/kg perdu", "Réhydratation après l'effort",
                          "Classeur : boisson d'effort, avec repas glucidique et salé."),
    "seuil_perte_pct":   (2.0, "% du poids", "Seuil d'alerte de perte de poids",
                          f"Classeur. {UEFA} : éviter un déficit > 2–3 % du poids pendant l'effort."),
}

# ── Glucides selon le type de jour (UEFA, tableau 1 et section juniors) ────────────────
# cle -> (libellé, min g/kg, max g/kg, cible par défaut g/kg, précision)
TYPES_JOUR = {
    "standard": ("Entraînement standard", 3, 8, 6,
                 "Classeur : 6 g/kg. UEFA : 3–8 g/kg selon la charge du microcycle."),
    "leger":    ("Entraînement léger / repos", 3, 6, 4,
                 "UEFA juniors : charge très faible à modérée ~3–6 g/kg."),
    "charge":   ("Entraînement chargé / double séance", 6, 8, 7,
                 "UEFA juniors : charge élevée ~6–8 g/kg."),
    "j_moins1": ("Veille de match (J-1)", 6, 8, 7,
                 "UEFA : au moins 6–8 g/kg pour remplir les réserves de glycogène."),
    "match":    ("Jour de match", 6, 8, 7,
                 "UEFA : 6–8 g/kg sur la journée, dont le repas pré-match."),
    "j_plus1":  ("Lendemain de match (J+1)", 6, 8, 7,
                 "UEFA : 6–8 g/kg, à maintenir 48–72 h en cas de matchs rapprochés."),
}
CLE_CIBLE = "gluc_{}_gkg"   # paramètre éditable : cible de glucides par type de jour

AGE_MAJEUR = 18


def parametres_defaut() -> dict:
    d = {k: v[0] for k, v in PARAMETRES.items()}
    d.update({CLE_CIBLE.format(k): v[3] for k, v in TYPES_JOUR.items()})
    return d


def parametres(stockes: Optional[dict]) -> dict:
    """Paramètres par défaut complétés / remplacés par ceux enregistrés par le médecin."""
    p = parametres_defaut()
    for k, v in (stockes or {}).items():
        if k in p and v is not None and not (isinstance(v, float) and pd.isna(v)):
            p[k] = float(v)
    return p


def _num(v) -> Optional[float]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if pd.isna(f) else f


def age(ddn, ref: Optional[date] = None) -> Optional[int]:
    """Âge en années révolues ; ddn au format « jj/mm/aaaa » ou date ; None si inconnue."""
    if ddn is None or str(ddn).strip() == "":
        return None
    d = pd.to_datetime(str(ddn).strip(), dayfirst=True, errors="coerce")
    if pd.isna(d):
        return None
    ref = ref or date.today()
    return ref.year - d.year - ((ref.month, ref.day) < (d.month, d.day))


def dernier_poids(mesures: Optional[pd.DataFrame], joueuse: str):
    """(poids kg, date) de la dernière mesure de poids de la joueuse (Médical → Mesures)."""
    if mesures is None or mesures.empty or "poids_kg" not in mesures.columns:
        return None, None
    m = mesures[(mesures["joueuse"] == joueuse) & mesures["poids_kg"].notna()]
    if m.empty:
        return None, None
    m = m.sort_values("date")
    return float(m["poids_kg"].iloc[-1]), pd.Timestamp(m["date"].iloc[-1]).date()


def alerte_complement(age_ans: Optional[int]) -> str:
    """Avertissement affiché quand le médecin prescrit créatine / caféine."""
    if age_ans is None:
        return ("Âge inconnu : vérifier si la joueuse a moins de 18 ans (UEFA : compléments à restreindre "
                "chez les juniors, décision individuelle du médecin).")
    if age_ans < AGE_MAJEUR:
        return (f"Joueuse de {age_ans} ans : l'UEFA recommande de restreindre l'usage des compléments chez les "
                "moins de 18 ans (évaluation individuelle par le médecin ou un nutritionniste). Produits certifiés "
                "antidopage (ex. AFNOR NF V 94-001, Informed Sport) et testés à l'entraînement avant un match.")
    return ""


def besoins_jour(poids: Optional[float], type_jour: str, p: dict, indiv: Optional[dict] = None) -> dict:
    """Besoins d'une journée (feuille « Joueuses » du classeur). indiv = réglages individuels du
    médecin : glucides_gkg / proteines_gkg (remplacent les valeurs du jour), creatine (bool)."""
    indiv = indiv or {}
    lib, gmin, gmax, _, _ = TYPES_JOUR[type_jour]
    g_ind, p_ind = _num(indiv.get("glucides_gkg")), _num(indiv.get("proteines_gkg"))
    g_kg = g_ind if g_ind is not None else p[CLE_CIBLE.format(type_jour)]
    p_kg = p_ind if p_ind is not None else p["proteines_gkg"]
    out = {"type_jour": lib, "glucides_gkg": g_kg, "glucides_individuel": g_ind is not None,
           "fourchette_uefa": (gmin, gmax), "hors_fourchette": not (gmin <= g_kg <= gmax),
           "proteines_gkg": p_kg, "proteines_individuel": p_ind is not None,
           "creatine_g": p["creatine_g"] if indiv.get("creatine") else 0.0}
    poids = _num(poids)
    if not poids:
        return {**out, "glucides_g": None, "proteines_g": None, "portions_prot": None,
                "prot_par_prise_g": None, "prot_par_prise_gkg": None, "energie_kcal": None}
    gl, pr = poids * g_kg, poids * p_kg
    par_prise = pr / p["nb_prises_prot"] if p["nb_prises_prot"] else None
    return {**out, "glucides_g": gl, "proteines_g": pr,
            "portions_prot": pr / p["portion_prot_g"] if p["portion_prot_g"] else None,
            "prot_par_prise_g": par_prise,
            "prot_par_prise_gkg": par_prise / poids if par_prise is not None else None,
            "energie_kcal": gl * 4 + pr * 4}   # glucides + protéines seulement (4 kcal/g)


def plan_match(poids: Optional[float], p: dict, indiv: Optional[dict] = None, match_soir: bool = False) -> dict:
    """Plan du jour de match (feuille « Jour de match ») + repères UEFA ajoutés."""
    indiv = indiv or {}
    gel_g = p["gluc_gel_g"]
    out = {"gels_g": p["nb_gels"] * gel_g, "gel_sous_uefa": gel_g < 30,
           "cafeine_prescrite": bool(indiv.get("cafeine")),
           "alerte_cafeine": "Match le soir : décaler ou réduire la caféine (sommeil)."
           if indiv.get("cafeine") and match_soir else ""}
    poids = _num(poids)
    if not poids:
        return {**out, "repas_pre_g": None, "hydra_pre_ml": None, "cafeine_mg": None, "recup_g_h": None}
    return {**out, "repas_pre_g": poids * p["repas_pre_gkg"],
            "hydra_pre_ml": poids * p["hydra_pre_mlkg"],
            "cafeine_mg": poids * p["cafeine_mgkg"] if indiv.get("cafeine") else None,
            "recup_g_h": poids * p["recup_gkgh"]}


def pesee(avant, apres, p: dict) -> dict:
    """Pesée avant / après match : perte, % du poids, boisson à donner, contrôle."""
    av, ap = _num(avant), _num(apres)
    if av is None or ap is None or av <= 0:
        return {"perte_kg": None, "perte_pct": None, "boisson_l": None, "controle": ""}
    perte = av - ap
    pct = perte / av * 100
    return {"perte_kg": perte, "perte_pct": pct, "boisson_l": max(0.0, perte) * p["rehydrat_lkg"],
            "controle": "Perte élevée : surveiller" if pct >= p["seuil_perte_pct"] else "OK"}


# ── Repères (feuille « Repères » du classeur, complétée par les deux consensus) ─────────
REPERES = [
    ("Alimentation", "Glucides",
     "Un féculent à chaque repas. Quantité selon le type de jour : 3–8 g/kg les jours d'entraînement, "
     "6–8 g/kg la veille, le jour et le lendemain de match (UEFA). Classeur : 6 g/kg."),
    ("Alimentation", "Protéines",
     "1,6 g/kg/j en 4 prises (1 portion de viande, poisson, œuf ou protéine végétale = 25 g). Whey (lait, sinon "
     "végétale) possible en complément, mais avant tout par l'alimentation. UEFA : ~0,3–0,4 g/kg par repas ; "
     "protéines avant le coucher utiles (fromage blanc)."),
    ("Alimentation", "Lipides",
     "Non comptés dans l'énergie affichée (glucides + protéines). UEFA juniors : 25–35 % de l'apport énergétique ; "
     "ne pas les restreindre (risque de carences en fer, calcium, vitamines A, D, E, K)."),
    ("Alimentation", "Boissons",
     "Eau et boissons d'effort ; objectif = urines claires. Alcool = 0."),
    ("Alimentation", "À limiter",
     "Ultratransformés, charcuteries, fritures, sucreries : tout ce qui n'existe pas à l'état naturel. "
     "Congelés / surgelés = très bien."),
    ("Effort", "Avant (3 h avant le coup d'envoi)",
     "Repas à base de glucides, 2 g/kg, sans fibres (UEFA : 1–3 g/kg, 3–4 h avant). Boire 5–7 mL/kg dans les 2–4 h "
     "avant le match (UEFA)."),
    ("Effort", "Pendant",
     "1 gel en fin d'échauffement ; 1 gel + boisson d'effort à la mi-temps ; une gorgée toutes les 20 min. "
     "UEFA : ~30–60 g de glucides à chacun de ces deux moments. Gels à tester avant."),
    ("Effort", "Après",
     "Pesée avant et après ; 1,5 L de boisson d'effort par kg perdu + repas glucidique et salé. UEFA : ~1 g/kg/h de "
     "glucides pendant 4 h. Avant de dormir : 1 bol de fromage blanc."),
    ("Compléments", "Caféine",
     "3 mg/kg avant match ; attention si match le soir. Sur prescription du médecin (CIO : 3–6 mg/kg ~60 min avant)."),
    ("Compléments", "Créatine",
     "5 g/j. Preuves très modestes (force, sprints répétés) ; prise de poids liée à l'eau. Sur prescription du "
     "médecin (UEFA / CIO : entretien 3–5 g/j)."),
    ("Compléments", "Juniors (< 18 ans)",
     "UEFA : usage général des compléments à restreindre ; le médecin ou un nutritionniste évalue chaque joueuse."),
    ("Compléments", "Vitamine D, fer",
     "Uniquement en cas de carence confirmée. UEFA juniors : contrôler régulièrement ferritine et hémoglobine "
     "(besoins en fer élevés après les premières règles) ; calcium 1200–1500 mg/j chez l'adolescente."),
    ("Compléments", "Autres", "Néant."),
    ("Antidopage", "Vigilance",
     "Stéroïdes présents dans de nombreux compléments : privilégier les produits certifiés (Informed Sport, "
     "AFNOR NF V 94-001 en France)."),
    ("Santé", "Disponibilité énergétique",
     "UEFA : un déficit énergétique chronique (RED-S) touche aussi les joueuses juniors (cycle menstruel, os, "
     "fractures de fatigue). Suivre taille, poids et IMC pour l'âge ; plis cutanés en valeur absolue plutôt que "
     "% de masse grasse calculé."),
]

SOURCES = [
    "Collins J, et al. UEFA expert group statement on nutrition in elite football. Br J Sports Med "
    "2021;55:416–442. doi:10.1136/bjsports-2019-101961",
    "Maughan RJ, et al. IOC consensus statement: dietary supplements and the high-performance athlete. "
    "Br J Sports Med 2018;52:439–455. doi:10.1136/bjsports-2018-099027",
]
