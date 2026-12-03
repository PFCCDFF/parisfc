"""
gardiennes_utils.py

Match → Performance Individuelle, fenêtre « 🧤 Gardiennes » : indicateurs de gardienne
calculés depuis les exports Bepro « Raw Event » (bepro_utils.bepro_events_frame, repère des
rapports : x 0-100 attaque vers la droite, la gardienne du Paris FC défend le but en x = 0,
y 0-68 avec y = 0 = couloir gauche).

Événements Bepro utilisés :
- « Saves » (Type = Catches / Parries) : arrêts, captés ou repoussés ;
- « Goals Conceded » : buts encaissés (attribués à la gardienne) ;
- « Aerial Control » (Outcome) : sorties aériennes ;
- « Defensive Line Supports » : couvertures en profondeur ;
- « Passes » (Distance, Outcome, to_x / to_y), « Ball In Hand », « Set Pieces / Goal Kicks » :
  jeu au pied et relances.
Les tirs adverses ne sont pas exportés : tirs cadrés subis = arrêts + buts encaissés.

Charge : sRPE (RPE saisie × durée de la séance) et monotonie de Foster.
Sans dépendance Streamlit (tests : tests/test_gardiennes_utils.py).
"""

from __future__ import annotations

import math
from collections import Counter
from typing import Optional

import pandas as pd

LONGUEUR_M = 105.0          # x 0-100 → mètres
LARGEUR = 68.0              # y déjà en mètres (0-68)
TIERS = 100.0 / 3
GAP_POSSESSION_MS = 15000   # même règle que bepro_utils (possession close après 15 s sans action)
DEBUT_POSSESSION = {"Recoveries", "Interceptions", "Step-in"}
DISTANCES = {"Short Passes": "Courte", "Medium Range Passes": "Moyenne", "Long Passes": "Longue"}
ORDRE_DISTANCES = ["Courte", "Moyenne", "Longue", "Non précisée"]
ORDRE_TIERS = ["Tiers défensif", "Tiers médian", "Tiers offensif"]
ORDRE_COULOIRS = ["Couloir gauche", "Couloir central", "Couloir droit"]
MINUTES_MATCH_COMPLET = 80  # « match sans encaisser » : joué au moins 80 minutes


def est_gardienne(poste: str) -> bool:
    return "gardien" in str(poste or "").lower()


def _noms(r) -> list:
    return [e.get("event_name") for e in (r.get("events") or [])]


def _prop(r, nom: str, cle: str):
    for e in r.get("events") or []:
        if e.get("event_name") == nom:
            return (e.get("property") or {}).get(cle)
    return None


def _a(r, nom: str) -> bool:
    return nom in _noms(r)


def distance_but(x, y) -> Optional[float]:
    """Distance (m) au centre du but défendu (x = 0, y = 34)."""
    if x is None or y is None or (isinstance(x, float) and math.isnan(x)) or (isinstance(y, float) and math.isnan(y)):
        return None
    return round(math.hypot(float(x) * LONGUEUR_M / 100.0, float(y) - LARGEUR / 2), 1)


def tiers(x) -> str:
    return ORDRE_TIERS[0] if x < TIERS else (ORDRE_TIERS[1] if x < 2 * TIERS else ORDRE_TIERS[2])


def couloir(y) -> str:
    return ORDRE_COULOIRS[0] if y < LARGEUR / 3 else (ORDRE_COULOIRS[1] if y <= LARGEUR * 2 / 3 else ORDRE_COULOIRS[2])


def _equipe_pfc(df: pd.DataFrame) -> pd.DataFrame:
    """Actions du Paris FC, dans l'ordre du match."""
    if df is None or df.empty:
        return df.iloc[0:0] if df is not None else pd.DataFrame()
    t = df["team"].astype(str).str.lower()
    d = df[t.str.contains("paris")] if t.str.contains("paris").any() else df
    return d.assign(_t=pd.to_numeric(d["time_ms"], errors="coerce")).sort_values("_t", kind="stable")


def _receveuse(suite: list, gk: str) -> Optional[str]:
    """Joueuse qui reçoit la passe : 1re action « Passes Received » de l'équipe dans les 10 s."""
    for r in suite[:3]:
        if r["player"] != gk:
            return r["player"] if _a(r, "Passes Received") else None
    return None


def stats_match(df: pd.DataFrame, gk: str, minutes: float = 0.0) -> dict:
    """Indicateurs d'une gardienne (nom Bepro `gk`) sur un match Bepro."""
    d = _equipe_pfc(df)
    rows = d.to_dict("records")
    s = {"minutes": float(minutes or 0), "arrets": 0, "captes": 0, "repousses": 0, "buts": 0,
         "aeriens": 0, "aeriens_ok": 0, "couvertures": 0, "dist_couv": [],
         "passes": 0, "passes_ok": 0, "par_distance": {}, "par_tiers": Counter(), "par_couloir": Counter(),
         "receveuses": Counter(), "relances": {"Dégagement 6 m": 0, "Main": 0, "Pied (jeu)": 0},
         "possessions": 0, "poss_milieu": 0, "poss_dernier_tiers": 0,
         "pts_arrets": [], "pts_interventions": [], "pts_passes": []}
    vus = set()  # index des actions déjà comptées dans une possession lancée
    for i, r in enumerate(rows):
        if r["player"] != gk:
            continue
        x, y = r.get("x"), r.get("y")
        if _a(r, "Saves"):
            s["arrets"] += 1
            typ = _prop(r, "Saves", "Type")
            s["captes" if typ == "Catches" else "repousses"] += 1
            s["pts_arrets"].append({"x": x, "y": y, "type": "Capté" if typ == "Catches" else "Repoussé"})
        if _a(r, "Goals Conceded"):
            s["buts"] += 1
            s["pts_arrets"].append({"x": x, "y": y, "type": "But"})
        if _a(r, "Aerial Control"):
            s["aeriens"] += 1
            ok = _prop(r, "Aerial Control", "Outcome") == "Succeeded"
            s["aeriens_ok"] += int(ok)
            s["pts_interventions"].append({"x": x, "y": y, "type": "Sortie aérienne" + ("" if ok else " manquée")})
        if _a(r, "Defensive Line Supports"):
            s["couvertures"] += 1
            dist = distance_but(x, y)
            if dist is not None:
                s["dist_couv"].append(dist)
            s["pts_interventions"].append({"x": x, "y": y, "type": "Couverture"})
        if _a(r, "Passes"):
            s["passes"] += 1
            ok = _prop(r, "Passes", "Outcome") == "Succeeded"
            s["passes_ok"] += int(ok)
            dlab = DISTANCES.get(_prop(r, "Passes", "Distance") or "", "Non précisée")
            pd_ = s["par_distance"].setdefault(dlab, [0, 0])
            pd_[0] += 1
            pd_[1] += int(ok)
            tx, ty = r.get("to_x"), r.get("to_y")
            if tx is not None and not pd.isna(tx) and ty is not None and not pd.isna(ty):
                s["par_tiers"][tiers(tx)] += 1
                s["par_couloir"][couloir(ty)] += 1
                s["pts_passes"].append({"x": x, "y": y, "to_x": tx, "to_y": ty, "ok": ok})
            if _prop(r, "Set Pieces", "Type") == "Goal Kicks":
                s["relances"]["Dégagement 6 m"] += 1
            elif _a(r, "Ball In Hand"):
                s["relances"]["Main"] += 1
            else:
                s["relances"]["Pied (jeu)"] += 1
            if ok:
                rec = _receveuse(rows[i + 1:], gk)
                if rec:
                    s["receveuses"][rec] += 1
        # Possession lancée par la gardienne : arrêt capté, relance (main, 6 m) ou passe
        lance = (_a(r, "Saves") and _prop(r, "Saves", "Type") == "Catches") or _a(r, "Ball In Hand") \
            or _a(r, "Passes") or (_a(r, "Aerial Control") and _prop(r, "Aerial Control", "Outcome") == "Succeeded")
        if lance and i not in vus:
            xmax = _suivre_possession(rows, i, vus)
            s["possessions"] += 1
            s["poss_milieu"] += int(xmax >= TIERS)
            s["poss_dernier_tiers"] += int(xmax >= 2 * TIERS)
    return s


def _suivre_possession(rows: list, i: int, vus: set) -> float:
    """Abscisse la plus avancée atteinte par la possession qui part de l'action `i`."""
    xmax = 0.0
    t_prec = rows[i]["_t"]
    for j in range(i, len(rows)):
        r = rows[j]
        if j > i:
            if pd.isna(r["_t"]) or pd.isna(t_prec) or r["_t"] - t_prec > GAP_POSSESSION_MS:
                break
            if DEBUT_POSSESSION & set(_noms(r)) or _a(r, "Set Pieces"):
                break
        vus.add(j)
        t_prec = r["_t"]
        if r.get("x") is not None and not pd.isna(r.get("x")):
            xmax = max(xmax, float(r["x"]))
        perte = False
        for nom in ("Passes", "Crosses"):
            if _a(r, nom):
                if _prop(r, nom, "Outcome") == "Succeeded":
                    tx = r.get("to_x")
                    if tx is not None and not pd.isna(tx):
                        xmax = max(xmax, float(tx))
                else:
                    perte = True
        if (_a(r, "Take-on") and _prop(r, "Take-on", "Outcome") == "Failed") or _a(r, "Mistakes") \
                or _a(r, "Shots & Goals") or _a(r, "Offsides"):
            perte = True
        if perte:
            break
    return xmax


def cumul(matchs: list) -> dict:
    """Somme des stats_match de plusieurs matchs + ratios."""
    c = {"matchs": len(matchs), "minutes": 0.0, "arrets": 0, "captes": 0, "repousses": 0, "buts": 0,
         "aeriens": 0, "aeriens_ok": 0, "couvertures": 0, "dist_couv": [], "passes": 0, "passes_ok": 0,
         "par_distance": {}, "par_tiers": Counter(), "par_couloir": Counter(), "receveuses": Counter(),
         "relances": Counter(), "possessions": 0, "poss_milieu": 0, "poss_dernier_tiers": 0,
         "pts_arrets": [], "pts_interventions": [], "pts_passes": [], "sans_encaisser": 0}
    for m in matchs:
        for k in ("minutes", "arrets", "captes", "repousses", "buts", "aeriens", "aeriens_ok", "couvertures",
                  "passes", "passes_ok", "possessions", "poss_milieu", "poss_dernier_tiers"):
            c[k] += m[k]
        for k in ("dist_couv", "pts_arrets", "pts_interventions", "pts_passes"):
            c[k] += m[k]
        for k in ("par_tiers", "par_couloir", "receveuses", "relances"):
            c[k].update(m[k])
        for dl, (n, ok) in m["par_distance"].items():
            v = c["par_distance"].setdefault(dl, [0, 0])
            v[0] += n
            v[1] += ok
        if m["buts"] == 0 and m["minutes"] >= MINUTES_MATCH_COMPLET:
            c["sans_encaisser"] += 1
    c.update(ratios(c))
    return c


def _pct(a, b) -> Optional[float]:
    return round(100.0 * a / b, 1) if b else None


def ratios(s: dict) -> dict:
    p90 = 90.0 / s["minutes"] if s.get("minutes") else None
    return {
        "tirs_cadres": s["arrets"] + s["buts"],
        "pct_arrets": _pct(s["arrets"], s["arrets"] + s["buts"]),
        "pct_captes": _pct(s["captes"], s["arrets"]),
        "buts_90": round(s["buts"] * p90, 2) if p90 else None,
        "pct_aeriens": _pct(s["aeriens_ok"], s["aeriens"]),
        "couv_90": round(s["couvertures"] * p90, 2) if p90 else None,
        "dist_couv_moy": round(sum(s["dist_couv"]) / len(s["dist_couv"]), 1) if s["dist_couv"] else None,
        "pct_passes": _pct(s["passes_ok"], s["passes"]),
        "pct_poss_milieu": _pct(s["poss_milieu"], s["possessions"]),
        "pct_poss_dernier_tiers": _pct(s["poss_dernier_tiers"], s["possessions"]),
    }


def tableau_passes(c: dict) -> pd.DataFrame:
    rows = []
    for dl in ORDRE_DISTANCES:
        if dl in c["par_distance"]:
            n, ok = c["par_distance"][dl]
            rows.append({"Distance": dl, "Tentées": n, "Réussies": ok, "% réussite": _pct(ok, n)})
    return pd.DataFrame(rows, columns=["Distance", "Tentées", "Réussies", "% réussite"])


# ── Charge (sRPE) ───────────────────────────────────────────────────────────

def charge_quotidienne(rpe: pd.DataFrame, durees: pd.Series, debut, fin) -> pd.DataFrame:
    """Une ligne par jour de [debut, fin] : RPE, durée (min), sRPE = RPE × durée (0 sans séance).
    `rpe` : colonnes DATE, RPE ; `durees` : durée de séance par date (médiane de l'équipe au GPS)."""
    jours = pd.date_range(pd.Timestamp(debut).normalize(), pd.Timestamp(fin).normalize(), freq="D")
    out = pd.DataFrame({"DATE": jours})
    if rpe is None or rpe.empty:
        out["RPE"], out["DUREE"], out["SRPE"] = float("nan"), float("nan"), 0.0
        return out
    r = rpe.assign(DATE=pd.to_datetime(rpe["DATE"]).dt.normalize()).groupby("DATE")["RPE"].mean()
    out["RPE"] = out["DATE"].map(r)
    dur = durees if durees is not None else pd.Series(dtype=float)
    out["DUREE"] = out["DATE"].map(dur)
    if not dur.empty:  # jour sans GPS de l'équipe : durée habituelle des séances
        out.loc[out["RPE"].notna(), "DUREE"] = out.loc[out["RPE"].notna(), "DUREE"].fillna(float(dur.median()))
    out["SRPE"] = (out["RPE"] * out["DUREE"]).fillna(0.0)
    return out


def monotonie(quot: pd.DataFrame) -> pd.DataFrame:
    """Par bloc de 7 jours en remontant depuis le dernier jour : charge, monotonie de Foster
    (moyenne ÷ écart-type des charges quotidiennes) et contrainte (charge × monotonie)."""
    if quot is None or quot.empty:
        return pd.DataFrame(columns=["Semaine", "Séances", "Charge", "Monotonie", "Contrainte"])
    q = quot.sort_values("DATE").reset_index(drop=True)
    rows = []
    for k in range(len(q) // 7):
        b = q.iloc[len(q) - 7 * (k + 1): len(q) - 7 * k]
        sd = b["SRPE"].std(ddof=0)
        mono = round(b["SRPE"].mean() / sd, 2) if sd > 0 else None
        charge = float(b["SRPE"].sum())
        rows.append({"Semaine": f"{b['DATE'].iloc[0]:%d/%m} → {b['DATE'].iloc[-1]:%d/%m}",
                     "Séances": int((b["SRPE"] > 0).sum()), "Charge": round(charge),
                     "Monotonie": mono, "Contrainte": round(charge * mono) if mono else None})
    return pd.DataFrame(rows[::-1])
