"""
alimentation_supabase.py

Remplit les tables de match et de GPS de Supabase avec les données de la plateforme, lues
exactement comme l'app les lit (fichiers du serveur, corrections et choix compris) :

  joueuses          noms officiels de l'Effectif (Gestion → Effectif)
  matchs            un match = une date + une catégorie (clé « AAAA-MM-JJ|U19 ») : adversaire,
                    compétition, journée, lieu, score, système, saison, présence des sources
                    (Sportscode / Bepro / GPS) et source choisie pour le collectif / l'individuel
  evenements_match  lignes du codage de l'analyste (Sportscode), toutes, tags en jsonb
  evenements_bepro  instants des exports Bepro, corrections d'attribution appliquées
  entrainements     une séance = une date + une catégorie
  sessions_gps      une ligne par joueuse et par match / séance (+ zones_vitesse_gps)

Lancé chaque nuit par maj_quotidienne.py, après la sauvegarde. Incrémental : chaque match et
chaque séance porte une empreinte de son contenu ; seuls les nouveaux ou modifiés sont réécrits
(et ceux qui ont disparu du serveur sont supprimés). `reconstruire=True` vide d'abord les tables
(premier remplissage). evenement_tags (ancien format clé / valeur) n'est plus alimentée : les
tags sont dans evenements_match.tags. Schéma : sql/2026-12-17_alimentation_supabase.sql.

Deux parties : `preparer(pfc)` lit les données via le module de l'app (paris_football_club,
chargé par maj_quotidienne.py) ; `ecrire(sb, prep)` ne dépend que du client Supabase
(tests : tests/test_alimentation_supabase.py). `diagnostic(prep)` = comptes seuls, sans écrire.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
from datetime import date, datetime
from typing import Callable, Dict, List, Optional

LOT = 500            # lignes par requête d'insertion
PAGE = 1000          # pagination PostgREST

# Tables vidées par reconstruire=True, enfants d'abord
TABLES_RECONSTRUITES = ["evenement_tags", "zones_vitesse_gps", "sessions_gps", "evenements_bepro",
                        "evenements_match", "matchs", "entrainements", "joueuses"]


# ── Utilitaires ─────────────────────────────────────────────────────────────────

def json_ok(v):
    """Valeur sérialisable en JSON : numpy / pandas → Python, NaN → None, dates → ISO."""
    if v is None:
        return None
    if not isinstance(v, (dict, list, tuple, str, bytes)):
        try:
            if v != v:  # NaN, NaT, pd.NA
                return None
        except Exception:
            pass
    if isinstance(v, dict):
        return {str(k): json_ok(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [json_ok(x) for x in v]
    if hasattr(v, "item") and not isinstance(v, (str, bytes)):
        try:
            v = v.item()
        except Exception:
            pass
    if isinstance(v, float):
        return None if math.isnan(v) or math.isinf(v) else v
    if isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if hasattr(v, "isoformat"):
        try:
            return v.isoformat()
        except Exception:
            pass
    return str(v)


def empreinte(obj) -> str:
    return hashlib.sha256(json.dumps(json_ok(obj), sort_keys=True, ensure_ascii=False)
                          .encode("utf-8")).hexdigest()


def categorie(txt) -> str:
    m = re.search(r"U(\d{2})", str(txt or "").upper())
    return f"U{m.group(1)}" if m else ""


def cle(d, cat: str) -> str:
    return f"{_iso(d)}|{cat or 'U'}"


def _iso(d) -> str:
    if isinstance(d, str):
        return d[:10]
    return d.strftime("%Y-%m-%d")


def saison(d) -> str:
    y = d.year if d.month >= 7 else d.year - 1
    return f"{y % 100:02d}/{(y + 1) % 100:02d}"


# ── Préparation : lecture des données comme l'app ───────────────────────────────

def preparer(pfc, log: Callable[[str], None] = print) -> dict:
    """{"joueuses": [noms officiels], "matchs": {cle: {...}}, "entrainements": {cle: {...}}}.
    Chaque match / séance : {"ligne": colonnes de la table, "evenements", "bepro", "gps"}."""
    import pandas as pd
    import effectif_utils as EU
    import bepro_utils as BU
    from parsing_utils import row_to_evenement_and_tags, row_to_gps_metrics, row_to_zones_vitesse

    eff = EU.charger(pfc.EFFECTIF_PATH) or EU.vide()
    officiels = sorted(set(EU.noms(eff)))

    def rattacher(brut) -> Optional[str]:
        try:
            return pfc.nom_officiel(str(brut)) if brut and str(brut).strip() else None
        except Exception:
            return None

    matchs: Dict[str, dict] = {}

    def match(d, cat) -> dict:
        d = pd.Timestamp(d).normalize()
        k = cle(d, cat)
        if k not in matchs:
            matchs[k] = {"ligne": {"cle": k, "date": _iso(d), "categorie": cat, "saison": saison(d),
                                   "adversaire": "", "competition": "", "journee": "", "lieu": "",
                                   "score_pfc": None, "score_adversaire": None, "systeme_jeu_pfc": "",
                                   "a_sportscode": False, "a_bepro": False, "a_gps": False,
                                   "source_collectif": "", "source_individuel": ""},
                         "evenements": [], "bepro": [], "gps": []}
        return matchs[k]

    def score(txt):
        p = [x.strip() for x in str(txt or "").replace("–", "-").split("-")]
        return (int(p[0]), int(p[1])) if len(p) == 2 and all(x.isdigit() for x in p) else (None, None)

    # 1. Codage de l'analyste (mêmes fichiers, même fusion collectif + individuel que l'app)
    for t in pfc.load_tactical_files():
        if t.get("date") is None or pd.isna(t.get("date")) or t.get("df") is None:
            continue
        df = t["df"]
        m = match(t["date"], categorie(t.get("filename")))
        L = m["ligne"]
        try:
            ctx = pfc._get_match_context(df)
        except Exception:
            ctx = {}
        adv = ctx.get("adversaire") or t.get("adversaire") or ""
        sp, sa = score(f"{ctx.get('score_pfc', '')}-{ctx.get('score_adv', '')}")
        L.update({"a_sportscode": True, "adversaire": adv,
                  "competition": t.get("competition") or ctx.get("competition") or "",
                  "journee": str(t.get("journee") or ctx.get("journee") or ""),
                  "lieu": ctx.get("lieu") or "", "systeme_jeu_pfc": ctx.get("systeme") or "",
                  "score_pfc": sp, "score_adversaire": sa})
        marqueurs = {"pfc", "start", ""} | ({pfc.normalize_str(adv)} if adv else set())
        for row in df.to_dict("records"):
            ev, tags = row_to_evenement_and_tags(pd.Series(row))
            brut = "" if row.get("Row") is None or pd.isna(row.get("Row")) else str(row.get("Row")).strip()
            off = None if pfc.normalize_str(brut) in marqueurs else rattacher(brut)
            m["evenements"].append(json_ok({**ev, "row_brut": brut, "joueuse": off, "tags": tags}))

    # 2. Bepro (corrections d'attribution appliquées à la lecture)
    bepro = BU.load_bepro_folder(pfc.BEPRO_FOLDER, pfc.BEPRO_CORRECTIONS_PATH)
    scores = pfc.load_scores_matchs()
    for v in bepro.values():
        info = v["info"]
        if info.get("date") is None:
            continue
        cat = BU.bepro_categorie(info)
        m = match(info["date"], cat)
        L = m["ligne"]
        L["a_bepro"] = True
        if not L["a_sportscode"]:
            home, away = info.get("home", ""), info.get("away", "")
            adv = away if re.search(r"paris\s*fc", home, re.IGNORECASE) else home
            L["adversaire"] = re.sub(r"\s+U\d{2}\b.*$", "", adv).strip() or adv
            L["competition"] = info.get("competition", "") or ""
            sc = scores.get(L["cle"], "") or (scores.get(L["cle"].replace("U23", "U19"), "") if cat == "U23" else "")
            L["score_pfc"], L["score_adversaire"] = score(sc)
        for r in v["df"].to_dict("records"):
            m["bepro"].append(json_ok({
                "equipe": r.get("team"), "joueuse_bepro": r.get("player_bepro", r.get("player")),
                "joueuse_attribuee": r.get("player"), "joueuse": rattacher(r.get("player")),
                "maillot": r.get("shirt"), "periode": r.get("period"), "temps_ms": r.get("time_ms"),
                "evenements": r.get("events") or [], "x": r.get("x"), "y": r.get("y"),
                "to_x": r.get("to_x"), "to_y": r.get("to_y")}))

    # Source choisie (analyste / Bepro) quand les deux existent
    for m in matchs.values():
        L = m["ligne"]
        if L["a_sportscode"] and L["a_bepro"]:
            L["source_collectif"] = pfc.source_match(L["date"], L["categorie"], "collectif")
            L["source_individuel"] = pfc.source_match(L["date"], L["categorie"], "individuel")
        else:
            L["source_collectif"] = L["source_individuel"] = "bepro" if L["a_bepro"] else "analyste"

    # 3. GPS (mêmes lectures que l'app : collect_data, toutes saisons)
    res = pfc.collect_data()
    gps_raw = res[2] if len(res) > 2 else pd.DataFrame()
    gps_match = res[4] if len(res) > 4 else pd.DataFrame()

    def session(row) -> dict:
        s = pd.Series(row)
        brut = row.get("Player") or row.get("NOM")
        metr = row_to_gps_metrics(s)
        connus = {"Player", "NOM", "DATE", "SEMAINE", "__source_file"}
        metr["donnees_brutes"] = {**(metr.get("donnees_brutes") or {}), "nom_gps": brut,
                                  **{k: v for k, v in row.items() if k not in connus
                                     and isinstance(json_ok(v), (int, float, str)) and json_ok(v) is not None}}
        src = str(row.get("__source_file") or "")
        capteur = "GF1" if src.upper().startswith(str(getattr(pfc, "GPS_GF1_PREFIX", "GF1")).upper()) else "GPS_V2"
        return json_ok({"joueuse": rattacher(brut), "nom_gps": brut, "capteur": capteur,
                        "metriques": metr, "zones": row_to_zones_vitesse(s)})

    par_date: Dict[str, List[str]] = {}
    for k in matchs:
        par_date.setdefault(k.split("|")[0], []).append(k)
    sans_match = set()
    if isinstance(gps_match, pd.DataFrame) and not gps_match.empty and "DATE" in gps_match.columns:
        for row in gps_match.to_dict("records"):
            d = pd.to_datetime(row.get("DATE"), errors="coerce")
            if pd.isna(d):
                continue
            cat = categorie(row.get("__source_file"))
            k = cle(d, cat)
            if k not in matchs:  # catégorie absente du nom du fichier GPS : seul match du jour
                cands = par_date.get(_iso(d), [])
                k = cands[0] if len(cands) == 1 else None
            if k is None:
                m = match(d, cat)
                sans_match.add(m["ligne"]["cle"])
                if not m["ligne"]["adversaire"]:  # match sans codage : adversaire du nom du fichier GPS
                    try:
                        mi = pfc.parse_match_info_from_filename(str(row.get("__source_file") or ""))
                        m["ligne"]["adversaire"] = mi.get("adversaire") or ""
                        m["ligne"]["journee"] = m["ligne"]["journee"] or str(mi.get("journee") or "")
                    except Exception:
                        pass
            else:
                m = matchs[k]
            m["ligne"]["a_gps"] = True
            m["gps"].append(session(row))

    entrainements: Dict[str, dict] = {}
    if isinstance(gps_raw, pd.DataFrame) and not gps_raw.empty and "DATE" in gps_raw.columns:
        for row in gps_raw.to_dict("records"):
            d = pd.to_datetime(row.get("DATE"), errors="coerce")
            if pd.isna(d):
                continue
            d = d.normalize()
            cat = categorie(row.get("__source_file")) or "U19"
            k = cle(d, cat)
            e = entrainements.setdefault(k, {"ligne": {"cle": k, "date": _iso(d), "categorie": cat},
                                             "gps": []})
            e["gps"].append(session(row))

    log(f"Préparation : {len(officiels)} joueuses, {len(matchs)} matchs, {len(entrainements)} séances, "
        f"{sum(len(m['evenements']) for m in matchs.values())} actions analyste, "
        f"{sum(len(m['bepro']) for m in matchs.values())} instants Bepro, "
        f"{sum(len(m['gps']) for m in matchs.values()) + sum(len(e['gps']) for e in entrainements.values())} "
        f"lignes GPS ({len(sans_match)} matchs avec GPS seulement).")
    return {"joueuses": officiels, "matchs": matchs, "entrainements": entrainements}


def diagnostic(prep: dict) -> List[str]:
    """Comptes seuls (aucun nom) : pour vérifier une préparation avant d'écrire."""
    ms = prep["matchs"].values()
    ev = [e for m in ms for e in m["evenements"]]
    bp = [b for m in ms for b in m["bepro"]]
    gp = [g for m in ms for g in m["gps"]] + [g for e in prep["entrainements"].values() for g in e["gps"]]
    pct = lambda n, d: f"{100 * n / d:.0f} %" if d else "—"
    cles_metr = sorted({k for g in gp for k in g["metriques"] if k != "donnees_brutes"})
    return [
        f"joueuses (Effectif) : {len(prep['joueuses'])}",
        f"matchs : {len(prep['matchs'])} (Sportscode {sum(m['ligne']['a_sportscode'] for m in ms)}, "
        f"Bepro {sum(m['ligne']['a_bepro'] for m in ms)}, GPS {sum(m['ligne']['a_gps'] for m in ms)}, "
        f"score connu {sum(m['ligne']['score_pfc'] is not None for m in ms)})",
        f"saisons : {', '.join(sorted({m['ligne']['saison'] for m in ms}))}",
        f"actions analyste : {len(ev)} (rattachées à une joueuse : {sum(bool(e['joueuse']) for e in ev)}, "
        f"lignes équipe / adversaire / noms inconnus : {sum(not e['joueuse'] for e in ev)})",
        f"instants Bepro : {len(bp)} (rattachés : {pct(sum(bool(b['joueuse']) for b in bp), len(bp))})",
        f"séances d'entraînement : {len(prep['entrainements'])}",
        f"lignes GPS : {len(gp)} (rattachées : {pct(sum(bool(g['joueuse']) for g in gp), len(gp))}, "
        f"avec zones : {pct(sum(bool(g['zones']) for g in gp), len(gp))})",
        f"métriques GPS trouvées : {', '.join(cles_metr)}",
    ]


# ── Écriture dans Supabase ───────────────────────────────────────────────────────

def _tout(sb, table: str, colonnes: str, filtre=None) -> list:
    out, i = [], 0
    while True:
        q = sb.table(table).select(colonnes)
        if filtre:
            q = filtre(q)
        lot = q.range(i, i + PAGE - 1).execute().data or []
        out.extend(lot)
        if len(lot) < PAGE:
            return out
        i += PAGE


def _inserer(sb, table: str, lignes: list, retour: bool = False) -> list:
    ids = []
    for i in range(0, len(lignes), LOT):
        r = sb.table(table).insert(lignes[i:i + LOT]).execute()
        if retour:
            ids.extend(x["id"] for x in (r.data or []))
    return ids


def _par_lots(valeurs: list, n: int = 200):
    for i in range(0, len(valeurs), n):
        yield valeurs[i:i + n]


def _vider(sb, table: str, log: Callable[[str], None] = print) -> None:
    try:
        sb.table(table).delete().not_.is_("id", "null").execute()
    except Exception as e:
        log(f"Reconstruction : {table} non vidée ({type(e).__name__} : {str(e)[:160]})")


def _supprimer_enfants(sb, colonne: str, ident) -> None:
    """Supprime ce qui dépend d'un match (colonne="match_id") ou d'une séance."""
    sess = [s["id"] for s in _tout(sb, "sessions_gps", "id", lambda q: q.eq(colonne, ident))]
    for lot in _par_lots(sess):
        sb.table("zones_vitesse_gps").delete().in_("session_gps_id", lot).execute()
    sb.table("sessions_gps").delete().eq(colonne, ident).execute()
    if colonne == "match_id":
        sb.table("evenements_match").delete().eq("match_id", ident).execute()
        sb.table("evenements_bepro").delete().eq("match_id", ident).execute()


def _capteur(sb, nom: str, cache: dict):
    if nom not in cache:
        r = sb.table("capteurs_gps").select("id").eq("nom", nom).execute().data
        cache[nom] = r[0]["id"] if r else sb.table("capteurs_gps").insert(
            {"nom": nom, "format_source": nom.lower()}).execute().data[0]["id"]
    return cache[nom]


def _ecrire_gps(sb, sessions: list, lien: dict, ids_j: dict, capteurs: dict) -> int:
    # sessions_gps.joueuse_id est obligatoire : les noms absents de l'Effectif (non rattachés,
    # invisibles dans l'app aussi) ne sont pas envoyés ; comptés dans « gps_non_rattaches ».
    sessions = [g for g in sessions if ids_j.get(g["joueuse"])]
    lignes = [{**g["metriques"], **lien, "joueuse_id": ids_j.get(g["joueuse"]),
               "capteur_id": _capteur(sb, g["capteur"], capteurs)} for g in sessions]
    ids = _inserer(sb, "sessions_gps", lignes, retour=True)
    zones = [{**z, "session_gps_id": sid} for sid, g in zip(ids, sessions) for z in g["zones"]]
    _inserer(sb, "zones_vitesse_gps", zones)
    return len(lignes)


def ecrire(sb, prep: dict, reconstruire: bool = False, log: Callable[[str], None] = print) -> dict:
    """Met Supabase en accord avec `prep`. Retourne les comptes de ce qui a été écrit."""
    st = {"matchs_ecrits": 0, "matchs_inchanges": 0, "matchs_supprimes": 0,
          "seances_ecrites": 0, "seances_inchangees": 0, "seances_supprimees": 0,
          "actions": 0, "bepro": 0, "gps": 0, "gps_non_rattaches": 0, "joueuses_ajoutees": 0}
    if reconstruire:
        for t in TABLES_RECONSTRUITES:
            _vider(sb, t, log)
        log("Reconstruction : tables de match et de GPS vidées.")

    # Joueuses (noms officiels de l'Effectif ; les autres noms restent dans row_brut / nom_gps)
    exist = {r["nom_complet"]: r["id"] for r in _tout(sb, "joueuses", "id,nom_complet")}
    manquantes = [n for n in prep["joueuses"] if n not in exist]
    if manquantes:
        ids = _inserer(sb, "joueuses", [{"nom_complet": n} for n in manquantes], retour=True)
        exist.update(zip(manquantes, ids))
        st["joueuses_ajoutees"] = len(manquantes)
    capteurs: dict = {}

    # Matchs
    en_base = {r["cle"]: r for r in _tout(sb, "matchs", "id,cle,empreinte") if r.get("cle")}
    erreurs: List[str] = []
    for k, m in prep["matchs"].items():
      try:
        emp = empreinte(m)
        ligne = {**_sans_vide(m["ligne"]), "empreinte": None}  # posée une fois tout écrit
        ancien = en_base.get(k)
        if ancien and ancien.get("empreinte") == emp:
            st["matchs_inchanges"] += 1
            continue
        if ancien:
            _supprimer_enfants(sb, "match_id", ancien["id"])
            sb.table("matchs").update(ligne).eq("id", ancien["id"]).execute()
            mid = ancien["id"]
        else:
            mid = sb.table("matchs").insert(ligne).execute().data[0]["id"]
        evs = [{**{x: e[x] for x in e if x not in ("joueuse",)}, "match_id": mid,
                "joueuse_id": exist.get(e["joueuse"])} for e in m["evenements"]]
        _inserer(sb, "evenements_match", evs)
        bps = [{**{x: b[x] for x in b if x != "joueuse"}, "match_id": mid,
                "joueuse_id": exist.get(b["joueuse"])} for b in m["bepro"]]
        _inserer(sb, "evenements_bepro", bps)
        st["gps"] += _ecrire_gps(sb, m["gps"], {"match_id": mid, "entrainement_id": None}, exist, capteurs)
        st["gps_non_rattaches"] += sum(not exist.get(g["joueuse"]) for g in m["gps"])
        sb.table("matchs").update({"empreinte": emp}).eq("id", mid).execute()
        st["matchs_ecrits"] += 1
        st["actions"] += len(evs)
        st["bepro"] += len(bps)
      except Exception as e:
        erreurs.append(f"match {k} : {_msg(e)}")
    for k, r in en_base.items():
        if k not in prep["matchs"]:
            _supprimer_enfants(sb, "match_id", r["id"])
            sb.table("matchs").delete().eq("id", r["id"]).execute()
            st["matchs_supprimes"] += 1

    # Séances d'entraînement
    en_base = {r["cle"]: r for r in _tout(sb, "entrainements", "id,cle,empreinte") if r.get("cle")}
    for k, e in prep["entrainements"].items():
      try:
        emp = empreinte(e)
        ligne = {**_sans_vide(e["ligne"]), "empreinte": None}
        ancien = en_base.get(k)
        if ancien and ancien.get("empreinte") == emp:
            st["seances_inchangees"] += 1
            continue
        if ancien:
            _supprimer_enfants(sb, "entrainement_id", ancien["id"])
            sb.table("entrainements").update(ligne).eq("id", ancien["id"]).execute()
            eid = ancien["id"]
        else:
            eid = sb.table("entrainements").insert(ligne).execute().data[0]["id"]
        st["gps"] += _ecrire_gps(sb, e["gps"], {"match_id": None, "entrainement_id": eid}, exist, capteurs)
        st["gps_non_rattaches"] += sum(not exist.get(g["joueuse"]) for g in e["gps"])
        sb.table("entrainements").update({"empreinte": emp}).eq("id", eid).execute()
        st["seances_ecrites"] += 1
      except Exception as ex:
        erreurs.append(f"séance {k} : {_msg(ex)}")
    for k, r in en_base.items():
        if k not in prep["entrainements"]:
            _supprimer_enfants(sb, "entrainement_id", r["id"])
            sb.table("entrainements").delete().eq("id", r["id"]).execute()
            st["seances_supprimees"] += 1

    log("Alimentation Supabase : " + ", ".join(f"{k} {v}" for k, v in st.items()))
    if erreurs:
        # Regroupées par message (journal public : jamais le contenu des lignes)
        groupes: Dict[str, List[str]] = {}
        for x in erreurs:
            quoi, msg = x.split(" : ", 1)
            groupes.setdefault(msg, []).append(quoi)
        for msg, quois in groupes.items():
            log(f"Erreur ×{len(quois)} ({', '.join(quois[:3])}{'…' if len(quois) > 3 else ''}) : {msg}")
        raise RuntimeError(f"{len(erreurs)} match(s) / séance(s) non écrits")
    return st


def _sans_vide(ligne: dict) -> dict:
    """Texte vide → NULL (les contraintes de vérification de la base acceptent NULL, pas "")."""
    return {k: (None if isinstance(v, str) and not v.strip() else v) for k, v in ligne.items()}


def _msg(e) -> str:
    """Message d'erreur sans le détail des lignes (« Failing row contains … »)."""
    msg = getattr(e, "message", None)
    if msg:
        return f"{getattr(e, 'code', '') or ''} {msg}".strip()[:200]
    return f"{type(e).__name__} {str(e).split('Failing row')[0].split(chr(39) + 'details')[0][:200]}"
