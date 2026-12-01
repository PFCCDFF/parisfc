# ============================================================
# PARIS FC - DATA CENTER (Streamlit)
# - PFC Matchs (CSV): stats + temps de jeu via segments Duration
# - EDF U19: comparaison vs référentiel EDF (moyenne par poste)
# - Référentiel noms: "Noms Prénoms Paris FC.xlsx"
# - GPS Entraînement: fichiers "GF1 ... .csv" (exports Drive, lecture robuste)
# ============================================================

import os
import io
import re
import csv
import shutil
import threading
import functools
import hmac
from html import escape as _esc
import math
import unicodedata
import warnings
from typing import Any, Dict, List, Optional, Set, Tuple
from collections import Counter
from difflib import get_close_matches, SequenceMatcher
from datetime import datetime, date, timedelta, timezone
import calendar as _calmod

import numpy as np
import pandas as pd
import streamlit as st
import logging
import matplotlib
matplotlib.use("Agg", force=True)  # Backend non-interactif — nécessaire mais PAS suffisant pour la
# sécurité thread : pyplot garde un état global (figure/axes courantes) qui peut se corrompre si
# deux threads Streamlit (sessions concurrentes) appellent plt.subplots()/close() en même temps —
# c'est la cause des crashs SIGSEGV/ABRT ("malloc(): unsorted double linked list corrupted")
# observés en usage concurrent. MPL_LOCK sérialise tout accès à pyplot pour l'empêcher.
import matplotlib.pyplot as plt

from mplsoccer import PyPizza, Radar, grid
import plotly.graph_objects as go
import plotly.express as px
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
from googleapiclient.errors import HttpError
import time
import json

warnings.filterwarnings("ignore")

MPL_LOCK = threading.RLock()  # RLock : certaines fonctions de graphique en appellent d'autres

class _IgnoreBgSyncCtxWarning(logging.Filter):
    """Masque le warning « missing ScriptRunContext » émis par le thread de sync
    Drive en arrière-plan (pfc_bg_sync) : attendu et sans effet, il n'écrit
    jamais dans st.session_state (signal par fichier, cf. _bg_sync)."""
    def filter(self, record):
        return not (threading.current_thread().name == "pfc_bg_sync"
                    and "missing ScriptRunContext" in record.getMessage())

logging.getLogger("streamlit.runtime.scriptrunner_utils.script_run_context").addFilter(_IgnoreBgSyncCtxWarning())


def _mpl_safe(func):
    """Décorateur sérialisant tout accès matplotlib via MPL_LOCK — pyplot garde un état
    global (figure/axes courantes) qui n'est pas thread-safe : deux threads Streamlit
    (sessions concurrentes) appelant plt.subplots()/savefig()/close() en même temps peuvent
    corrompre le tas C (crash SIGSEGV/ABRT, "malloc(): unsorted double linked list
    corrupted"). RLock car certaines fonctions décorées en appellent d'autres."""
    @functools.wraps(func)
    def _wrapped(*args, **kwargs):
        with MPL_LOCK:
            return func(*args, **kwargs)
    return _wrapped

# =========================
# CONFIG
# =========================
DATA_FOLDER = "data"
PASSERELLE_FOLDER = "data/passerelle"
GPS_FOLDER = "data/gps"
PLAYER_SETTINGS_PATH = os.path.join("data", "player_settings.json")

# Cache Parquet — accélère le chargement des nouvelles sessions
PARQUET_PFC_PATH    = os.path.join("data", "_cache_pfc_kpi.parquet")
PARQUET_GPS_PATH    = os.path.join("data", "_cache_gps_raw.parquet")
PARQUET_GPSW_PATH   = os.path.join("data", "_cache_gps_week.parquet")
PARQUET_GPSM_PATH   = os.path.join("data", "_cache_gps_match.parquet")
PARQUET_EDF_PATH    = os.path.join("data", "_cache_edf_kpi.parquet")
PARQUET_META_PATH   = os.path.join("data", "_cache_meta.json")
SYNC_SIGNAL_PATH    = os.path.join("data", "_sync_completed_signal.txt")

# Dossiers Drive
DRIVE_MAIN_FOLDER_ID = "1wXIqggriTHD9NIx8U89XmtlbZqNWniGD"
DRIVE_PASSERELLE_FOLDER_ID = "19_ZU-FsAiNKxCfTw_WKzhTcuPDsGoVhL"
DRIVE_GPS_FOLDER_ID = "1v4Iit4JlEDNACp2QWQVrP89j66zBqMFH"

# Photos joueuses (Drive)
DRIVE_PHOTOS_FOLDER_ID = "1h-BwepZc96K7VpidPiy8FEqNiE10GLdE"
PHOTOS_FOLDER_ID = DRIVE_PHOTOS_FOLDER_ID  # alias rétro-compat
PHOTOS_FOLDER = "data/photos"
PHOTO_MAPPING_PATH = "data/photo_mapping.json"  # mapping manuel persistant : canon → filename
GPS_NAME_MAP_PATH  = "data/gps_name_map.json"   # concordance GPS nom → nom canonique tactique
# Noms saisis dans les capteurs GPS qui ne ressemblent pas au vrai nom (le fuzzy matching ne peut
# pas les rattacher) : nom capteur → nom canonique. Complète data/gps_name_map.json (Paramètres).
ALIAS_NOMS_GPS = {
    "X CHRISTY": "MAALOUF CHRISTY",   # balise saisie « Christy X » (15/10/2026)
}

# Fichiers attendus
PERMISSIONS_FILENAME = "Classeurs permissions streamlit.xlsx"
EDF_JOUEUSES_FILENAME = "EDF_Joueuses.xlsx"
PASSERELLE_FILENAME = "Liste Joueuses Passerelles.xlsx"
DONNEES_JOUEUSES_FILENAME = "Données joueuses.xlsx"  # fiche administrative de tout l'effectif (data/)
FICHES_JOUEUSES_PATH = os.path.join("data", "fiches_joueuses.json")  # fiches modifiées dans Gestion (prioritaires)
EFFECTIF_PATH = os.path.join("data", "effectif.json")  # liste des joueuses qui fait foi (Gestion → Effectif, effectif_utils.py)
TROMBI_PATH = os.path.join("data", "trombi_joueuses.json")      # joueuses de la saison (trombinoscope importé)
TROMBI_PHOTOS_FOLDER = os.path.join("data", "photos_trombi")    # photos extraites du trombinoscope
POSTES_JOUEUSES = ["Gardienne de But", "Défenseure Centrale Droit", "Défenseure Centrale Gauche",
                   "Latérale Droit", "Latérale Gauche", "Milieu Défensif", "Milieu Offensive Droit",
                   "Milieu Offensive Gauche", "Attaquante", "Attaquante Excentrée Droit",
                   "Attaquante Excentrée Gauche"]
LATERALITES = ["Droitière", "Gauchère", "Ambidextre"]
REFERENTIEL_FILENAME = "Noms Prénoms Paris FC.xlsx"
TEMPS_JEU_RESCUE_FILENAME = "SuiviPerformanceJoueuse.xlsx"  # sauvetage temps de jeu (feuille SuiviMatch) quand le CSV tactique n'a pas de ligne d'équipe exploitable
OBJECTIFS_FOLDER = "data/objectifs"

# Colonnes "poste" dans les lignes match (lineups)
POST_COLS = ["ATT", "DCD", "DCG", "DD", "DG", "GB", "MCD", "MCG", "MD", "MDef", "MG"]

BAD_TOKENS = {"CORNER", "COUP-FRANC", "COUP FRANC", "PENALTY", "CARTON", "CARTONS"}
GPS_GF1_PREFIX = "GF1"
GPS_MATCH_FOLDER = "data/gps_match"
TACTICAL_FOLDER = "data"        # Les fichiers tactiques sont dans le dossier data principal
DRIVE_TACTICAL_FOLDER_ID = ""   # À renseigner si dossier Drive dédié
DRIVE_GPS_MATCH_FOLDER_ID = "1jzLW_jR5sMtsP4lOb4mN9mJlthw3pvbu"  # Dossier Drive GPS Match
DRIVE_COMPILATION_GPS_FOLDER_ID = "1YedLpRQTtOdNvWseY8G9mtd46b-CPBNo"  # « Compilation GPS » (à côté de CSV GPS, hors sync)
DRIVE_LOGOS_FOLDER_ID = "1TCKyVOHzKynm6Z1fhKnNUKYDcN7NhMCj"  # Logos clubs adversaires
BEPRO_FOLDER = "data/bepro"     # Exports Bepro « JSON des Raw Event » (.zip) — cf. bepro_utils.py
DRIVE_BEPRO_FOLDER_ID = "1I3KibBBv9VMSlYAvorbB2p0zb5tZsKrW"  # « Data Bepro » : zips déposés par le staff, récupérés par la sync
LOGOS_FOLDER = "data/logos"  # Cache local
EVAL_FILENAME = "Auto-évaluation de votre match (post-match).xlsx"  # Fichier Microsoft Forms export
EVAL_LOCAL_PATH = "data/evaluations.xlsx"  # Cache local
EVAL_COACH_SHEET = "Feuille 1"  # Feuille évaluations entraîneurs dans le même fichier

# =========================
# CACHE PARQUET — accélération chargement inter-sessions
# =========================

def _parquet_cache_is_valid() -> bool:
    """Vérifie si le cache Parquet est valide (fichiers présents et plus récents que les CSV source)."""
    try:
        if not os.path.exists(PARQUET_META_PATH):
            return False
        with open(PARQUET_META_PATH, "r") as f:
            meta = json.load(f)
        # Vérifier que tous les fichiers cache existent
        for p in [PARQUET_PFC_PATH, PARQUET_GPS_PATH, PARQUET_EDF_PATH]:
            if not os.path.exists(p):
                return False
        # Vérifier que la date de génération est postérieure au dernier CSV modifié
        # (on parcourt aussi les sous-dossiers GPS/GPS_MATCH, sinon un nouveau
        # fichier GPS de match n'invalide jamais le cache Parquet)
        cache_ts = meta.get("generated_at", 0)
        if not os.path.exists(DATA_FOLDER):
            return False
        mtimes = []
        for root_dir in (DATA_FOLDER, GPS_FOLDER, GPS_MATCH_FOLDER):
            if not os.path.exists(root_dir):
                continue
            for root, _, files in os.walk(root_dir):
                if os.path.normpath(root).startswith(os.path.normpath(RECRUT_DIR)):
                    continue   # fichiers des joueuses suivies : sans effet sur les données du centre
                for f in files:
                    if f.endswith((".csv", ".xlsx", ".xls")) and not f.startswith("_cache"):
                        mtimes.append(os.path.getmtime(os.path.join(root, f)))
        if os.path.exists(TROMBI_PATH):   # le trombi complète le référentiel des noms
            mtimes.append(os.path.getmtime(TROMBI_PATH))
        latest_src = max(mtimes, default=0)
        return cache_ts >= latest_src
    except Exception:
        return False


def _save_parquet_cache(pfc_kpi, edf_kpi, gps_raw, gps_week, gps_match, name_report):
    """Sauvegarde le cache Parquet sur disque."""
    try:
        os.makedirs(DATA_FOLDER, exist_ok=True)
        for df, path in [
            (pfc_kpi,   PARQUET_PFC_PATH),
            (edf_kpi,   PARQUET_EDF_PATH),
            (gps_raw,   PARQUET_GPS_PATH),
            (gps_week,  PARQUET_GPSW_PATH),
            (gps_match, PARQUET_GPSM_PATH),
        ]:
            if df is not None and not df.empty:
                df.to_parquet(path, index=False)
            elif os.path.exists(path):
                os.remove(path)
        # Sauvegarder name_report séparément (petit, JSON)
        _nr_path = os.path.join(DATA_FOLDER, "_cache_name_report.parquet")
        if name_report is not None and not name_report.empty:
            name_report.to_parquet(_nr_path, index=False)
        meta = {"generated_at": datetime.now().timestamp()}
        with open(PARQUET_META_PATH, "w") as f:
            json.dump(meta, f)
    except Exception as e:
        pass  # Cache optionnel — pas bloquant


def _load_parquet_cache():
    """Charge le cache Parquet depuis le disque. Retourne None si invalide."""
    try:
        def _read(path):
            return pd.read_parquet(path) if os.path.exists(path) else pd.DataFrame()
        pfc_kpi   = _read(PARQUET_PFC_PATH)
        edf_kpi   = _read(PARQUET_EDF_PATH)
        gps_raw   = _read(PARQUET_GPS_PATH)
        gps_week  = _read(PARQUET_GPSW_PATH)
        gps_match = _read(PARQUET_GPSM_PATH)
        _nr_path  = os.path.join(DATA_FOLDER, "_cache_name_report.parquet")
        name_report = _read(_nr_path)
        return pfc_kpi, edf_kpi, gps_raw, gps_week, gps_match, name_report
    except Exception:
        return None


# =========================
# PLAYER SETTINGS (filtre & alias noms — persistant sur disque)
# =========================

def load_player_settings() -> dict:
    """Charge les réglages joueuses depuis le fichier JSON persistant."""
    if os.path.exists(PLAYER_SETTINGS_PATH):
        try:
            with open(PLAYER_SETTINGS_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"hidden": [], "aliases": {}}


def save_player_settings(settings: dict) -> bool:
    """Sauvegarde les réglages joueuses dans le fichier JSON persistant."""
    try:
        os.makedirs(os.path.dirname(PLAYER_SETTINGS_PATH), exist_ok=True)
        with open(PLAYER_SETTINGS_PATH, "w", encoding="utf-8") as f:
            json.dump(settings, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False


def apply_player_settings(player_list: list, settings: dict) -> list:
    """Joueuses de l'Effectif (Gestion → 👥 Effectif) qui ont des données dans `player_list`
    (cf. liste_effectif). `settings` n'est plus utilisé (ancien réglage masquées / alias)."""
    return liste_effectif(player_list)


def joueuses_parties() -> dict:
    """Joueuses parties du club (Gestion → Joueuses) : {nom canonique: date de départ ISO ou ""}."""
    return load_player_settings().get("parties", {}) or {}


def _filtre_parties_actif() -> bool:
    """Les joueuses parties restent visibles quand on consulte une saison passée."""
    sel = st.session_state.get("selected_saison", "Toutes les saisons")
    if not sel or sel == "Toutes les saisons":
        return True
    t = date.today()
    y = t.year if t.month >= 7 else t.year - 1
    return str(sel).replace("/", "")[:4] == f"{y % 100:02d}{(y + 1) % 100:02d}"


def est_partie(nom: str, parties: dict = None) -> bool:
    parties = joueuses_parties() if parties is None else parties
    if not parties or not nom:
        return False
    from gps_compilation import sous_ensemble_flou
    k = nettoyer_nom_joueuse(nom)
    tk = k.split()
    for p in parties:
        kp = nettoyer_nom_joueuse(p)
        if k == kp or (len(tk) >= 2 and (sous_ensemble_flou(tk, kp.split()) or sous_ensemble_flou(kp.split(), tk))):
            return True
    return False


def retirer_parties(noms: list) -> list:
    """Retire des listes de sélection les joueuses parties du club (données conservées)."""
    if not _filtre_parties_actif():
        return list(noms)
    parties = joueuses_parties()
    if not parties:
        return list(noms)
    return [n for n in noms if not est_partie(n, parties)]


def resolve_alias_to_original(name: str, settings: dict) -> str:
    """Retrouve le nom original depuis un alias (pour les requêtes de données)."""
    # Les données portent déjà le nom officiel (canon_joueuse) : plus d'alias à défaire.
    return name


# ── Fiche Bilan : catalogue d'indicateurs + templates nommés persistants ──
FICHE_BILAN_INDICATORS = {
    "Tactique":   ["Rigueur", "Récupération", "Distribution", "Percussion", "Finition", "Créativité"],
    "Technique":  ["Passes réussies", "Dribbles réussis", "Tirs cadrés", "Buts",
                   "Passes déc.", "Passe 1/3", "Passes courtes", "Passes longues"],
    "Défensif":   ["Duels défensifs / match", "Duels gagnés %", "Timing (sans faute %)",
                   "Interceptions / match", "Fautes / match"],
    "Athlétique": ["Endurance (m)", "Intensité (m)", "Sprint (nb)", "Vitesse max (km/h)", "Fréquence (m/min)"],
    "Assiduité":  ["Taux de présence"],
    "Santé":      ["Espace Santé"],
    "Objectifs":  ["Bilan des objectifs"],
}
FICHE_BILAN_ALL_INDICATORS = [i for cat in FICHE_BILAN_INDICATORS.values() for i in cat]
FICHE_TEMPLATES_PATH = os.path.join("data", "fiche_bilan_templates.json")


def load_fiche_templates() -> dict:
    """Charge les templates d'indicateurs (Fiche Bilan) depuis le fichier JSON persistant."""
    if os.path.exists(FICHE_TEMPLATES_PATH):
        try:
            with open(FICHE_TEMPLATES_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def save_fiche_templates(templates: dict) -> bool:
    """Sauvegarde les templates d'indicateurs (Fiche Bilan) dans le fichier JSON persistant."""
    try:
        os.makedirs(os.path.dirname(FICHE_TEMPLATES_PATH), exist_ok=True)
        with open(FICHE_TEMPLATES_PATH, "w", encoding="utf-8") as f:
            json.dump(templates, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False


# ── Rapport de match : catalogue d'indicateurs + templates nommés persistants ──
MATCH_REPORT_INDICATORS = {
    "Statistiques générales": ["Buts", "Passes décisives", "Ballons joués", "Ballons perdus"],
    "Technique":  ["Passes", "Passes par direction", "Passes dernier tiers",
                   "Dribbles", "Tirs", "Interceptions", "Duels au sol", "Duels aériens"],
    "Athlétique": ["Distance totale", "Distance par plage de vitesse", "Accélérations", "Décélérations"],
    "Visuels":    ["Heatmap des touches", "Araignée tactique"],
}
MATCH_REPORT_ALL_INDICATORS = [i for cat in MATCH_REPORT_INDICATORS.values() for i in cat]
MATCH_REPORT_TEMPLATES_PATH = os.path.join("data", "match_report_templates.json")


def load_match_report_templates() -> dict:
    """Charge les templates d'indicateurs (Rapport de match) depuis le fichier JSON persistant."""
    if os.path.exists(MATCH_REPORT_TEMPLATES_PATH):
        try:
            with open(MATCH_REPORT_TEMPLATES_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def save_match_report_templates(templates: dict) -> bool:
    """Sauvegarde les templates d'indicateurs (Rapport de match) dans le fichier JSON persistant."""
    try:
        os.makedirs(os.path.dirname(MATCH_REPORT_TEMPLATES_PATH), exist_ok=True)
        with open(MATCH_REPORT_TEMPLATES_PATH, "w", encoding="utf-8") as f:
            json.dump(templates, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False


# ── Programme talent : liste des joueuses suivies (JSON local, gestion manuelle) ──
PROGRAMME_TALENT_PATH = os.path.join("data", "programme_talent_players.json")


def load_programme_talent_players() -> list:
    """Charge la liste des joueuses du programme talent depuis le fichier JSON persistant."""
    if os.path.exists(PROGRAMME_TALENT_PATH):
        try:
            with open(PROGRAMME_TALENT_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return []


def save_programme_talent_players(players: list) -> bool:
    """Sauvegarde la liste des joueuses du programme talent dans le fichier JSON persistant."""
    try:
        os.makedirs(os.path.dirname(PROGRAMME_TALENT_PATH), exist_ok=True)
        with open(PROGRAMME_TALENT_PATH, "w", encoding="utf-8") as f:
            json.dump(players, f, ensure_ascii=False, indent=2)
        return True
    except Exception:
        return False


@st.cache_resource(show_spinner=False)
def get_supabase_client():
    """Client Supabase (même projet que sync_drive_to_supabase.py, service_role —
    bypass RLS, aucune policy anon/authenticated à écrire côté base).
    Retourne None si les secrets ne sont pas configurés (ex. en local sans
    .streamlit/secrets.toml renseigné) plutôt que de lever une exception."""
    try:
        from supabase import create_client
        url = st.secrets["SUPABASE_URL"]
        key = st.secrets["SUPABASE_SERVICE_KEY"]
        return create_client(url, key)
    except Exception:
        return None


PRESENCE_STATUTS = ["Présente", "Absente", "Sélection", "Réathlé", "Blessée (Kiné)", "Pro", "Repos"]
PRESENCE_STATUTS_SHORT = {
    "Présente": "Présente", "Absente": "Absente", "Sélection": "Sélection",
    "Réathlé": "Réathlé", "Blessée (Kiné)": "Blessée", "Pro": "Pro", "Repos": "Repos",
}
# Statuts comptant comme "présente à l'entraînement" pour le calcul du taux de présence.
PRESENCE_STATUTS_PRESENTE = ("Présente", "Sélection", "Pro")
# Statuts hors calcul du taux de présence (repos prescrit : ni présence ni absence).
PRESENCE_STATUTS_HORS_TAUX = ("Repos",)


PRESENCE_ABSENCES = [st_ for st_ in PRESENCE_STATUTS if st_ != "Présente"]
RPE_TABLE_SQL = "sql/2026-10-15_presence_rpe.sql"


def _presence_select_all(query_builder) -> list:
    """Lecture paginée (plafond PostgREST de 1000 lignes, piège n°7)."""
    rows, debut = [], 0
    while True:
        lot = query_builder.order("date").order("joueuse").range(debut, debut + 999).execute().data or []
        rows += lot
        if len(lot) < 1000:
            return rows
        debut += 1000


@st.cache_data(ttl=60)
def load_presence_dates() -> set:
    """Dates (set d'objets date) ayant au moins une saisie RPE / présence — marque le
    calendrier. Set vide si Supabase n'est pas configuré ou si la table n'existe pas."""
    _sb = get_supabase_client()
    if _sb is None:
        return set()
    try:
        _rows = _presence_select_all(_sb.table("presence_entrainement").select("date,joueuse"))
        return {pd.to_datetime(r["date"]).date() for r in _rows}
    except Exception:
        return set()


def presence_table_disponible() -> Tuple[bool, str]:
    """(True, "") si la table presence_entrainement (avec la colonne rpe) est accessible."""
    _sb = get_supabase_client()
    if _sb is None:
        return False, "Supabase n'est pas configuré pour l'app."
    try:
        _sb.table("presence_entrainement").select("joueuse,rpe").limit(1).execute()
        return True, ""
    except Exception as e:
        return False, str(e)


@st.cache_data(ttl=60)
def load_presence_for_date(date_iso: str) -> dict:
    """{joueuse: {"statut": …, "rpe": int|None}} pour une date (clé ISO 'YYYY-MM-DD')."""
    _sb = get_supabase_client()
    if _sb is None:
        return {}
    try:
        _res = _sb.table("presence_entrainement").select("joueuse,statut,rpe").eq("date", date_iso).execute()
        return {canon_joueuse(r["joueuse"]): {"statut": r["statut"], "rpe": r.get("rpe")} for r in _res.data}
    except Exception:
        return {}


@st.cache_data(ttl=300)
def load_presence_rate(joueuse: str):
    """Taux de présence (%) : (Présente + Sélection + Pro) / total, ou None si aucune
    donnée enregistrée pour cette joueuse."""
    _sb = get_supabase_client()
    if _sb is None or not joueuse:
        return None
    try:
        _rows = _presence_select_all(_sb.table("presence_entrainement").select("date,joueuse,statut")
                                     .in_("joueuse", orthographes_supabase("presence_entrainement", joueuse)))
        _rows = [r for r in _rows if r["statut"] not in PRESENCE_STATUTS_HORS_TAUX]
        if not _rows:
            return None
        _presentes = sum(1 for r in _rows if r["statut"] in PRESENCE_STATUTS_PRESENTE)
        return round(100.0 * _presentes / len(_rows), 1)
    except Exception:
        return None


@st.cache_data(ttl=60)
def load_rpe_joueuse(joueuse: str) -> pd.DataFrame:
    """RPE saisies pour une joueuse (onglet Entraînement → RPE) : colonnes DATE, RPE."""
    _sb = get_supabase_client()
    if _sb is None or not joueuse:
        return pd.DataFrame(columns=["DATE", "RPE"])
    try:
        _rows = _presence_select_all(_sb.table("presence_entrainement").select("date,joueuse,rpe")
                                     .in_("joueuse", orthographes_supabase("presence_entrainement", joueuse))
                                     .not_.is_("rpe", "null"))
    except Exception:
        return pd.DataFrame(columns=["DATE", "RPE"])
    d = pd.DataFrame(_rows)
    if d.empty:
        return pd.DataFrame(columns=["DATE", "RPE"])
    return pd.DataFrame({"DATE": pd.to_datetime(d["date"]).dt.normalize(),
                         "RPE": pd.to_numeric(d["rpe"], errors="coerce")}).dropna()


def save_presence_rpe(date_iso: str, saisies: dict, auteur: str = "") -> Tuple[bool, str]:
    """Enregistre la saisie du jour : {joueuse: RPE (int 1-10) ou motif d'absence (str)}.
    RPE → statut « Présente ». Joueuse remise à « — » → sa ligne du jour est supprimée."""
    _sb = get_supabase_client()
    if _sb is None:
        return False, "Supabase n'est pas configuré pour l'app."
    try:
        _rows, _a_supprimer = [], []
        for _nom, _val in saisies.items():
            if _val is None:
                _a_supprimer.append(_nom)
            elif isinstance(_val, int):
                _rows.append({"joueuse": _nom, "date": date_iso, "statut": "Présente", "rpe": _val,
                              "saisi_par": auteur, "updated_at": datetime.now(timezone.utc).isoformat()})
            else:
                _rows.append({"joueuse": _nom, "date": date_iso, "statut": _val, "rpe": None,
                              "saisi_par": auteur, "updated_at": datetime.now(timezone.utc).isoformat()})
        # Lignes du jour enregistrées sous une autre orthographe de la même joueuse : remplacées
        # (sinon la joueuse compterait deux fois ce jour-là).
        _cibles = {canon_joueuse(n) for n in saisies}
        _noms_saisis = {r["joueuse"] for r in _rows} | set(_a_supprimer)
        _anciens = _sb.table("presence_entrainement").select("joueuse").eq("date", date_iso).execute().data or []
        _a_supprimer += [r["joueuse"] for r in _anciens
                         if r["joueuse"] not in _noms_saisis and canon_joueuse(r["joueuse"]) in _cibles]
        if _rows:
            _sb.table("presence_entrainement").upsert(_rows, on_conflict="joueuse,date").execute()
        if _a_supprimer:
            _sb.table("presence_entrainement").delete().eq("date", date_iso).in_("joueuse", _a_supprimer).execute()
        load_presence_dates.clear()
        load_presence_for_date.clear()
        load_presence_rate.clear()
        load_rpe_joueuse.clear()
        return True, ""
    except Exception as e:
        return False, str(e)


OBJECTIFS_CATEGORIE_LABELS = {
    "incontournable": "🔒 Incontournables",
    "technique_tactique": "🎯 Techniques / tactiques",
    "physique": "💪 Physiques / athlétiques",
}


@st.cache_data(ttl=300)
def load_objectifs_joueuses() -> list:
    """Liste des joueuses ayant un plan de développement (table objectifs_joueuse),
    indépendante du référentiel/roster Présence (incomplets en production)."""
    _sb = get_supabase_client()
    if _sb is None:
        return []
    try:
        _res = _sb.table("objectifs_joueuse").select("joueuse").execute()
        return sorted(set(canon_joueuse(r["joueuse"]) for r in _res.data))
    except Exception:
        return []


@st.cache_data(ttl=300)
def load_objectifs_pour_joueuse(joueuse: str) -> pd.DataFrame:
    """Objectifs d'une joueuse (toutes catégories), triés pour affichage :
    incontournables d'abord, puis techniques/tactiques, puis physiques."""
    _sb = get_supabase_client()
    if _sb is None or not joueuse:
        return pd.DataFrame()
    try:
        _res = _sb.table("objectifs_joueuse").select(
            "id,joueuse,poste,categorie,objectif,statut,statut_label,actif,mois_actifs,ordre"
        ).in_("joueuse", orthographes_supabase("objectifs_joueuse", joueuse)).order("ordre").execute()
        if not _res.data:
            return pd.DataFrame()
        _df = pd.DataFrame(_res.data)
        _cat_order = {"incontournable": 0, "technique_tactique": 1, "physique": 2}
        _df["_cat_ordre"] = _df["categorie"].map(_cat_order).fillna(9)
        return _df.sort_values(["_cat_ordre", "ordre"]).drop(columns="_cat_ordre").reset_index(drop=True)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_pdi_evaluations(joueuse: str, match_date: str) -> pd.DataFrame:
    """Évaluations (joueuse + coach) déjà saisies pour un match donné.
    Colonnes : objectif_id, evaluateur, evaluateur_nom, note."""
    _sb = get_supabase_client()
    if _sb is None or not joueuse or not match_date:
        return pd.DataFrame()
    try:
        _res = _sb.table("objectifs_evaluations").select(
            "objectif_id,evaluateur,evaluateur_nom,note"
        ).in_("joueuse", orthographes_supabase("objectifs_evaluations", joueuse)).eq("match_date", match_date).execute()
        return pd.DataFrame(_res.data) if _res.data else pd.DataFrame()
    except Exception:
        return pd.DataFrame()


def save_objectifs_evaluations(objectif_notes: dict, joueuse: str, match_date: str,
                                match_label: str, evaluateur: str, evaluateur_nom: str) -> bool:
    """Upsert une ligne par (objectif_id, note) pour ce match/évaluateur.
    on_conflict=objectif_id,match_date,evaluateur : une nouvelle saisie coach
    remplace la précédente (vision coach partagée, pas d'historique par coach)."""
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _rows = [
            {
                "joueuse": joueuse, "objectif_id": _oid, "match_date": match_date,
                "match_label": match_label, "evaluateur": evaluateur,
                "evaluateur_nom": evaluateur_nom, "note": _note,
            }
            for _oid, _note in objectif_notes.items()
        ]
        if _rows:
            _sb.table("objectifs_evaluations").upsert(_rows, on_conflict="objectif_id,match_date,evaluateur").execute()
        load_pdi_evaluations.clear()
        load_objectifs_historique.clear()
        return True
    except Exception:
        return False


@st.cache_data(ttl=300)
def load_objectifs_catalogue() -> pd.DataFrame:
    """Tous les indicateurs possibles : union des objectifs de tous les plans (table
    objectifs_joueuse, lecture paginée — piège n°7), dédoublonnés par (catégorie, texte normalisé).
    Colonnes : categorie, cle, objectif (orthographe la plus fréquente), postes (liste)."""
    _sb = get_supabase_client()
    if _sb is None:
        return pd.DataFrame()
    try:
        rows, debut = [], 0
        while True:
            lot = _sb.table("objectifs_joueuse").select("categorie,objectif,poste").order("id") \
                .range(debut, debut + 999).execute().data or []
            rows += lot
            if len(lot) < 1000:
                break
            debut += 1000
    except Exception:
        return pd.DataFrame()
    from collections import Counter, defaultdict
    _txt, _postes = defaultdict(Counter), defaultdict(set)
    for r in rows:
        _o = str(r.get("objectif") or "").strip()
        _c = r.get("categorie") or ""
        if not _o or _c not in OBJECTIFS_CATEGORIE_LABELS:
            continue
        _k = (_c, normalize_str(_o))
        _txt[_k][_o] += 1
        if r.get("poste"):
            _postes[_k].add(str(r["poste"]).strip())
    _out = [{"categorie": c, "cle": k, "objectif": _txt[(c, k)].most_common(1)[0][0],
             "postes": sorted(_postes[(c, k)])} for (c, k) in _txt]
    _df = pd.DataFrame(_out, columns=["categorie", "cle", "objectif", "postes"])
    return _df.sort_values(["categorie", "objectif"]).reset_index(drop=True)


def enregistrer_selection_objectifs(joueuse: str, poste: str, plan_df: pd.DataFrame,
                                    coches: set, catalogue: pd.DataFrame) -> str:
    """Indicateurs affichés pour une joueuse = lignes `actif` de son plan. `coches` : ensemble de
    (categorie, cle normalisée). Une ligne existante change seulement de `actif` ; un indicateur
    absent de son plan y est ajouté (actif). Retourne "" si tout est enregistré, sinon l'erreur."""
    _sb = get_supabase_client()
    if _sb is None:
        return "Base de données indisponible."
    erreurs = []
    deja = set()
    _nom = joueuse
    if plan_df is not None and not plan_df.empty:
        if "joueuse" in plan_df.columns and plan_df["joueuse"].notna().any():
            _nom = str(plan_df["joueuse"].dropna().iloc[0])
        for _, r in plan_df.iterrows():
            _k = (r["categorie"], normalize_str(r["objectif"]))
            voulu = _k in coches and _k not in deja  # doublon dans le plan : une seule ligne active
            if voulu:
                deja.add(_k)
            if bool(r.get("actif")) != voulu:
                try:
                    _sb.table("objectifs_joueuse").update({"actif": voulu}).eq("id", r["id"]).execute()
                except Exception as e:
                    erreurs.append(str(e))
    _ordre = 0
    if plan_df is not None and not plan_df.empty and "ordre" in plan_df.columns:
        _ordre = int(pd.to_numeric(plan_df["ordre"], errors="coerce").fillna(0).max())
    _nouveaux = []
    for _k in sorted(coches - deja):
        _m = catalogue[(catalogue["categorie"] == _k[0]) & (catalogue["cle"] == _k[1])]
        if _m.empty:
            continue
        _ordre += 1
        _nouveaux.append({"joueuse": _nom, "poste": poste or "", "categorie": _k[0],
                          "objectif": _m["objectif"].iloc[0], "actif": True, "ordre": _ordre})
    if _nouveaux:
        try:
            _sb.table("objectifs_joueuse").insert(_nouveaux).execute()
        except Exception as e:
            erreurs.append(str(e))
    for f in (load_objectifs_pour_joueuse, load_objectifs_joueuses, load_objectifs_catalogue,
              _noms_table_supabase):
        try:
            f.clear()
        except Exception:
            pass
    return " ; ".join(erreurs)


@st.cache_data(ttl=60)
def load_objectifs_historique(joueuse: str) -> pd.DataFrame:
    """Toutes les évaluations d'une joueuse (une par date et par évaluateur, conservées pour
    l'évolution). evaluateur = "coach" (staff) ou "joueuse" (auto-évaluation).
    Colonnes : objectif_id, match_date, match_label, evaluateur, evaluateur_nom, note."""
    _sb = get_supabase_client()
    if _sb is None or not joueuse:
        return pd.DataFrame()
    try:
        _res = _sb.table("objectifs_evaluations").select(
            "objectif_id,match_date,match_label,evaluateur,evaluateur_nom,note"
        ).in_("joueuse", orthographes_supabase("objectifs_evaluations", joueuse)) \
            .order("match_date").execute()
        return pd.DataFrame(_res.data) if _res.data else pd.DataFrame()
    except Exception:
        return pd.DataFrame()


def creer_objectif(joueuse: str, poste: str, categorie: str, texte: str,
                   plan_df: pd.DataFrame, catalogue: pd.DataFrame) -> str:
    """Nouvel objectif créé par le staff dans une famille (categorie) : ajouté au plan de la
    joueuse, actif. Il rejoint ainsi la liste de tous les indicateurs (load_objectifs_catalogue),
    proposé pour `poste` ("" = tous les postes). Un objectif identique (même famille, même texte
    normalisé) déjà existant est simplement sélectionné. Retourne "" si ok, sinon l'erreur."""
    texte = " ".join(str(texte or "").split())
    if not texte:
        return "Texte de l'objectif vide."
    _k = (categorie, normalize_str(texte))
    _cles = set()
    if plan_df is not None and not plan_df.empty:
        _cles = {(r["categorie"], normalize_str(r["objectif"])) for _, r in plan_df[plan_df["actif"].fillna(False).astype(bool)].iterrows()}
    if _k in _cles:
        return ""
    if catalogue is not None and not catalogue.empty:
        _m = catalogue[(catalogue["categorie"] == categorie) & (catalogue["cle"] == _k[1])]
        if not _m.empty:  # existe déjà (autre joueuse / ligne inactive) : on le sélectionne
            return enregistrer_selection_objectifs(joueuse, poste, plan_df, _cles | {_k}, catalogue)
    _sb = get_supabase_client()
    if _sb is None:
        return "Base de données indisponible."
    _nom, _ordre = joueuse, 0
    if plan_df is not None and not plan_df.empty:
        if "joueuse" in plan_df.columns and plan_df["joueuse"].notna().any():
            _nom = str(plan_df["joueuse"].dropna().iloc[0])
        if "ordre" in plan_df.columns:
            _ordre = int(pd.to_numeric(plan_df["ordre"], errors="coerce").fillna(0).max())
    try:
        _sb.table("objectifs_joueuse").insert([{
            "joueuse": _nom, "poste": poste or "", "categorie": categorie, "objectif": texte,
            "actif": True, "ordre": _ordre + 1,
        }]).execute()
    except Exception as e:
        return str(e)
    for f in (load_objectifs_pour_joueuse, load_objectifs_joueuses, load_objectifs_catalogue,
              _noms_table_supabase):
        try:
            f.clear()
        except Exception:
            pass
    return ""


def supprimer_evaluation_objectifs(joueuse: str, match_date: str, evaluateur: str = "coach") -> bool:
    """Supprime l'évaluation d'une joueuse à une date (toutes les notes de ce jour) pour un
    évaluateur ("coach" ou "joueuse")."""
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("objectifs_evaluations").delete() \
            .in_("joueuse", orthographes_supabase("objectifs_evaluations", joueuse)) \
            .eq("match_date", match_date).eq("evaluateur", evaluateur).execute()
        load_objectifs_historique.clear()
        load_pdi_evaluations.clear()
        return True
    except Exception:
        return False


MEDICAL_PROFESSIONNELS = ["Médecin", "Kiné", "Ostéopathe", "Psychologue",
                           "Nutritionniste", "Préparateur physique", "Autre"]
MEDICAL_TYPES_SOIN = ["Consultation/bilan", "Soin de kinésithérapie", "Rééducation",
                       "Infiltration/injection", "Imagerie (radio/écho/IRM)",
                       "Suivi psychologique", "Autre"]
MEDICAL_ZONES_CORPS = ["Tête", "Cou", "Épaule", "Bras/Coude", "Poignet/Main", "Dos",
                        "Thorax/Abdomen", "Hanche/Aine", "Cuisse", "Genou",
                        "Mollet/Tibia", "Cheville/Pied"]
# Rdv complémentaire (case sous le commentaire d'une visite) — colonnes rdv_* de
# visites_medicales, cf. sql/2026-11-02_visites_rdv_complementaire.sql.
MEDICAL_SPECIALISTES = ["Médecin du sport", "Chirurgien orthopédiste", "Radiologue (imagerie)",
                        "Rhumatologue", "Podologue", "Cardiologue", "Gynécologue", "Dermatologue",
                        "Dentiste", "Ophtalmologue", "ORL", "Psychologue", "Nutritionniste", "Autre"]
# Ordre fixe — la couleur suit le métier, pas son rang (stable d'une joueuse/fiche à l'autre).
MEDICAL_PROF_COLORS = {
    "Médecin": "#3987e5", "Kiné": "#d95926", "Ostéopathe": "#199e70",
    "Psychologue": "#c98500", "Nutritionniste": "#d55181",
    "Préparateur physique": "#008300", "Autre": "#9085e9",
}


@st.cache_data(ttl=60)
def load_visites_medicales() -> pd.DataFrame:
    """Toutes les visites médicales, triées par date décroissante. Une seule requête —
    le calendrier, le bilan joueuse et le bilan équipe en dérivent tous en pandas plutôt
    que de refaire des requêtes Supabase séparées. DataFrame vide si Supabase n'est pas
    configuré ou si la table n'existe pas encore."""
    _sb = get_supabase_client()
    if _sb is None:
        return pd.DataFrame()
    try:
        _res = _sb.table("visites_medicales").select("*").order("date", desc=True).execute()
        _df = pd.DataFrame(_res.data)
        if not _df.empty:
            _df["date"] = pd.to_datetime(_df["date"])
        return canon_df(_df, "joueuse")
    except Exception:
        return pd.DataFrame()


def _medical_invalidate():
    load_visites_medicales.clear()


def insert_visite_medicale(joueuse: str, date_iso: str, professionnel: str, type_soin: str,
                            partie_corps: str, duree_arret_jours: int, commentaire: str,
                            rdv: dict = None) -> bool:
    """rdv : champs rdv_* renvoyés par medical_rdv_inputs (None = pas de rdv complémentaire :
    les colonnes rdv_* ne sont alors pas envoyées)."""
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("visites_medicales").insert({
            **(rdv or {}),
            "joueuse": joueuse,
            "date": date_iso,
            "professionnel": professionnel,
            "type_soin": type_soin,
            "partie_corps": partie_corps,
            "duree_arret_jours": int(duree_arret_jours or 0),
            "commentaire": (commentaire or "").strip() or None,
        }).execute()
        _medical_invalidate()
        return True
    except Exception:
        return False


# ── Séances de kiné / réathlétisation (table seances_kine, kine_utils) ─────
@st.cache_data(ttl=60)
def load_seances_kine() -> pd.DataFrame:
    """Toutes les séances de kiné (lecture paginée, piège n°7), noms ramenés à l'Effectif."""
    _sb = get_supabase_client()
    if _sb is None:
        return pd.DataFrame()
    try:
        rows, debut = [], 0
        while True:
            lot = _sb.table("seances_kine").select("*").order("id").range(debut, debut + 999).execute().data or []
            rows += lot
            if len(lot) < 1000:
                break
            debut += 1000
    except Exception:
        return pd.DataFrame()
    _df = pd.DataFrame(rows)
    if _df.empty:
        return _df
    _df["date"] = pd.to_datetime(_df["date"])
    return canon_df(_df, "joueuse").sort_values(["date", "id"], ascending=[False, False]).reset_index(drop=True)


def enregistrer_seance_kine(champs: dict, saisi_par: str, seance_id: int = None) -> str:
    """Ajoute (ou modifie si seance_id) une séance. Retourne "" si ok, sinon le message d'erreur."""
    import kine_utils as KU
    _sb = get_supabase_client()
    if _sb is None:
        return "Base de données indisponible."
    _row = dict(champs)
    _row["date"] = pd.Timestamp(_row["date"]).date().isoformat()
    for _k in ("type_seance", "zone", "type_blessure", "disponibilite", "observations", "kine"):
        _row[_k] = (str(_row.get(_k) or "").strip() or None)
    _row["empreinte"] = KU.empreinte(_row)
    try:
        if seance_id is None:
            _row["saisi_par"] = saisi_par or None
            _sb.table("seances_kine").insert([_row]).execute()
        else:
            _sb.table("seances_kine").update(_row).eq("id", int(seance_id)).execute()
    except Exception as e:
        _msg = str(e)
        return ("Une séance identique (même date, joueuse, type, zone, kiné et notes) existe déjà."
                if "duplicate" in _msg.lower() or "23505" in _msg else _msg)
    load_seances_kine.clear()
    return ""


def supprimer_seance_kine(seance_id: int) -> bool:
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("seances_kine").delete().eq("id", int(seance_id)).execute()
        load_seances_kine.clear()
        return True
    except Exception:
        return False


def importer_seances_kine(lignes: list, par_lot: int = 200) -> tuple:
    """Insère les séances du classeur ; celles dont l'empreinte existe déjà sont ignorées
    (upsert ignore_duplicates). Retourne (nb envoyées, message d'erreur ou "")."""
    _sb = get_supabase_client()
    if _sb is None:
        return 0, "Base de données indisponible."
    n = 0
    try:
        for i in range(0, len(lignes), par_lot):
            lot = lignes[i:i + par_lot]
            _sb.table("seances_kine").upsert(lot, on_conflict="empreinte", ignore_duplicates=True).execute()
            n += len(lot)
    except Exception as e:
        load_seances_kine.clear()
        return n, str(e)
    load_seances_kine.clear()
    return n, ""


_KINE_COUL_DISPO = {"Disponible": "#22C55E", "Indisponible": "#EF4444", "À réévaluer": "#F4830A"}


def _kine_carte_html(r) -> str:
    def _v(c):
        x = r.get(c)
        return "" if x is None or (isinstance(x, float) and pd.isna(x)) else str(x).strip()
    _c = _KINE_COUL_DISPO.get(_v("disponibilite"), "#9FB8D8")
    return (
        "<div style='background:rgba(16,46,100,.42);border:1px solid rgba(255,255,255,.14);"
        f"border-left:3px solid {_c};border-radius:8px;padding:9px 13px;margin-bottom:8px;'>"
        "<div style='display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;'>"
        f"<b style='color:#FFF;'>{r['date'].strftime('%d/%m/%Y')} · {_esc(_v('type_seance') or 'Séance')}</b>"
        f"<span style='color:#9FB8D8;font-size:12.5px;'>{_esc(' · '.join(x for x in [_v('zone'), _v('type_blessure'), _v('kine')] if x))}</span></div>"
        + (f"<div style='margin-top:3px;font-size:12.5px;color:{_c};'>Lendemain : {_esc(_v('disponibilite'))}</div>"
           if _v("disponibilite") else "")
        + (f"<div style='margin-top:5px;color:#E6EEF8;font-size:13.5px;white-space:pre-wrap;'>{_esc(_v('observations'))}</div>"
           if _v("observations") else "")
        + "</div>")


def _kine_champs(prefix: str, defauts: dict, kines: list) -> dict:
    """Champs de l'onglet « Saisie Séances » (mêmes listes déroulantes que le classeur)."""
    import kine_utils as KU

    def _idx(liste, v, defaut=0):
        return liste.index(v) if v in liste else defaut
    c1, c2 = st.columns(2)
    type_seance = c1.selectbox("Type de séance", KU.TYPES_SEANCE,
                               index=_idx(KU.TYPES_SEANCE, defauts.get("type_seance")), key=f"{prefix}_type")
    zone = c2.selectbox("Zone / Région", KU.ZONES, index=_idx(KU.ZONES, defauts.get("zone")), key=f"{prefix}_zone")
    c3, c4, c5 = st.columns(3)
    type_blessure = c3.selectbox("Type de blessure", KU.TYPES_BLESSURE,
                                 index=_idx(KU.TYPES_BLESSURE, defauts.get("type_blessure"), 1), key=f"{prefix}_bless")
    disponibilite = c4.selectbox("Disponibilité lendemain", KU.DISPONIBILITES,
                                 index=_idx(KU.DISPONIBILITES, defauts.get("disponibilite")), key=f"{prefix}_dispo")
    kine = c5.selectbox("Kiné", kines, index=_idx(kines, defauts.get("kine")), key=f"{prefix}_kine")
    observations = st.text_area("Observations / notes kiné", value=defauts.get("observations") or "",
                                height=150, key=f"{prefix}_obs")
    return {"type_seance": type_seance, "zone": zone, "type_blessure": type_blessure,
            "disponibilite": disponibilite, "kine": kine, "observations": observations}


# ── Projection : effectif prévisionnel (table projection_effectif, projection_utils.py) ──
@st.cache_data(ttl=60)
def load_projection_effectif() -> pd.DataFrame:
    """Toutes les lignes de projection (lecture paginée, piège n°7)."""
    _sb = get_supabase_client()
    if _sb is None:
        return pd.DataFrame()
    try:
        rows, debut = [], 0
        while True:
            lot = (_sb.table("projection_effectif").select("*").order("id")
                   .range(debut, debut + 999).execute().data or [])
            rows += lot
            if len(lot) < 1000:
                break
            debut += 1000
    except Exception:
        return pd.DataFrame()
    return pd.DataFrame(rows)


def enregistrer_projection(lignes: list) -> str:
    """Upsert (saison, joueuse). Retourne "" si ok, sinon le message d'erreur."""
    _sb = get_supabase_client()
    if _sb is None:
        return "Base de données indisponible."
    if not lignes:
        return ""
    try:
        _now = pd.Timestamp.now(tz="UTC").isoformat()
        _sb.table("projection_effectif").upsert([{**l, "updated_at": _now} for l in lignes],
                                               on_conflict="saison,joueuse").execute()
    except Exception as e:
        return str(e)
    finally:
        load_projection_effectif.clear()
    return ""


def supprimer_projection(saison: str, joueuse: str) -> bool:
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("projection_effectif").delete().eq("saison", str(saison)).eq("joueuse", joueuse).execute()
        load_projection_effectif.clear()
        return True
    except Exception:
        return False


def render_projection(user_profile: str) -> None:
    """Projection → effectif prévisionnel de la saison prochaine : statut projeté de chaque
    joueuse de l'Effectif, recrues ciblées / signées, synthèse par ligne."""
    import projection_utils as PU
    st.header("🔭 Projection")
    if get_supabase_client() is None:
        st.warning("Connexion Supabase non configurée (SUPABASE_URL / SUPABASE_SERVICE_KEY manquants dans les secrets).")
        return
    _a0 = PU.saison_courante()
    _codes = [PU.code_saison(_a0 + 1), PU.code_saison(_a0 + 2)]
    _code = st.selectbox("Saison projetée", _codes, format_func=PU.libelle_saison, key="proj_saison")
    _lib = PU.libelle_saison(_code)

    _enr = load_projection_effectif()
    if _enr.empty and get_supabase_client() is not None:
        try:
            get_supabase_client().table("projection_effectif").select("id").limit(1).execute()
        except Exception:
            st.error("La table `projection_effectif` n'existe pas encore dans Supabase : "
                     "lancer `sql/2026-11-26_projection_effectif.sql` dans le SQL Editor.")
            return
    _effectif = liste_effectif()
    _fiches = {n: get_player_demographics(n) for n in _effectif}
    df = PU.tableau_projection(_effectif, _fiches, _enr, _code)

    _tab_gestion, _tab_visu = st.tabs(["🗂️ Gestion", "⚽ Visualisation"])
    with _tab_visu:
        render_projection_terrain(df, _lib)
    with _tab_gestion:
        # ── Synthèse ──────────────────────────────────────────────────────────
        _syn = PU.synthese(df)
        m1, m2, m3 = st.columns(3)
        m1.metric(f"Effectif {_lib} (présentes)", _syn["presentes"], help="Statut « Reste » ou « Recrue signée »")
        m2.metric("Pistes / à trancher", _syn["pistes"], help="« À définir », « Incertaine », « Recrue ciblée »")
        m3.metric("Sortantes", _syn["sortantes"], help="« Monte en Seniors », « Prêt », « Départ »")
        for _al in PU.alertes(df):
            st.warning(_al)

        _cols = st.columns(len(PU.LIGNES))
        for _col, _ligne in zip(_cols, PU.LIGNES):
            with _col:
                _c = _syn["par_ligne"][_ligne]
                st.markdown(f"**{_ligne}** · {_c['presentes']} présente(s)"
                            + (f" · {_c['pistes']} piste(s)" if _c["pistes"] else ""))
                _d = df[df["ligne"] == _ligne].copy()
                _d["_o"] = _d["statut"].map(lambda x: 0 if x in PU.PRESENTES else 1 if x in PU.PISTES else 2)
                _cartes = []
                for r in _d.sort_values(["_o", "joueuse"]).itertuples():
                    _coul = PU.COULEURS_STATUT.get(r.statut, "#8A9BB8")
                    _barre = "opacity:0.55;" if r.statut in PU.SORTANTES else ""
                    _cat = f"{r.categorie}" + (f" · {r.annee_u19}" if r.annee_u19 else "") if r.categorie else "âge ?"
                    _cartes.append(
                        f"<div style='border-left:4px solid {_coul};background:rgba(12,40,92,0.55);border-radius:8px;"
                        f"padding:6px 10px;margin-bottom:6px;{_barre}'>"
                        f"<div style='font-weight:700;font-size:13px'>{_esc(r.joueuse)}</div>"
                        f"<div style='font-size:11.5px;color:#9FB3D1'>{_esc(r.poste or '—')} · {_esc(_cat)}</div>"
                        f"<div style='font-size:11.5px;color:{_coul};font-weight:600'>{_esc(r.statut)}</div></div>")
                st.markdown("".join(_cartes) or "<div style='color:#9FB3D1;font-size:12px'>Aucune joueuse</div>",
                            unsafe_allow_html=True)
        _sans = df[df["ligne"] == ""]
        if not _sans.empty:
            st.caption("Sans poste renseigné : " + ", ".join(_sans["joueuse"]))

        # ── Saisie ────────────────────────────────────────────────────────────
        st.markdown(f"#### Statut projeté pour {_lib}")
        st.caption("Modifier le statut, le poste, le niveau ou le commentaire puis enregistrer. Les joueuses de "
                   "l'Effectif sont listées automatiquement ; les recrues s'ajoutent en dessous. Le niveau place "
                   "la joueuse sur le terrain de l'onglet Visualisation.")
        _ed_src = df[["joueuse", "recrue", "naissance", "categorie", "poste", "statut", "niveau",
                      "commentaire"]].copy()
        _ed_src["supprimer"] = False
        _ed = st.data_editor(
            _ed_src, hide_index=True, width="stretch", key=f"proj_editor_{_code}",
            disabled=["joueuse", "recrue", "naissance", "categorie"],
            column_config={
                "joueuse": st.column_config.TextColumn("Joueuse"),
                "recrue": st.column_config.CheckboxColumn("Recrue", width="small"),
                "naissance": st.column_config.NumberColumn("Née en", format="%d", width="small"),
                "categorie": st.column_config.TextColumn(f"Catégorie {_lib}", width="small"),
                "poste": st.column_config.SelectboxColumn("Poste", options=POSTES_JOUEUSES),
                "statut": st.column_config.SelectboxColumn("Statut projeté", options=PU.STATUTS, required=True),
                "niveau": st.column_config.SelectboxColumn(
                    "Niveau", options=PU.NIVEAUX, width="small",
                    help="Place la joueuse sur le terrain de l'onglet Visualisation (vide = pas sur le terrain)"),
                "commentaire": st.column_config.TextColumn("Commentaire", width="large"),
                "supprimer": st.column_config.CheckboxColumn("🗑️", help="Retirer une recrue de la projection",
                                                             width="small"),
            },
        )
        if st.button("💾 Enregistrer la projection", type="primary", key="proj_save"):
            _a_suppr = _ed[_ed["supprimer"] & _ed["recrue"]]
            _ok = all(supprimer_projection(_code, n) for n in _a_suppr["joueuse"])
            _err = enregistrer_projection(PU.lignes_supabase(_ed[~(_ed["supprimer"] & _ed["recrue"])],
                                                             _code, str(user_profile)))
            if _err or not _ok:
                st.error(f"Enregistrement incomplet : {_err or 'suppression impossible'}")
            else:
                st.success("Projection enregistrée.")
                st.rerun()

        with st.expander("➕ Ajouter une recrue"):
            with st.form("proj_recrue_form", clear_on_submit=True):
                c1, c2 = st.columns(2)
                _nom = c1.text_input("Nom Prénom")
                _nais = c2.number_input("Année de naissance", min_value=1990, max_value=2020,
                                        value=PU.annee_debut(_code) - 17, step=1)
                c3, c4, c5 = st.columns(3)
                _poste = c3.selectbox("Poste", POSTES_JOUEUSES)
                _stat = c4.selectbox("Statut", PU.STATUTS_RECRUE)
                _niv = c5.selectbox("Niveau", [""] + PU.NIVEAUX, format_func=lambda x: x or "—")
                _com = st.text_input("Commentaire (club actuel, contact…)")
                if st.form_submit_button("Ajouter"):
                    _nom = " ".join(_nom.split())
                    if not _nom:
                        st.error("Indiquer le nom de la recrue.")
                    elif _nom in set(df["joueuse"]):
                        st.error(f"{_nom} est déjà dans la projection {_lib}.")
                    else:
                        _err = enregistrer_projection(PU.lignes_supabase(pd.DataFrame([{
                            "joueuse": _nom, "recrue": True, "naissance": int(_nais), "poste": _poste,
                            "statut": _stat, "niveau": _niv, "commentaire": _com}]), _code, str(user_profile)))
                        if _err:
                            st.error(_err)
                        else:
                            st.success(f"{_nom} ajoutée.")
                            st.rerun()


def render_projection_terrain(df: pd.DataFrame, lib_saison: str) -> None:
    """Projection → Visualisation : terrain 4-3-3 pointe basse en paysage (attaque vers la
    droite), 5 vignettes par poste. Une joueuse y figure dès qu'un niveau lui est attribué
    dans l'onglet Gestion (sortantes exclues) ; vignette d'autant plus foncée que la joueuse
    est âgée. Rendu dans un composant HTML (iframe) avec deux boutons : plein écran
    (requestFullscreen) et export PNG (html2canvas, ~1920 px de large)."""
    import streamlit.components.v1 as components
    import projection_utils as PU
    compo = PU.composition(df)
    _annees = [r["naissance"] for js in compo.values() for r in js if r["naissance"] is not None
               and not pd.isna(r["naissance"])]
    _vieille, _jeune = (int(min(_annees)), int(max(_annees))) if _annees else (0, 0)
    _blocs = []
    for poste, (libelle, gauche, haut) in PU.TERRAIN_433.items():
        js = compo.get(poste, [])
        _vig = []
        for i in range(PU.VIGNETTES_PAR_POSTE):
            if i < len(js):
                r = js[i]
                _a = None if r["naissance"] is None or pd.isna(r["naissance"]) else int(r["naissance"])
                fond, txt = PU.teinte(_a, _vieille, _jeune)
                _piste = " piste" if r["statut"] in PU.PISTES else ""
                _vig.append(
                    f"<div class='vig{_piste}' style='background:{fond};color:{txt}' "
                    f"title='{_esc(r['joueuse'])} · {_esc(r['statut'])}'>"
                    f"<span class='nom'>{_esc(r['joueuse'])}</span>"
                    f"<span class='an'>{_a or '?'} · N{r['niveau'][-1]}</span></div>")
            else:
                _vig.append("<div class='vig vide'></div>")
        _plus = (f"<div class='plus'>+{len(js) - PU.VIGNETTES_PAR_POSTE} autre(s)</div>"
                 if len(js) > PU.VIGNETTES_PAR_POSTE else "")
        _blocs.append(f"<div class='poste' style='left:{gauche}%;top:{haut}%'>"
                      f"<div class='lib'>{_esc(libelle)}</div>{''.join(_vig)}{_plus}</div>")
    _ages = (f"<span>Plus jeune ({_jeune})</span><span class='grad'></span><span>Plus âgée ({_vieille})</span>"
             if _annees else "<span>Plus jeune</span><span class='grad'></span><span>Plus âgée</span>")
    _titre = f"Projection {lib_saison} · 4-3-3"
    _fichier = f"projection_{lib_saison.replace('-', '_')}.png"
    _html = f"""<!doctype html><html><head><meta charset="utf-8">
<script src="https://cdnjs.cloudflare.com/ajax/libs/html2canvas/1.4.1/html2canvas.min.js"></script>
<style>
* {{ box-sizing: border-box; }}
body {{ margin: 0; background: transparent; font-family: Inter, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; }}
.barre {{ display: flex; gap: 8px; justify-content: flex-end; margin: 0 0 8px; }}
.barre button {{ border-radius: 999px; padding: 6px 14px; border: 1px solid rgba(31,168,224,.6); background: transparent;
  color: #1FA8E0; font: 700 12px Inter, sans-serif; letter-spacing: .06em; text-transform: uppercase; cursor: pointer; }}
.barre button:hover {{ background: #1FA8E0; color: #061A40; }}
#scene {{ background: #061A40; padding: 14px 16px 12px; border-radius: 14px; max-width: 1120px; margin: 0 auto; }}
#scene:fullscreen {{ max-width: none; }}
#scene:fullscreen {{ display: flex; flex-direction: column; justify-content: center; align-items: center;
  border-radius: 0; padding: 1.5vh 2vw; }}
#scene:fullscreen .cadre {{ width: min(96vw, calc((100vh - 9vh) * 1.5)); }}
.titre {{ color: #FFFFFF; font: 800 1.5cqw Inter, sans-serif; letter-spacing: .03em; margin-bottom: .8cqw; }}
.cadre {{ width: 100%; container-type: inline-size; }}
.terrain {{ position: relative; width: 100%; aspect-ratio: 3 / 2; border-radius: 1cqw; overflow: hidden;
  background: #2E7D46; border: .2cqw solid rgba(255,255,255,.75); }}
.bande {{ position: absolute; top: 0; bottom: 0; width: 10%; background: #28703F; }}
.ligne {{ position: absolute; border: .17cqw solid rgba(255,255,255,.55); }}
.poste {{ position: absolute; transform: translateX(-50%); width: 17.4%; z-index: 2; }}
.lib {{ text-align: center; font-size: .82cqw; font-weight: 800; letter-spacing: .08em; text-transform: uppercase;
  color: #FFFFFF; text-shadow: 0 .08cqw .25cqw rgba(0,0,0,.6); margin-bottom: .3cqw; }}
.vig {{ display: flex; justify-content: space-between; align-items: center; gap: .4cqw; height: 2.05cqw;
  padding: 0 .45cqw; margin-bottom: .3cqw; border-radius: .45cqw; font-size: .8cqw; border: .13cqw solid transparent;
  box-shadow: 0 .08cqw .3cqw rgba(0,0,0,.35); overflow: hidden; }}
.nom {{ font-weight: 700; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.an {{ font-size: .72cqw; font-weight: 600; opacity: .9; white-space: nowrap; }}
.piste {{ border: .13cqw dashed rgba(255,255,255,.95); }}
.vide {{ background: rgba(255,255,255,.10); border: .08cqw dashed rgba(255,255,255,.45); box-shadow: none; }}
.plus {{ text-align: center; font-size: .78cqw; color: #FFFFFF; font-weight: 700; }}
.leg {{ display: flex; flex-wrap: wrap; align-items: center; gap: .8cqw; justify-content: center; margin-top: .8cqw;
  font-size: .9cqw; color: #9FB3D1; }}
.grad {{ width: 12cqw; height: .9cqw; border-radius: .45cqw; background: linear-gradient(90deg, #C6E9FA, #08204E); }}
.sep {{ opacity: .5; }}
</style></head><body>
<div class="barre"><button onclick="pleinEcran()">⛶ Plein écran</button>
<button onclick="exporter()">📥 Télécharger l'image</button></div>
<div id="scene"><div class="cadre">
<div class="titre">{_esc(_titre)}</div>
<div class="terrain">
  {"".join(f'<div class="bande" style="left:{i * 20 + 10}%"></div>' for i in range(5))}
  <div class="ligne" style="top:-1%;bottom:-1%;left:50%;width:0;border-width:0 0 0 .17cqw"></div>
  <div class="ligne" style="left:50%;top:50%;height:22%;aspect-ratio:1;transform:translate(-50%,-50%);border-radius:50%"></div>
  <div class="ligne" style="left:-1%;top:22%;bottom:22%;width:15%;border-left:none"></div>
  <div class="ligne" style="right:-1%;top:22%;bottom:22%;width:15%;border-right:none"></div>
  {''.join(_blocs)}
</div>
<div class="leg">{_ages}<span class="sep">|</span><span>Bordure en pointillés = piste (à définir, incertaine, recrue ciblée)</span>
<span class="sep">|</span><span>N1 / N2 / N3 = niveau</span></div>
</div></div>
<script>
function pleinEcran() {{
  const el = document.getElementById("scene");
  if (document.fullscreenElement) {{ document.exitFullscreen(); }}
  else if (el.requestFullscreen) {{ el.requestFullscreen(); }}
}}
function exporter() {{
  const el = document.getElementById("scene");
  if (typeof html2canvas === "undefined") {{ alert("Export indisponible (bibliothèque non chargée)."); return; }}
  html2canvas(el, {{ scale: Math.max(2, 1920 / el.offsetWidth), backgroundColor: "#061A40", useCORS: true }})
    .then(c => {{ const a = document.createElement("a"); a.download = {json.dumps(_fichier)};
                 a.href = c.toDataURL("image/png"); a.click(); }});
}}
function hauteur() {{
  const h = document.documentElement.scrollHeight;
  window.parent.postMessage({{ isStreamlitMessage: true, type: "streamlit:setFrameHeight", height: h }}, "*");
}}
window.addEventListener("load", hauteur); window.addEventListener("resize", hauteur);
</script></body></html>"""
    components.html(_html, height=905, scrolling=False)
    _n = sum(len(v) for v in compo.values())
    if not _n:
        st.info(f"Terrain vide : attribuer un niveau (1, 2 ou 3) aux joueuses dans l'onglet Gestion pour "
                f"les placer sur le terrain {lib_saison}.")
    else:
        st.caption(f"{_n} joueuse(s) placée(s) · triées par niveau puis de la plus âgée à la plus jeune · "
                   "les sortantes (Monte en Seniors, Prêt, Départ) ne sont pas affichées.")


def render_kine_import(df_kine: pd.DataFrame, user_profile: str) -> None:
    """Import du classeur de suivi kiné (onglet « Saisie Séances ») dans seances_kine ; séances
    déjà présentes (même empreinte) ignorées : réimport sans doublon."""
    import kine_utils as KU
    st.caption("Classeur de suivi kiné (ex. « Suivi kiné 26-27 U19N.xlsx ») : les séances de l'onglet "
               "« Saisie Séances » sont ajoutées à la base. Les séances déjà présentes (même date, joueuse, "
               "type, zone, kiné et notes) sont ignorées : le classeur peut être réimporté sans doublon.")
    _n_up = st.session_state.get("_kine_import_n", 0)
    _up = st.file_uploader("Classeur Excel", type=["xlsx"], key=f"kine_import_{_n_up}")
    if st.session_state.get("_kine_import_msg"):
        st.success(st.session_state.pop("_kine_import_msg"))
    if _up is None:
        return
    try:
        _ok, _rej = KU.lire_classeur(_up.getvalue())
    except Exception as e:
        st.error(f"Lecture impossible : {e}")
        return
    _deja = set(df_kine["empreinte"].dropna()) if not df_kine.empty and "empreinte" in df_kine.columns else set()
    _nouv = _ok[~_ok["empreinte"].isin(_deja)]
    _a, _b, _c, _e = st.columns(4)
    _a.metric("Séances lues", len(_ok) + len(_rej))
    _b.metric("Déjà en base", len(_ok) - len(_nouv))
    _c.metric("À importer", len(_nouv))
    _e.metric("Ignorées", len(_rej))
    if not _rej.empty:
        st.warning("Lignes ignorées (à compléter dans le classeur) :")
        st.dataframe(_rej[["ligne_excel", "date", "joueuse", "type_seance", "motif"]].rename(columns={
            "ligne_excel": "Ligne Excel", "date": "Date", "joueuse": "Joueuse", "type_seance": "Type",
            "motif": "Motif"}), hide_index=True, width="stretch",
            column_config={"Date": st.column_config.DateColumn(format="DD/MM/YYYY")})
    _eff = set(liste_effectif())
    _inconnues = sorted({n for n in _nouv["joueuse"] if canon_joueuse(n) not in _eff})
    if _inconnues:
        st.info("Noms non reconnus dans l'Effectif (importés tels quels, à rattacher dans "
                "Gestion → 👥 Effectif → « Noms à rattacher ») : " + ", ".join(_inconnues))
    if _nouv.empty:
        return
    with st.expander(f"Aperçu des {len(_nouv)} séances à importer"):
        st.dataframe(_nouv[["date", "joueuse", "type_seance", "zone", "disponibilite", "kine"]],
                     hide_index=True, width="stretch",
                     column_config={"date": st.column_config.DateColumn("Date", format="DD/MM/YYYY")})
    if st.button(f"📥 Importer {len(_nouv)} séance(s)", type="primary", key="kine_import_go"):
        _n, _err = importer_seances_kine(KU.lignes_supabase(_nouv, user_profile))
        if _err:
            st.error(f"Import interrompu après {_n} séance(s) : {_err}")
        else:
            st.session_state["_kine_import_n"] = _n_up + 1
            st.session_state["_kine_import_msg"] = f"{_n} séance(s) importée(s)."
            st.rerun()


def render_kine_joueuse(dj: pd.DataFrame, cle: str) -> None:
    """Bilan médical d'une joueuse : séances de kiné cumulées (indicateurs, séances par semaine,
    historique des notes filtrable par zone)."""
    import kine_utils as KU
    _res = KU.resume_joueuse(dj)
    _m1, _m2, _m3 = st.columns(3)
    _m1.metric("Dont rééducation", _res["n_reeduc"])
    _m2.metric("Première séance", f"{_res['premiere']:%d/%m/%Y}" if _res["premiere"] else "—")
    _m3.metric("Dernière séance", f"{_res['derniere']:%d/%m/%Y}" if _res["derniere"] else "—")
    if _res["zones"]:
        st.caption("Zones : " + " · ".join(f"{z} ({n})" for z, n in _res["zones"])
                   + "  —  Types : " + " · ".join(f"{t} ({n})" for t, n in _res["types"]))
    _sem = KU.seances_par_semaine(dj)
    if not _sem.empty:
        _fig = px.bar(_sem, x="semaine", y="n", color="type_seance",
                      labels={"semaine": "Semaine", "n": "Séances", "type_seance": "Type"})
        _fig.update_layout(height=280, margin=dict(l=10, r=10, t=10, b=10), barmode="stack",
                           paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                           font=dict(color="#C8D8E8"), legend=dict(orientation="h", y=-0.25),
                           xaxis=dict(tickformat="%d/%m", gridcolor="#1A3A6A"),
                           yaxis=dict(dtick=1, gridcolor="#1A3A6A"))
        st.plotly_chart(_fig, width="stretch", config={"displayModeBar": False}, key=f"kine_sem_{cle}")
    _zf = st.multiselect("Filtrer par zone", [z for z, _ in _res["zones"]], key=f"kine_zone_f_{cle}")
    _aff = dj[dj["zone"].isin(_zf)] if _zf else dj
    with st.expander(f"Historique des séances kiné · {len(_aff)} (la plus récente en premier)"):
        st.markdown("".join(_kine_carte_html(r) for _, r in _aff.iterrows()), unsafe_allow_html=True)


def medical_rdv_inputs(key_prefix: str, ligne=None):
    """Case « Rdv complémentaire » + champs du rendez-vous (spécialiste, médecin, adresse, date).
    ligne : visite existante (édition) pour préremplir. Retourne (champs, erreur) :
    champs = dict des colonnes rdv_* à enregistrer, ou None si rien à écrire (case décochée
    sur une visite qui n'avait pas de rdv : les colonnes rdv_* ne sont pas envoyées) ;
    erreur = message à afficher si la saisie est incomplète, sinon None."""
    def _val(col):
        if ligne is None:
            return None
        _v = ligne.get(col)
        return None if _v is None or (isinstance(_v, float) and pd.isna(_v)) else _v

    _avait_rdv = bool(_val("rdv_complementaire"))
    _coche = st.checkbox("Rdv complémentaire", value=_avait_rdv, key=f"{key_prefix}_rdv")
    if not _coche:
        if _avait_rdv:
            return {"rdv_complementaire": False, "rdv_specialiste": None, "rdv_medecin": None,
                    "rdv_adresse": None, "rdv_date": None}, None
        return None, None

    _spe_init = _val("rdv_specialiste") or ""
    _spe_connu = _spe_init in MEDICAL_SPECIALISTES
    _r1, _r2 = st.columns(2)
    _spe = _r1.selectbox(
        "Type de spécialiste", MEDICAL_SPECIALISTES,
        index=MEDICAL_SPECIALISTES.index(_spe_init) if _spe_connu else (
            MEDICAL_SPECIALISTES.index("Autre") if _spe_init else 0),
        key=f"{key_prefix}_rdv_spe",
    )
    if _spe == "Autre":
        _spe = st.text_input("Préciser le spécialiste", value="" if _spe_connu else _spe_init,
                             key=f"{key_prefix}_rdv_spe_libre")
    _medecin = _r2.text_input("Nom du médecin (facultatif)", value=_val("rdv_medecin") or "",
                              key=f"{key_prefix}_rdv_medecin")
    _adresse = st.text_input("Adresse (facultatif)", value=_val("rdv_adresse") or "",
                             key=f"{key_prefix}_rdv_adresse")
    _date_init = _val("rdv_date")
    _rdv_date = st.date_input("Date du rdv", value=pd.to_datetime(_date_init).date() if _date_init else None,
                              format="DD/MM/YYYY", key=f"{key_prefix}_rdv_date")

    _spe = str(_spe or "").strip()
    if not _spe or _spe == "Autre":
        return None, "Précise le type de spécialiste du rdv complémentaire."
    return {
        "rdv_complementaire": True,
        "rdv_specialiste": _spe,
        "rdv_medecin": _medecin.strip() or None,
        "rdv_adresse": _adresse.strip() or None,
        "rdv_date": _rdv_date.isoformat() if _rdv_date else None,
    }, None


_MED_RDV_ERREUR = ("Échec de l'enregistrement. Si « Rdv complémentaire » est coché, vérifie que le "
                   "script sql/2026-11-02_visites_rdv_complementaire.sql a été appliqué dans Supabase.")


def update_visite_medicale(visite_id: int, **fields) -> bool:
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("visites_medicales").update(fields).eq("id", visite_id).execute()
        _medical_invalidate()
        return True
    except Exception:
        return False


def delete_visite_medicale(visite_id: int) -> bool:
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("visites_medicales").delete().eq("id", visite_id).execute()
        _medical_invalidate()
        return True
    except Exception:
        return False


def medical_visit_dates(df: pd.DataFrame) -> set:
    """Dates (set d'objets date) ayant au moins une visite — pour marquer le calendrier."""
    if df is None or df.empty:
        return set()
    return {d.date() for d in df["date"]}


def medical_visits_for_date(df: pd.DataFrame, d) -> pd.DataFrame:
    """Visites d'une date donnée (objet date), triées par joueuse."""
    if df is None or df.empty:
        return pd.DataFrame()
    _out = df[df["date"].dt.date == d]
    return _out.sort_values("joueuse") if not _out.empty else _out


def medical_player_summary(df: pd.DataFrame, joueuse: str) -> dict:
    """{'nb_visites', 'jours_arret', 'zones': Counter, 'prof_counts': Counter} pour une joueuse."""
    _empty = {"nb_visites": 0, "jours_arret": 0, "zones": Counter(), "prof_counts": Counter()}
    if df is None or df.empty or not joueuse:
        return _empty
    _dfp = df[df["joueuse"] == joueuse]
    if _dfp.empty:
        return _empty
    return {
        "nb_visites": int(len(_dfp)),
        "jours_arret": int(pd.to_numeric(_dfp["duree_arret_jours"], errors="coerce").fillna(0).sum()),
        "zones": Counter(_dfp["partie_corps"].dropna().tolist()),
        "prof_counts": Counter(_dfp["professionnel"].dropna().tolist()),
    }


def medical_team_summary(df: pd.DataFrame) -> pd.DataFrame:
    """Une ligne par joueuse : Joueuse / Nb visites / Jours d'arrêt total, triée par Nb visites desc."""
    if df is None or df.empty:
        return pd.DataFrame(columns=["Joueuse", "Nb visites", "Jours d'arrêt"])
    _g = df.groupby("joueuse").agg(
        **{"Nb visites": ("id", "count"),
           "Jours d'arrêt": ("duree_arret_jours", lambda s: int(pd.to_numeric(s, errors="coerce").fillna(0).sum()))}
    ).reset_index().rename(columns={"joueuse": "Joueuse"})
    return _g.sort_values("Nb visites", ascending=False).reset_index(drop=True)


MEDICAL_BODY_IMAGE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "schema_blessures_feminin.png")
# Repères des zones sur le schéma (pixels de l'image d'origine 1760 × 1720, origine en haut à
# gauche). Vue de face à gauche (droite de la joueuse à gauche), vue de dos à droite. Les zones
# n'ont pas de côté en base : les zones paires sont marquées des deux côtés avec le même total.
MEDICAL_BODY_IMAGE_SIZE = (1760, 1720)
MEDICAL_BODY_ZONE_POINTS = {
    "Tête":           [(440, 165)],
    "Cou":            [(440, 290)],
    "Épaule":         [(300, 395), (580, 395)],
    "Bras/Coude":     [(235, 650), (645, 650)],
    "Poignet/Main":   [(165, 905), (715, 905)],
    "Thorax/Abdomen": [(440, 560)],
    "Hanche/Aine":    [(440, 815)],
    "Cuisse":         [(375, 1010), (505, 1010)],
    "Genou":          [(382, 1215), (498, 1215)],
    "Mollet/Tibia":   [(1255, 1370), (1385, 1370)],
    "Cheville/Pied":  [(385, 1560), (495, 1560)],
    "Dos":            [(1320, 600)],
}


@functools.lru_cache(maxsize=1)
def _medical_body_image_uri() -> str:
    """Schéma corporel réduit de moitié (envoyé au navigateur à chaque affichage du bilan)."""
    try:
        from PIL import Image as _PILImage
        import base64 as _b64b, io as _iob
        _im = _PILImage.open(MEDICAL_BODY_IMAGE_PATH).convert("RGB")
        _im = _im.resize((_im.width // 2, _im.height // 2))
        _buf = _iob.BytesIO()
        _im.save(_buf, format="JPEG", quality=85)
        return "data:image/jpeg;base64," + _b64b.b64encode(_buf.getvalue()).decode()
    except Exception:
        return ""


def medical_body_figure(zone_counts: dict) -> "go.Figure":
    """Schéma corporel interactif (Plotly) : mêmes pastilles que render_medical_heatmap_png,
    cliquables — chaque point porte sa zone en customdata (sélection → détail des visites).
    None si aucune zone connue."""
    _counts = {z: c for z, c in zone_counts.items() if c and z in MEDICAL_BODY_ZONE_POINTS}
    if not _counts:
        return None
    _w, _h = MEDICAL_BODY_IMAGE_SIZE
    _max = max(_counts.values())
    _lo, _hi = (253, 186, 116), (220, 38, 38)

    def _col(c):
        _t = c / _max if _max > 1 else 1.0
        return "#" + "".join(f"{int(a + (b - a) * _t):02x}" for a, b in zip(_lo, _hi))

    _xs, _ys, _zs, _cs, _ss, _cols = [], [], [], [], [], []
    for _z, _c in _counts.items():
        for (_x, _y) in MEDICAL_BODY_ZONE_POINTS[_z]:
            _xs.append(_x); _ys.append(_y); _zs.append(_z); _cs.append(_c)
            _ss.append(26 + 14 * (_c / _max)); _cols.append(_col(_c))
    _fig = go.Figure()
    # halo
    _fig.add_trace(go.Scatter(x=_xs, y=_ys, mode="markers", hoverinfo="skip",
                              marker=dict(size=[s * 1.5 for s in _ss], color=_cols, opacity=0.28, line=dict(width=0))))
    _fig.add_trace(go.Scatter(
        x=_xs, y=_ys, mode="markers+text", text=[str(c) for c in _cs], customdata=_zs,
        textfont=dict(color="white", size=13, family="Inter, sans-serif"),
        marker=dict(size=_ss, color=_cols, opacity=0.95, line=dict(color="white", width=1.5)),
        hovertemplate="<b>%{customdata}</b><br>%{text} visite(s) / séance(s) — cliquer pour le détail<extra></extra>",
        selected=dict(marker=dict(opacity=1), textfont=dict(color="white")),
        unselected=dict(marker=dict(opacity=0.95), textfont=dict(color="white")),
    ))
    _uri = _medical_body_image_uri()
    if _uri:
        _fig.add_layout_image(dict(source=_uri, xref="x", yref="y", x=0, y=0, sizex=_w, sizey=_h,
                                   xanchor="left", yanchor="top", sizing="stretch", layer="below"))
    _fig.update_xaxes(range=[0, _w], visible=False, fixedrange=True)
    _fig.update_yaxes(range=[_h, 0], visible=False, fixedrange=True, scaleanchor="x", scaleratio=1)
    _fig.update_layout(
        title=dict(text="Zones les plus touchées", x=0.5, font=dict(color="#C8D8E8", size=16)),
        height=560, margin=dict(l=0, r=0, t=40, b=0), showlegend=False, dragmode=False,
        paper_bgcolor="#08172E", plot_bgcolor="#08172E", clickmode="event+select",
    )
    return _fig


def medical_zone_detail_html(df_zone: pd.DataFrame) -> str:
    """Cartes des visites d'une zone (plus récente d'abord) : date, professionnel, soin,
    arrêt, commentaire, rdv complémentaire."""
    _cartes = []
    for _, r in df_zone.sort_values("date", ascending=False).iterrows():
        def _v(c):
            x = r.get(c)
            return "" if x is None or (isinstance(x, float) and pd.isna(x)) else str(x).strip()
        _arret = int(pd.to_numeric(r.get("duree_arret_jours"), errors="coerce") or 0) if pd.notna(
            pd.to_numeric(r.get("duree_arret_jours"), errors="coerce")) else 0
        _rdv = ""
        if r.get("rdv_complementaire") is True or str(r.get("rdv_complementaire")).lower() == "true":
            _rd = pd.to_datetime(r.get("rdv_date"), errors="coerce")
            _rdv = ("<div style='margin-top:4px;color:#9FD8F2;font-size:12.5px;'>📅 Rdv complémentaire : "
                    + _esc(" · ".join(x for x in [_v("rdv_specialiste"), _v("rdv_medecin"),
                                                    _rd.strftime("%d/%m/%Y") if pd.notna(_rd) else ""] if x))
                    + "</div>")
        _cartes.append(
            "<div style='background:rgba(16,46,100,.42);border:1px solid rgba(255,255,255,.14);"
            "border-left:3px solid #DC2626;border-radius:8px;padding:9px 13px;margin-bottom:8px;'>"
            f"<div style='display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap;'>"
            f"<b style='color:#FFF;'>{r['date'].strftime('%d/%m/%Y') if pd.notna(r['date']) else '—'}</b>"
            f"<span style='color:#9FB8D8;font-size:12.5px;'>{_esc(_v('professionnel'))}"
            f"{' · ' + _esc(_v('type_soin')) if _v('type_soin') else ''}</span></div>"
            + (f"<div style='margin-top:3px;color:#FCA5A5;font-size:12.5px;'>Arrêt : {_arret} jour{'s' if _arret > 1 else ''}</div>"
               if _arret else "")
            + (f"<div style='margin-top:5px;color:#E6EEF8;font-size:13.5px;white-space:pre-wrap;'>{_esc(_v('commentaire'))}</div>"
               if _v("commentaire") else "<div style='margin-top:5px;color:#6F8AAE;font-size:12.5px;'>Pas de commentaire.</div>")
            + _rdv + "</div>")
    return "".join(_cartes)


@st.cache_data(ttl=300)
@_mpl_safe
def render_medical_heatmap_png(zone_counts: tuple) -> str:
    """Schéma corporel (face / dos, assets/schema_blessures_feminin.png) avec une pastille
    par zone touchée : taille et couleur selon le nombre de visites, total au centre.
    zone_counts : tuple(sorted((zone, count) for ...)) — clé hashable pour le cache.
    Retourne une data URI base64 PNG, ou None si aucune donnée."""
    _counts = {z: c for z, c in dict(zone_counts).items() if c and z in MEDICAL_BODY_ZONE_POINTS}
    if not _counts:
        return None

    import base64 as _b64m, io as _iom
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as _pltm
    from matplotlib.patches import Circle
    import matplotlib.patheffects as _pem

    _w, _h = MEDICAL_BODY_IMAGE_SIZE
    _max_count = max(_counts.values())
    # Rampe orange clair → rouge : contraste avec le corps bleu du schéma.
    _ramp_low, _ramp_high = (253, 186, 116), (220, 38, 38)  # #FDBA74 -> #DC2626

    def _zone_color(c):
        _t = c / _max_count if _max_count > 1 else 1.0
        return "#" + "".join(f"{int(a + (b - a) * _t):02x}" for a, b in zip(_ramp_low, _ramp_high))

    _fig, _ax = _pltm.subplots(figsize=(7.2, 7.2 * _h / _w))
    _fig.patch.set_facecolor("#08172E")
    _ax.set_xlim(0, _w)
    _ax.set_ylim(_h, 0)
    _ax.set_aspect("equal")
    _ax.axis("off")
    try:
        _ax.imshow(_pltm.imread(MEDICAL_BODY_IMAGE_PATH), extent=(0, _w, _h, 0), zorder=0)
    except Exception:
        pass  # image absente : pastilles seules, plutôt qu'une erreur

    for _zone, _c in _counts.items():
        _col = _zone_color(_c)
        _r = 28 + 18 * (_c / _max_count)
        for (_x, _y) in MEDICAL_BODY_ZONE_POINTS[_zone]:
            _ax.add_patch(Circle((_x, _y), _r * 1.45, facecolor=_col, alpha=0.25, edgecolor="none", zorder=2))
            _ax.add_patch(Circle((_x, _y), _r, facecolor=_col, alpha=0.92,
                                 edgecolor="white", linewidth=1.2, zorder=3))
            _t = _ax.text(_x, _y, str(_c), ha="center", va="center", fontsize=9,
                          color="white", fontweight="bold", zorder=4)
            _t.set_path_effects([_pem.withStroke(linewidth=2, foreground="#7F1D1D")])

    _ax.set_title("Zones les plus touchées", color="#C8D8E8", fontsize=11, pad=6)

    _buf = _iom.BytesIO()
    _fig.savefig(_buf, format="png", dpi=150, bbox_inches="tight", facecolor=_fig.get_facecolor())
    _pltm.close(_fig)
    _b64 = _b64m.b64encode(_buf.getvalue()).decode()
    return f"data:image/png;base64,{_b64}"


@st.cache_data(ttl=300)
@_mpl_safe
def render_medical_donut_png(prof_counts: tuple) -> str:
    """Camembert (donut) de répartition des visites par professionnel, total au centre.
    prof_counts : tuple(sorted((professionnel, count) for ...)) — clé hashable pour le cache.
    Retourne une data URI base64 PNG, ou None si aucune donnée."""
    _counts = {k: v for k, v in prof_counts if v}
    if not _counts:
        return None

    import base64 as _b64d, io as _iod
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as _pltd

    _total = sum(_counts.values())
    _cats = [c for c in MEDICAL_PROFESSIONNELS if c in _counts]  # ordre fixe
    _vals = [_counts[c] for c in _cats]
    _colors = [MEDICAL_PROF_COLORS.get(c, "#888888") for c in _cats]

    _fig, _ax = _pltd.subplots(figsize=(5.5, 4.2))
    _fig.patch.set_facecolor("#0C1A28")
    _wedges, _ = _ax.pie(
        _vals, colors=_colors, startangle=90,
        wedgeprops=dict(width=0.42, edgecolor="#0C1A28", linewidth=2),
    )
    _ax.text(0, 0, f"{_total}\nvisite{'s' if _total > 1 else ''}", ha="center", va="center",
              fontsize=20, fontweight="bold", color="#E8F4FF")
    _ax.legend(
        _wedges, [f"{c} ({n})" for c, n in zip(_cats, _vals)],
        loc="center left", bbox_to_anchor=(1.0, 0.5), frameon=False, labelcolor="#C8D8E8",
        fontsize=9,
    )
    _ax.set_title("Répartition par professionnel", color="#C8D8E8", fontsize=11)

    _buf = _iod.BytesIO()
    _fig.savefig(_buf, format="png", dpi=150, bbox_inches="tight", facecolor=_fig.get_facecolor())
    _pltd.close(_fig)
    _b64 = _b64d.b64encode(_buf.getvalue()).decode()
    return f"data:image/png;base64,{_b64}"


@st.cache_data(ttl=60)
def load_mesures_corporelles() -> pd.DataFrame:
    """Toutes les mesures corporelles (poids, % masse grasse), triées par date. Une seule
    requête — les vues par joueuse en dérivent en pandas. DataFrame vide si Supabase n'est
    pas configuré ou si la table n'existe pas encore."""
    _sb = get_supabase_client()
    if _sb is None:
        return pd.DataFrame()
    try:
        _res = _sb.table("mesures_corporelles").select("*").order("date", desc=False).execute()
        _df = pd.DataFrame(_res.data)
        if not _df.empty:
            _df["date"] = pd.to_datetime(_df["date"])
        return canon_df(_df, "joueuse")
    except Exception:
        return pd.DataFrame()


def _mesures_invalidate():
    load_mesures_corporelles.clear()


def insert_mesure_corporelle(joueuse: str, date_iso: str, poids_kg, masse_grasse_pct) -> bool:
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("mesures_corporelles").insert({
            "joueuse": joueuse,
            "date": date_iso,
            "poids_kg": poids_kg,
            "masse_grasse_pct": masse_grasse_pct,
        }).execute()
        _mesures_invalidate()
        return True
    except Exception:
        return False


def update_mesure_corporelle(mesure_id: int, **fields) -> bool:
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("mesures_corporelles").update(fields).eq("id", mesure_id).execute()
        _mesures_invalidate()
        return True
    except Exception:
        return False


def delete_mesure_corporelle(mesure_id: int) -> bool:
    _sb = get_supabase_client()
    if _sb is None:
        return False
    try:
        _sb.table("mesures_corporelles").delete().eq("id", mesure_id).execute()
        _mesures_invalidate()
        return True
    except Exception:
        return False


def mesures_for_player(df: pd.DataFrame, joueuse: str) -> pd.DataFrame:
    """Mesures d'une joueuse, triées par date croissante (pour affichage/courbe)."""
    if df is None or df.empty or not joueuse:
        return pd.DataFrame()
    _out = df[df["joueuse"] == joueuse]
    return _out.sort_values("date") if not _out.empty else _out


@st.cache_data(ttl=300)
@_mpl_safe
def render_health_curves_png(measures: tuple) -> str:
    """Courbe d'évolution poids (axe gauche, kg) / % masse grasse (axe droit) dans le temps.
    measures : tuple(sorted((date_iso, poids_kg, masse_grasse_pct) for ...)) — clé hashable
    pour le cache. Retourne une data URI base64 PNG, ou None si aucune mesure."""
    if not measures:
        return None

    import base64 as _b64h, io as _ioh
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as _plth
    import matplotlib.dates as _mdates

    _dates, _poids, _grasse = [], [], []
    for _d_iso, _p, _g in measures:
        _dates.append(pd.Timestamp(_d_iso))
        _poids.append(_p)
        _grasse.append(_g)

    _has_poids = any(v is not None for v in _poids)
    _has_grasse = any(v is not None for v in _grasse)
    if not _has_poids and not _has_grasse:
        return None

    _fig, _ax1 = _plth.subplots(figsize=(7.5, 3.6))
    _fig.patch.set_facecolor("#0C1A28")
    _ax1.set_facecolor("#0C1A28")

    _color_poids, _color_grasse = "#3987e5", "#d95926"
    _lines, _labels = [], []

    if _has_poids:
        _l1, = _ax1.plot(_dates, _poids, marker="o", color=_color_poids, linewidth=2, label="Poids (kg)")
        _ax1.set_ylabel("Poids (kg)", color=_color_poids, fontsize=10)
        _ax1.tick_params(axis="y", colors=_color_poids)
        _lines.append(_l1); _labels.append("Poids (kg)")

    if _has_grasse:
        _ax2 = _ax1.twinx()
        _ax2.set_facecolor("none")
        _l2, = _ax2.plot(_dates, _grasse, marker="s", color=_color_grasse, linewidth=2, label="% Masse grasse")
        _ax2.set_ylabel("% Masse grasse", color=_color_grasse, fontsize=10)
        _ax2.tick_params(axis="y", colors=_color_grasse)
        _ax2.spines["top"].set_visible(False)
        _lines.append(_l2); _labels.append("% Masse grasse")

    _ax1.spines["top"].set_visible(False)
    _ax1.spines["right"].set_visible(_has_poids and not _has_grasse)
    _ax1.tick_params(axis="x", colors="#C8D8E8", labelsize=8, rotation=30)
    _ax1.xaxis.set_major_formatter(_mdates.DateFormatter("%d/%m/%y"))
    _ax1.grid(axis="y", color="#1E2D40", linewidth=0.6)
    for _spine in ("bottom", "left"):
        _ax1.spines[_spine].set_color("#1E2D40")

    _ax1.legend(_lines, _labels, loc="upper left", frameon=False, labelcolor="#C8D8E8", fontsize=9)
    _ax1.set_title("Évolution poids / % masse grasse", color="#C8D8E8", fontsize=11)

    _fig.tight_layout()
    _buf = _ioh.BytesIO()
    _fig.savefig(_buf, format="png", dpi=150, bbox_inches="tight", facecolor=_fig.get_facecolor())
    _plth.close(_fig)
    _b64 = _b64h.b64encode(_buf.getvalue()).decode()
    return f"data:image/png;base64,{_b64}"


# =========================
# UTILS
# =========================
def normalize_str(s: str) -> str:
    if s is None:
        return ""
    s = str(s).strip()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = " ".join(s.split()).lower()
    return s


def find_local_file_by_normalized_name(folder: str, target_name: str) -> Optional[str]:
    if not os.path.exists(folder):
        return None
    target_norm = normalize_str(target_name)
    for fn in os.listdir(folder):
        if normalize_str(fn) == target_norm:
            return os.path.join(folder, fn)
    return None


def safe_float(x, default=np.nan) -> float:
    try:
        if pd.isna(x):
            return default
        return float(x)
    except Exception:
        return default


def safe_int_numeric_only(df: pd.DataFrame, round_first: bool = True) -> pd.DataFrame:
    """Evite les ValueError sur astype(int) si colonnes non-numériques ou floats non-entiers."""
    if df is None or df.empty:
        return df
    out = df.copy()
    num_cols = out.select_dtypes(include=[np.number]).columns
    for col in num_cols:
        try:
            s = out[col]
            if round_first:
                s = s.round()
            s = s.fillna(0)
            out[col] = s.astype(int)
        except (ValueError, OverflowError):
            try:
                out[col] = out[col].round().fillna(0).astype("Int64")
            except Exception:
                pass  # On laisse la colonne en float si tout échoue
    return out


_ILLEGAL_XLSX_CHARS_RE = re.compile(
    r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]|[\ud800-\udfff]"
)


def _clean_str_for_excel(s: str) -> str:
    """Retire les caractères de contrôle interdits par le format XLSX (cause d'IllegalCharacterError)."""
    try:
        return _ILLEGAL_XLSX_CHARS_RE.sub("", s)
    except Exception:
        # Sécurité ultime : reconstruire la chaîne caractère par caractère
        return "".join(c for c in s if ord(c) not in range(0x00, 0x09)
                        and ord(c) not in (0x0B, 0x0C, 0x7F)
                        and not (0x0E <= ord(c) <= 0x1F)
                        and not (0xD800 <= ord(c) <= 0xDFFF))


def _sanitize_df_for_excel(df: pd.DataFrame) -> pd.DataFrame:
    """Convertit TOUS les types incompatibles avec Excel en types sérialisables."""
    import numpy as np
    import datetime
    df = df.copy()

    # ── Nettoyer les EN-TÊTES de colonnes (souvent oublié — un .xls binaire
    # mal parsé en CSV peut injecter sa signature OLE2 dans un nom de colonne) ──
    df.columns = [
        _clean_str_for_excel(str(c)) if c is not None else ""
        for c in df.columns
    ]

    # ── Sécurité : colonnes dupliquées cassent df[col] (retourne un DataFrame
    # au lieu d'une Series) et faussent tout le nettoyage qui suit. ──────────
    if df.columns.duplicated().any():
        seen = {}
        new_cols = []
        for c in df.columns:
            if c in seen:
                seen[c] += 1
                new_cols.append(f"{c}_{seen[c]}")
            else:
                seen[c] = 0
                new_cols.append(c)
        df.columns = new_cols

    def _safe(v):
        if v is None or (isinstance(v, float) and np.isnan(v)):
            return None
        # Datetime avec timezone → retirer le tzinfo (Excel ne supporte pas)
        if isinstance(v, datetime.datetime) and v.tzinfo is not None:
            return v.replace(tzinfo=None)
        if isinstance(v, datetime.date):
            return v
        # Strings : toujours nettoyer les caractères de contrôle interdits par XLSX,
        # même pour une str "valide" au sens du type (c'était le bug : on ne vérifiait
        # que le type, jamais le contenu).
        if isinstance(v, str):
            return _clean_str_for_excel(v)
        if isinstance(v, (int, float, bool)):
            return v
        if hasattr(v, "item"):           # numpy scalar → python natif
            try: return v.item()
            except Exception: pass
        if isinstance(v, pd.Timestamp):
            try:
                ts = v.tz_localize(None) if v.tzinfo is not None else v
                return ts.to_pydatetime()
            except Exception: return _clean_str_for_excel(str(v))
        if isinstance(v, np.datetime64):
            try: return pd.Timestamp(v).tz_localize(None).to_pydatetime()
            except Exception: return _clean_str_for_excel(str(v))
        if isinstance(v, type(pd.NaT)):
            return None
        # Tout le reste (list, dict, set, timedelta, bytes, etc.) → str nettoyée
        return _clean_str_for_excel(str(v))

    for col in df.columns:
        # Retirer le timezone des colonnes datetime avec tz directement (plus rapide)
        try:
            if hasattr(df[col], "dt") and df[col].dt.tz is not None:
                df[col] = df[col].dt.tz_localize(None)
                continue
        except Exception:
            pass
        try:
            df[col] = df[col].apply(_safe)
        except Exception:
            # Fallback : caster en str PUIS nettoyer — ne jamais laisser passer
            # un caractère de contrôle non filtré (c'était la cause du crash).
            try:
                df[col] = df[col].astype(str).apply(_clean_str_for_excel)
            except Exception:
                df[col] = df[col].apply(lambda v: _clean_str_for_excel(str(v)) if v is not None else None)
    return df


def build_excel_bytes(sheets: Dict[str, pd.DataFrame]) -> bytes:
    output = io.BytesIO()
    # Caractères interdits dans un nom de feuille Excel : \ / ? * [ ] : et contrôle
    _sheet_illegal_re = re.compile(r'[\\/?*\[\]:\x00-\x1f\x7f]')
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        used = set()
        for name, df in sheets.items():
            if df is None:
                continue
            clean_name = _sheet_illegal_re.sub("_", str(name) or "Sheet1")
            sheet = clean_name[:31]
            base = sheet
            k = 1
            while sheet in used:
                suffix = f"_{k}"
                sheet = (base[:31 - len(suffix)] + suffix)[:31]
                k += 1
            used.add(sheet)
            if isinstance(df, pd.DataFrame) and not df.empty:
                _sanitize_df_for_excel(df).to_excel(writer, sheet_name=sheet, index=False)
            else:
                pd.DataFrame().to_excel(writer, sheet_name=sheet, index=False)
    output.seek(0)
    return output.read()


def nettoyer_nom_joueuse(nom):
    if not isinstance(nom, str):
        nom = str(nom) if nom is not None else ""
    s = nom.strip().upper()
    s = (
        s.replace("É", "E")
        .replace("È", "E")
        .replace("Ê", "E")
        .replace("À", "A")
        .replace("Ù", "U")
        .replace("Î", "I")
        .replace("Ï", "I")
        .replace("Ô", "O")
        .replace("Ö", "O")
        .replace("Â", "A")
        .replace("Ä", "A")
        .replace("Ç", "C")
    )
    # Autres accents (Ë, Ü, Û, Ñ…) : « KOUTASSILA Noëllie » doit valoir « KOUTASSILA NOELLIE »
    s = "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))
    s = " ".join(s.split())

    # Déduplication : "NOM PRENOM NOM PRENOM" → "NOM PRENOM"
    # Pattern virgule : "NOM, NOM"
    if "," in s:
        parts = [p.strip() for p in s.split(",") if p.strip()]
        if len(parts) > 1 and parts[0] == parts[1]:
            s = parts[0]
    else:
        # Pattern espace : tester toutes les coupures possibles
        words = s.split()
        n = len(words)
        for split_at in range(1, n):
            left  = " ".join(words[:split_at])
            right = " ".join(words[split_at:])
            if left == right:
                s = left
                break

    return s


def nom_tokens(nom: str) -> frozenset:
    """Retourne l'ensemble des tokens (mots) d'un nom, pour comparaison ordre-indépendante.
    Ex: 'Sharlie YERRO' et 'YERRO Sharlie' donnent le même frozenset.
    """
    return frozenset(nettoyer_nom_joueuse(nom).split())


def extract_any_date_from_string(s: str):
    """Extract a date from a filename / label with many possible formats.

    Supported examples:
    - 27-01-2026, 27/01/2026, 27.01.2026
    - 27-01-26, 27.01.26 (assumes 2000-2069 for yy<=69, else 1900s)
    - 2026-01-27
    - 20260127
    Returns pandas.Timestamp (naive) or None.
    """
    if not s:
        return None
    txt = str(s)

    patterns = [
        # dd-mm-yyyy / dd.mm.yyyy / dd/mm/yyyy
        # NB : (?<!\d)/(?!\d) remplacent \b — \b échoue quand la date est précédée
        # d'un "_" (underscore = caractère de mot en regex, donc pas de frontière
        # entre "_" et un chiffre). Très fréquent dans nos noms de fichiers.
        r'(?<!\d)(?P<d>\d{1,2})[\-\./](?P<m>\d{1,2})[\-\./](?P<y>\d{4})(?!\d)',
        # yyyy-mm-dd / yyyy.mm.dd / yyyy/mm/dd
        r'(?<!\d)(?P<y>\d{4})[\-\./](?P<m>\d{1,2})[\-\./](?P<d>\d{1,2})(?!\d)',
        # dd-mm-yy / dd.mm.yy / dd/mm/yy
        r'(?<!\d)(?P<d>\d{1,2})[\-\./](?P<m>\d{1,2})[\-\./](?P<y>\d{2})(?!\d)',
        # yyyymmdd
        r'(?<!\d)(?P<y>\d{4})(?P<m>\d{2})(?P<d>\d{2})(?!\d)',
    ]

    for pat in patterns:
        m = re.search(pat, txt)
        if not m:
            continue
        gd = m.groupdict()
        try:
            y = int(gd['y'])
            mth = int(gd['m'])
            d = int(gd['d'])
            if y < 100:
                # heuristic
                y = 2000 + y if y <= 69 else 1900 + y
            return pd.Timestamp(year=y, month=mth, day=d)
        except Exception:
            continue

    return None

def nettoyer_nom_equipe(nom: str) -> str:
    if nom is None:
        return ""
    s = str(nom).strip().upper()
    s = (
        s.replace("É", "E")
        .replace("È", "E")
        .replace("Ê", "E")
        .replace("À", "A")
        .replace("Ù", "U")
        .replace("Î", "I")
        .replace("Ï", "I")
        .replace("Ô", "O")
        .replace("Ö", "O")
        .replace("Â", "A")
        .replace("Ä", "A")
        .replace("Ç", "C")
    )
    if "," in s:
        parts = [p.strip() for p in s.split(",") if p.strip()]
        s = parts[0] if parts else s
    s = " ".join(s.split())
    return s


def looks_like_player(name: str) -> bool:
    n = nettoyer_nom_joueuse(str(name)) if name is not None else ""
    if not n or n in {"NAN", "NONE", "NULL"}:
        return False
    if any(tok in n for tok in BAD_TOKENS):
        return False
    if len(n) <= 2:
        return False
    if re.search(r"\d", n):
        return False
    return True


def split_if_comma(cell: str) -> List[str]:
    if cell is None:
        return []
    s = str(cell).strip()
    if not s or s.upper() in {"NAN", "NONE", "NULL"}:
        return []
    parts = [p.strip() for p in s.split(",") if p.strip()]
    return parts if len(parts) > 1 else [s]


def parse_date_from_gf1_filename(fn: str) -> Optional[datetime]:
    base = os.path.basename(fn)
    m = re.search(r"(\d{2})\.(\d{2})\.(\d{2,4})", base)
    if not m:
        return None
    d, mo, y = m.group(1), m.group(2), m.group(3)
    if len(y) == 2:
        y = "20" + y
    try:
        return datetime(int(y), int(mo), int(d))
    except Exception:
        return None


def parse_week_from_gf1_filename(fn: str) -> Optional[int]:
    if not fn:
        return None
    base = os.path.basename(str(fn))
    m = re.search(r"\bS(\d{1,2})\b", base, flags=re.IGNORECASE)
    if not m:
        return None
    try:
        w = int(m.group(1))
        if 1 <= w <= 53:
            return w
    except Exception:
        return None
    return None


def extract_season_from_filename(filename: str) -> Optional[str]:
    """Extrait un token de saison "AABB" (ex. 2627 = 26/27) depuis un nom de
    fichier — générique plutôt qu'une liste de saisons codée en dur (cf. bug
    saison 2627 invisible, corrigé pour saison_options/_saison_date_range,
    manqué ici) : un token de 4 chiffres n'est retenu comme saison que si ses
    deux moitiés sont des années consécutives (BB = AA+1 mod 100), ce qui
    exclut les faux positifs comme l'année d'une date ("...2026.csv")."""
    if not filename:
        return None
    s = str(filename)
    for a, b in re.findall(r"\b(\d{2})(\d{2})\b", s):
        if int(b) == (int(a) + 1) % 100:
            return a + b
    return None


# =========================
# NAME NORMALIZATION
# =========================

def strip_accents_upper(s: str) -> str:
    s = "" if s is None else str(s)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return s.upper()

def normalize_name_raw(s: str) -> str:
    s = strip_accents_upper(s)
    s = s.replace(",", " ")
    s = s.replace("'", "'")
    s = re.sub(r"[^A-Z' -]", " ", s)
    s = s.replace("-", " ")
    s = re.sub(r"\s+", " ", s).strip()
    toks = s.split()
    if len(toks) >= 2 and toks[0] == toks[1]:
        toks = toks[1:]
    return " ".join(toks)

def tokens_name(s: str) -> List[str]:
    s = normalize_name_raw(s)
    if not s:
        return []
    toks = s.split()
    out: List[str] = []
    i = 0
    while i < len(toks):
        t = toks[i]
        if t == "D" and i + 1 < len(toks):
            out.append("D" + toks[i + 1])
            i += 2
            continue
        out.append(t)
        i += 1
    return out

def compact_name(s: str) -> str:
    s = strip_accents_upper(s)
    s = re.sub(r"[^A-Z]", "", s)
    return s

def infer_opponent_from_columns(df: pd.DataFrame, equipe_pfc: str) -> Optional[str]:
    if df is None or df.empty:
        return None

    pfc_clean = nettoyer_nom_equipe(equipe_pfc)
    banned_clean = {nettoyer_nom_equipe(x) for x in ["ADVERSAIRE", "TEAMERSAIRE", "TEAMVERSAIRE", "OPPONENT", "OPPOSANT"]}

    for col in ["Adversaire", "Teamersaire"]:
        if col not in df.columns:
            continue

        # Cellules multi-valeurs Sportscode (« LOSC, LOSC ») : première valeur seulement.
        s_raw = df[col].dropna().astype(str).map(lambda x: x.split(",")[0].strip())
        s_raw = s_raw[s_raw != ""]
        if s_raw.empty:
            continue

        tmp = pd.DataFrame({"raw": s_raw})
        tmp["clean"] = tmp["raw"].map(nettoyer_nom_equipe)

        tmp = tmp[tmp["clean"] != ""]
        tmp = tmp[tmp["clean"] != pfc_clean]
        tmp = tmp[~tmp["clean"].isin(banned_clean)]
        # « Teamersaire » ne contient que des noms d'équipe : pas de filtre « ressemble à une
        # joueuse », qui écartait « Angers sco » (deux mots, le 2e en minuscules) → « sco ».
        if col != "Teamersaire":
            tmp = tmp[~tmp["raw"].map(lambda x: looks_like_player(x))]

        if tmp.empty:
            continue

        clean_choice = tmp["clean"].value_counts().index[0]
        raw_choice = tmp.loc[tmp["clean"] == clean_choice, "raw"].value_counts().index[0]
        return raw_choice.strip()

    return None


def infer_opponent_from_filename(filename: str, equipe_pfc: str) -> Optional[str]:
    if not filename:
        return None
    base = os.path.splitext(os.path.basename(filename))[0]
    parts = base.split("_")
    if len(parts) >= 3:
        token = parts[2].strip()
        words = token.split()
        if words:
            opp = words[-1].strip()
            if opp and normalize_str(opp) != normalize_str(equipe_pfc):
                return opp
    return None


# =========================
# EXCEL READER
# =========================
def read_excel_auto(path: str, sheet_name=0) -> pd.DataFrame:
    ext = os.path.splitext(path)[1].lower()
    if ext == ".xls":
        return pd.read_excel(path, sheet_name=sheet_name, engine="xlrd")
    return pd.read_excel(path, sheet_name=sheet_name, engine="openpyxl")


# =========================
# =========================
# PHOTOS — concordance 3 sources :
#   Liste déroulante  →  Référentiel (NOM + Prénom)  →  Fichier photo Drive
# =========================
IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".heic", ".heif"}

def _ensure_photos_folder():
    os.makedirs(PHOTOS_FOLDER, exist_ok=True)

def _quick_ratio(a: str, b: str) -> float:
    return SequenceMatcher(None, a, b).ratio()

def _photo_normalize(s: str) -> str:
    """Normalisation de base : supprime accents, majuscules, ponctuation → espaces."""
    if s is None:
        return ""
    s = str(s)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = s.upper()
    # tirets, underscores, virgules, points → espace
    s = re.sub(r"[-_,.]", " ", s)
    s = re.sub(r"[^A-Z0-9 ]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s

def _photo_key_spaced(s: str) -> str:
    """Clé normalisée avec espaces — utilisée dans l'index."""
    return _photo_normalize(s)

def _photo_key_compact(s: str) -> str:
    """Clé sans espaces — pour match exact compact."""
    return re.sub(r"\s+", "", _photo_normalize(s))

# rétrocompat
# ------------------------------------------------------------------
# GÉNÉRATION DES VARIANTES de nom à partir de NOM + Prénom
# ------------------------------------------------------------------
def _generate_name_variants(nom: str, prenom: str) -> List[str]:
    """
    Génère toutes les formes plausibles d'un nom de fichier photo
    à partir du NOM et du Prénom extraits du référentiel.

    Couvre les conventions mixtes courantes :
      - DUPONT ALICE  /  ALICE DUPONT
      - DUPONT_ALICE  /  ALICE_DUPONT
      - Dupont Alice  /  Alice Dupont
      - dupont alice  /  alice dupont
      - DUPONT        (nom seul)
      - ALICE DUPONT  (prénom d'abord)
      ... et toutes les combinaisons tiret/underscore
    """
    nom = str(nom or "").strip()
    prenom = str(prenom or "").strip()

    # Normalisation de base (sans accents)
    def _n(s):
        s = unicodedata.normalize("NFKD", s)
        return "".join(ch for ch in s if not unicodedata.combining(ch))

    n  = _n(nom).upper()
    p  = _n(prenom).upper()
    nc = nom.capitalize()   # Dupont
    pc = prenom.capitalize() # Alice

    seps = [" ", "_", "-", ""]
    variants = set()

    for sep in seps:
        if n and p:
            variants.add(f"{n}{sep}{p}")       # DUPONT ALICE
            variants.add(f"{p}{sep}{n}")       # ALICE DUPONT
            variants.add(f"{nc}{sep}{pc}")     # Dupont Alice
            variants.add(f"{pc}{sep}{nc}")     # Alice Dupont
            variants.add(f"{n}{sep}{pc}")      # DUPONT Alice
            variants.add(f"{nc}{sep}{p}")      # Dupont ALICE

        if n:
            variants.add(n)                    # DUPONT
            variants.add(nc)                   # Dupont

        if p:
            variants.add(p)                    # ALICE
            variants.add(pc)                   # Alice

    return [v for v in variants if v]


def _score_photo_vs_variants(photo_stem: str, variants: List[str]) -> float:
    """
    Score max entre le stem du fichier photo et toutes les variantes générées.
    Utilise 3 méthodes :
      1. Égalité exacte après normalisation → score 1.0
      2. Égalité compact (sans espaces/séparateurs) → score 0.95
      3. Ratio SequenceMatcher → score continu
    """
    stem_norm    = _photo_normalize(photo_stem)   # ex: "DUPONT ALICE"
    stem_compact = _photo_key_compact(photo_stem) # ex: "DUPONTALICE"
    stem_tokens  = set(stem_norm.split())

    best = 0.0
    for v in variants:
        v_norm    = _photo_normalize(v)
        v_compact = re.sub(r"\s+", "", v_norm)
        v_tokens  = set(v_norm.split())

        # 1. Exact normalisé
        if stem_norm == v_norm:
            return 1.0

        # 2. Exact compact
        if stem_compact == v_compact and stem_compact:
            best = max(best, 0.95)
            continue

        # 3. Ratio chaîne
        r = _quick_ratio(stem_norm, v_norm)

        # 4. Jaccard tokens (bonus si tous les tokens du nom sont dans le stem)
        if v_tokens and stem_tokens:
            inter = len(v_tokens & stem_tokens)
            union = len(v_tokens | stem_tokens)
            jaccard = inter / union if union else 0.0
            full_match_bonus = 0.15 if v_tokens <= stem_tokens or stem_tokens <= v_tokens else 0.0
            token_bonus = 0.08 if inter >= 1 else 0.0
            r = 0.55 * r + 0.30 * jaccard + full_match_bonus + token_bonus

        best = max(best, r)

    return best



# ------------------------------------------------------------------
# MAPPING MANUEL PERSISTANT  :  canon → nom_de_fichier_photo
# Stocké dans PHOTO_MAPPING_PATH (JSON), survit aux redémarrages
# ------------------------------------------------------------------
def load_photo_manual_mapping() -> Dict[str, str]:
    """Charge le mapping manuel depuis le fichier JSON local."""
    if not os.path.exists(PHOTO_MAPPING_PATH):
        return {}
    try:
        with open(PHOTO_MAPPING_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_photo_manual_mapping(mapping: Dict[str, str]) -> None:
    """Sauvegarde le mapping manuel dans le fichier JSON local."""
    os.makedirs(os.path.dirname(PHOTO_MAPPING_PATH), exist_ok=True)
    with open(PHOTO_MAPPING_PATH, "w", encoding="utf-8") as f:
        json.dump(mapping, f, ensure_ascii=False, indent=2)


# ──────────────────────────────────────────────────────────────────
# CONCORDANCE GPS ↔ NOMS CANONIQUES
# ──────────────────────────────────────────────────────────────────
def load_gps_name_map() -> Dict[str, str]:
    """Charge le mapping GPS nom → canon depuis JSON. {gps_nom_clean: canon_tactique}"""
    if not os.path.exists(GPS_NAME_MAP_PATH):
        return {}
    try:
        with open(GPS_NAME_MAP_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_gps_name_map(mapping: Dict[str, str]) -> None:
    os.makedirs(os.path.dirname(GPS_NAME_MAP_PATH), exist_ok=True)
    with open(GPS_NAME_MAP_PATH, "w", encoding="utf-8") as f:
        json.dump(mapping, f, ensure_ascii=False, indent=2)


def get_gps_name_map() -> Dict[str, str]:
    m = st.session_state.get("gps_name_map")
    if m is None:
        m = load_gps_name_map()
        st.session_state["gps_name_map"] = m
    return m


def apply_gps_name_map(gps_nom_raw: str) -> str:
    """Retourne le nom canonique si une concordance manuelle existe, sinon le nom original."""
    m = get_gps_name_map()
    key = normalize_name_raw(str(gps_nom_raw))
    return m.get(key, gps_nom_raw)


def auto_gps_concordance(gps_names: list, tac_names: list) -> Dict[str, str]:
    """Propose des correspondances automatiques GPS → tactique par token-set matching.
    Retourne {gps_nom_clean: canon_tactique_clean} pour les cas trouvés automatiquement."""
    import difflib
    result = {}
    tac_clean = {normalize_name_raw(n): n for n in tac_names}
    tac_tokens = {normalize_name_raw(n): set(normalize_name_raw(n).split()) for n in tac_names}

    for gps in gps_names:
        gps_c = normalize_name_raw(gps)
        gps_toks = set(gps_c.split())

        # 1. Exact match
        if gps_c in tac_clean:
            result[gps_c] = gps_c; continue

        # 2. Token-set: tous les tokens GPS sont dans la cible (noms composés partiels)
        best_canon, best_score = None, 0
        for tc, toks in tac_tokens.items():
            common = gps_toks & toks
            if len(common) == 0: continue
            # Score = mots communs / max(len GPS, len TAC)
            score = len(common) / max(len(gps_toks), len(toks))
            if score > best_score:
                best_score = score
                best_canon = tc

        if best_canon and best_score >= 0.60:
            result[gps_c] = best_canon; continue

        # 3. Fuzzy fallback
        matches = difflib.get_close_matches(gps_c, list(tac_clean.keys()), n=1, cutoff=0.75)
        if matches:
            result[gps_c] = matches[0]

    return result


def render_gps_concordance_ui(gps_match_df, tac_players: list):
    """Affiche l'interface de concordance GPS ↔ noms tactiques dans les paramètres."""
    st.markdown("#### 🔗 Concordance GPS ↔ Noms tactiques")
    st.caption(
        "Le GPS exporte les noms au format **Prénom NOM** parfois tronqués (ex: 'Lana BOUDINE' vs 'BOUDINE FAERBER Lana'). "
        "Ici tu peux forcer la correspondance manuellement."
    )

    if gps_match_df is None or getattr(gps_match_df, "empty", True):
        st.info("Aucune donnée GPS match chargée.")
        return

    # Noms GPS disponibles — une seule entrée par nom normalisé : deux graphies d'une même
    # joueuse (« SINANI Adéla » / « SINANI ADELA ») donnaient la même clé de widget
    # gps_map_<nom> → StreamlitDuplicateElementKey, page Performance interrompue (05/10/2026).
    _gps_seen = set()
    gps_raw_names = []
    if "NOM" in gps_match_df.columns:
        for _gn in sorted(gps_match_df["NOM"].dropna().astype(str).str.strip().unique().tolist()):
            _gk = normalize_name_raw(_gn)
            if _gk and _gk not in _gps_seen:
                _gps_seen.add(_gk)
                gps_raw_names.append(_gn)

    if not gps_raw_names:
        st.warning("Aucun nom trouvé dans la colonne 'NOM' du GPS.")
        return

    current_map = get_gps_name_map()
    # Propositions auto (ne pas écraser les manuelles)
    auto_map = auto_gps_concordance(gps_raw_names, tac_players)

    # Merge: manual overrides auto
    effective_map = {**auto_map, **{normalize_name_raw(k): v for k, v in current_map.items()}}

    st.markdown("**Correspondances détectées / configurées**")

    # Afficher chaque nom GPS avec un selectbox
    tac_options = ["(aucune correspondance)"] + sorted(tac_players)
    updated_map = {}
    changed = False

    cols_header = st.columns([3, 3, 2])
    cols_header[0].markdown("**Nom dans le GPS**")
    cols_header[1].markdown("**Nom tactique associé**")
    cols_header[2].markdown("**Statut**")

    for gps_name in gps_raw_names:
        gps_c = normalize_name_raw(gps_name)
        current_tac = effective_map.get(gps_c, None)
        manual_set = gps_c in {normalize_name_raw(k) for k in current_map}
        auto_found = gps_c in auto_map

        if current_tac and current_tac in tac_options:
            idx = tac_options.index(current_tac)
        else:
            # Try to find by normalized
            matches_norm = [t for t in tac_options if normalize_name_raw(t) == (normalize_name_raw(current_tac) if current_tac else "")]
            idx = tac_options.index(matches_norm[0]) if matches_norm else 0

        cols = st.columns([3, 3, 2])
        cols[0].markdown(f"`{gps_name}`")
        sel = cols[1].selectbox(
            label=f"Correspondance tactique pour {gps_name}",
            options=tac_options,
            index=idx,
            key=f"gps_map_{gps_c}",
            label_visibility="collapsed"
        )
        if sel != "(aucune correspondance)":
            updated_map[gps_c] = sel
            if manual_set:
                cols[2].markdown("✏️ Manuel")
            elif auto_found:
                cols[2].markdown("🤖 Auto")
            else:
                cols[2].markdown("⚠️ Nouveau")
        else:
            cols[2].markdown("❌ Ignoré")

    col_save, col_reset = st.columns(2)
    if col_save.button("💾 Sauvegarder la concordance", type="primary"):
        save_gps_name_map(updated_map)
        st.session_state["gps_name_map"] = updated_map
        st.success(f"✅ {len(updated_map)} correspondances sauvegardées.")
        st.rerun()

    if col_reset.button("🔄 Réinitialiser (auto seulement)"):
        save_gps_name_map(auto_map)
        st.session_state["gps_name_map"] = auto_map
        st.info("Concordance réinitialisée sur les correspondances automatiques.")
        st.rerun()

    # Diagnostic
    with st.expander("🔍 Diagnostic — joueuses non trouvées"):
        mapped_tac = set(updated_map.values())
        not_in_gps = [p for p in tac_players if p not in mapped_tac and normalize_name_raw(p) not in {normalize_name_raw(v) for v in updated_map.values()}]
        if not_in_gps:
            st.warning(f"{len(not_in_gps)} joueuse(s) tactiques sans GPS :")
            for p in not_in_gps:
                st.markdown(f"  - `{p}`")
        else:
            st.success("Toutes les joueuses tactiques ont une correspondance GPS.")

        gps_unmapped = [g for g in gps_raw_names if normalize_name_raw(g) not in updated_map]
        if gps_unmapped:
            st.info(f"{len(gps_unmapped)} nom(s) GPS non associé(s) (remplaçantes non jouées ?) :")
            for g in gps_unmapped:
                st.markdown(f"  - `{g}`")


def set_manual_photo(player_name: str, filename: str) -> None:
    """
    Associe manuellement un fichier photo à une joueuse.
    Persiste dans PHOTO_MAPPING_PATH et met à jour la session.
    """
    canon = normalize_name_raw(player_name)
    mapping = load_photo_manual_mapping()
    mapping[canon] = filename
    save_photo_manual_mapping(mapping)
    # Mettre à jour la session immédiatement
    st.session_state["photo_manual_mapping"] = mapping


_TROMBI_MEMO: Dict[str, Any] = {"mtime": None, "data": []}


def load_trombi() -> List[Dict[str, str]]:
    """Joueuses du trombinoscope importé : [{nom, prenom, categorie, photo}] (mémo par mtime)."""
    try:
        mt = os.path.getmtime(TROMBI_PATH)
    except OSError:
        return []
    if _TROMBI_MEMO["mtime"] != mt:
        try:
            with open(TROMBI_PATH, "r", encoding="utf-8") as f:
                _TROMBI_MEMO["data"] = json.load(f).get("joueuses", [])
        except Exception:
            _TROMBI_MEMO["data"] = []
        _TROMBI_MEMO["mtime"] = mt
    return _TROMBI_MEMO["data"]


def save_trombi(joueuses: list, saison: str = "") -> int:
    """Enregistre les joueuses du trombi (sortie de trombi_utils.joueuses_trombi) : photos en
    JPEG sur fond blanc dans TROMBI_PHOTOS_FOLDER + liste JSON. Remplace le trombi précédent."""
    from trombi_utils import image_vignette_jpeg
    os.makedirs(TROMBI_PHOTOS_FOLDER, exist_ok=True)
    for _f in os.listdir(TROMBI_PHOTOS_FOLDER):
        if _f.lower().endswith(".jpg"):
            os.remove(os.path.join(TROMBI_PHOTOS_FOLDER, _f))
    liste = []
    for j in joueuses:
        fichier = re.sub(r"[^A-Za-z0-9]+", "_", nettoyer_nom_joueuse(f"{j['nom']} {j.get('prenom') or ''}")).strip("_") + ".jpg"
        _write_bytes_atomic(os.path.join(TROMBI_PHOTOS_FOLDER, fichier), image_vignette_jpeg(j["image"]))
        liste.append({"nom": j["nom"], "prenom": j.get("prenom") or "", "categorie": j["categorie"], "photo": fichier})
    _write_bytes_atomic(TROMBI_PATH, json.dumps({"saison": saison, "joueuses": liste},
                                                ensure_ascii=False, indent=1).encode("utf-8"))
    return len(liste)


def trouver_joueuse_trombi(player_name: str) -> Optional[Dict[str, str]]:
    """Joueuse du trombi correspondant à un nom (exact, ou mêmes mots dans un autre ordre / en plus)."""
    cible = nettoyer_nom_joueuse(player_name or "")
    if not cible:
        return None
    toks = set(cible.split())
    meilleure = None
    for j in load_trombi():
        k = nettoyer_nom_joueuse(f"{j['nom']} {j['prenom']}")
        if k == cible:
            return j
        kt = set(k.split())
        if len(toks) == len(kt) == 2 and len(toks & kt) == 1 and SequenceMatcher(
                None, next(iter(toks - kt)), next(iter(kt - toks))).ratio() >= 0.85:
            meilleure = meilleure or j      # NOM Prénom avec une faute (MICHAUD LORCA / LORCAS)
        elif len(toks & kt) >= 2:
            # Mots en plus/en moins (« NIAMA MAHOUKOU Chloé » / « NIAMA Chloé ») ou une seule
            # faute de frappe sur le mot restant (DESMAREST / DEMAREST POUPLET Léonie)
            reste_a, reste_b = toks - kt, kt - toks
            # (au plus UN mot en plus : « SIDIBE OUMOU PERTZING YAME » = deux joueuses, pas de photo)
            if ((not reste_a or not reste_b) and len(reste_a | reste_b) <= 1) or (
                    len(reste_a) == len(reste_b) == 1
                    and SequenceMatcher(None, next(iter(reste_a)), next(iter(reste_b))).ratio() >= 0.8):
                meilleure = meilleure or j
    return meilleure


def get_trombi_photo_path(player_name: str) -> Optional[str]:
    j = trouver_joueuse_trombi(player_name)
    if not j or not j.get("photo"):
        return None
    p = os.path.join(TROMBI_PHOTOS_FOLDER, j["photo"])
    return p if os.path.exists(p) else None


def get_manual_photo_path(player_name: str) -> Optional[str]:
    """
    Retourne le chemin photo du mapping manuel si disponible.
    Cherche d'abord en session, sinon charge depuis le JSON.
    """
    mapping = st.session_state.get("photo_manual_mapping")
    if mapping is None:
        mapping = load_photo_manual_mapping()
        st.session_state["photo_manual_mapping"] = mapping

    canon = normalize_name_raw(player_name)
    filename = mapping.get(canon)
    if not filename:
        return None

    path = os.path.join(PHOTOS_FOLDER, filename)
    return path if os.path.exists(path) else None


# ------------------------------------------------------------------
# TABLE DE CONCORDANCE  :  canon → chemin photo
# Construite une fois à partir du référentiel + index photos locaux
# ------------------------------------------------------------------
def build_photo_concordance(
    ref_path: str,
    photos_index: Dict[str, str],   # stem normalisé → filepath
) -> Dict[str, str]:
    """
    Construit un dict  canon_name → photo_filepath

    Étapes :
      1. Charger le référentiel (NOM + Prénom) → extraire toutes les joueuses
      2. Pour chaque joueuse, générer toutes les variantes de nom de fichier
      3. Pour chaque fichier photo dans l'index, scorer contre les variantes
      4. Associer la meilleure photo (score >= seuil) à chaque canon
    """
    concordance: Dict[str, str] = {}

    if not ref_path or not os.path.exists(ref_path):
        return concordance
    if not photos_index:
        return concordance

    # --- Charger le référentiel ---
    try:
        ref_df = read_excel_auto(ref_path)
        if isinstance(ref_df, dict):
            ref_df = list(ref_df.values())[0] if ref_df else pd.DataFrame()
    except Exception:
        return concordance

    if not isinstance(ref_df, pd.DataFrame) or ref_df.empty:
        return concordance

    # Détecter colonnes NOM / Prénom
    cols_up = {str(c).strip().upper(): c for c in ref_df.columns}
    col_nom = cols_up.get("NOM")
    col_pre = (cols_up.get("PRÉNOM") or cols_up.get("PRENOM")
                or cols_up.get("PR\u00c9NOM"))   # unicode safe

    # Fallback : colonne unique "Nom de joueuse"
    col_full = (cols_up.get("NOM DE JOUEUSE")
                or next((c for ck, c in cols_up.items() if "JOUEUSE" in ck), None))

    joueuses: List[Tuple[str, str, str]] = []  # (canon, nom, prenom)

    if col_nom and col_pre:
        for _, row in ref_df.iterrows():
            nom    = str(row.get(col_nom, "") or "").strip()
            prenom = str(row.get(col_pre, "") or "").strip()
            if not nom:
                continue
            canon = normalize_name_raw(f"{nom} {prenom}")
            joueuses.append((canon, nom, prenom))
    elif col_full:
        for _, row in ref_df.iterrows():
            full = str(row.get(col_full, "") or "").strip()
            if not full:
                continue
            parts = full.split()
            nom    = parts[0] if parts else full
            prenom = " ".join(parts[1:]) if len(parts) > 1 else ""
            canon  = normalize_name_raw(full)
            joueuses.append((canon, nom, prenom))
    else:
        return concordance

    # --- Index photos : stem normalisé → filepath ---
    # (l'index passé en paramètre est déjà key_spaced → path)
    photo_stems = list(photos_index.keys())   # ex: ["DUPONT ALICE", "MARTIN LEA", ...]
    photo_paths = list(photos_index.values())

    SEUIL = 0.62  # score minimum pour accepter le match

    for canon, nom, prenom in joueuses:
        variants = _generate_name_variants(nom, prenom)
        best_score = 0.0
        best_path  = None

        for stem, path in zip(photo_stems, photo_paths):
            score = _score_photo_vs_variants(stem, variants)
            if score > best_score:
                best_score = score
                best_path  = path

        if best_path and best_score >= SEUIL:
            concordance[canon] = best_path
            # Aussi indexer les variantes directes pour lookup rapide
            for v in variants:
                canon_v = normalize_name_raw(v)
                if canon_v and canon_v not in concordance:
                    concordance[canon_v] = best_path

    return concordance


# ------------------------------------------------------------------
# INDEX LOCAL  +  SYNC
# ------------------------------------------------------------------
def build_photos_index_local() -> Dict[str, str]:
    """
    Index local : stem normalisé (avec espaces) → filepath.
    Ex: { 'DUPONT ALICE': '/data/photos/Dupont_Alice.jpg', ... }
    """
    _ensure_photos_folder()
    idx: Dict[str, str] = {}
    if not os.path.exists(PHOTOS_FOLDER):
        return idx

    for fn in os.listdir(PHOTOS_FOLDER):
        ext = os.path.splitext(fn)[1].lower()
        if ext not in IMAGE_EXTS:
            continue
        stem = os.path.splitext(fn)[0]
        key  = _photo_key_spaced(stem)
        if not key:
            continue
        path = os.path.join(PHOTOS_FOLDER, fn)
        if key not in idx:
            idx[key] = path
        else:
            try:
                if os.path.getmtime(path) > os.path.getmtime(idx[key]):
                    idx[key] = path
            except Exception:
                pass
    return idx


def get_photo_concordance(force_rebuild: bool = False) -> Dict[str, str]:
    """
    Retourne (et met en cache session) la table de concordance canon → photo.
    La reconstruit si absente, vide, ou si force_rebuild=True.
    """
    cached = st.session_state.get("photo_concordance", {})
    if cached and not force_rebuild:
        return cached

    photos_index = build_photos_index_local()
    if not photos_index:
        return {}

    ref_path = os.path.join(DATA_FOLDER, REFERENTIEL_FILENAME)
    if not os.path.exists(ref_path):
        ref_path = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME)

    concordance = build_photo_concordance(ref_path or "", photos_index)
    st.session_state["photo_concordance"] = concordance
    return concordance


# ------------------------------------------------------------------
# FONCTION PRINCIPALE : trouver la photo d'une joueuse
# ------------------------------------------------------------------
def find_photo_for_player(
    player_name: str,
    concordance: Optional[Dict[str, str]] = None,
    photos_index: Optional[Dict[str, str]] = None,
) -> Optional[str]:
    """
    Cherche la photo d'une joueuse en 3 passes :

    Passe 1 — Concordance référentiel (la plus fiable)
        Le canon du nom est cherché dans la table concordance.

    Passe 2 — Lookup direct dans l'index photos
        Comparaison normalisée stem ↔ nom cherché (fallback si hors référentiel).

    Passe 3 — Fuzzy large sur tous les fichiers
        Dernier recours avec seuil très bas pour couvrir les typos.
    """
    if not player_name:
        return None

    # --- Passe 0 : mapping manuel (priorité absolue) ---
    manual = get_manual_photo_path(player_name)
    if manual:
        return manual

    # --- Passe 0 bis : trombinoscope de la saison (photo officielle, maillot bleu) ---
    trombi = get_trombi_photo_path(player_name)
    if trombi:
        return trombi

    # --- Passe 1 : concordance référentiel ---
    if concordance:
        canon = normalize_name_raw(player_name)
        if canon in concordance:
            p = concordance[canon]
            if os.path.exists(p):
                return p

        # Essai avec les variantes directes du nom brut
        pn_norm = _photo_normalize(player_name)
        for k, path in concordance.items():
            if _photo_normalize(k) == pn_norm and os.path.exists(path):
                return path

    # --- Passe 2 : index photos direct ---
    if photos_index:
        pn = _photo_key_spaced(player_name)

        # Exact
        if pn in photos_index and os.path.exists(photos_index[pn]):
            return photos_index[pn]

        # Compact
        pn_c = _photo_key_compact(player_name)
        for k, path in photos_index.items():
            if re.sub(r"\s+", "", k) == pn_c and os.path.exists(path):
                return path

        # Fuzzy
        pn_tokens = set(pn.split())
        # Photo nommée au seul nom de famille (« Chérif.jpg ») déjà attribuée par la
        # concordance à une joueuse du référentiel au prénom différent : ne pas la donner à
        # une homonyme (CHERIF Asmaou / CHERIF HADRIA Mina, 07/10/2026).
        _owners = {}
        for _ck, _cp in (concordance or {}).items():
            _kt = set(_photo_key_spaced(_ck).split())
            if len(_kt) >= 2:
                _owners.setdefault(_cp, []).append(_kt)
        best_path, best_score = None, 0.0
        for k, path in photos_index.items():
            k_tokens = set(k.split())
            if len(k_tokens) == 1 and _owners.get(path) and not any(
                    o <= pn_tokens or pn_tokens <= o for o in _owners[path]):
                continue
            inter    = len(pn_tokens & k_tokens)
            union    = max(1, len(pn_tokens | k_tokens))
            jaccard  = inter / union
            subset   = 0.15 if (pn_tokens <= k_tokens or k_tokens <= pn_tokens) else 0.0
            hit      = 0.08 if inter >= 1 else 0.0
            ratio    = _quick_ratio(pn, k)
            score    = 0.50 * ratio + 0.30 * jaccard + subset + hit
            if score > best_score:
                best_score = score
                best_path  = path

        if best_path and best_score >= 0.50 and os.path.exists(best_path):
            return best_path

    return None


# Alias rétrocompat
# ------------------------------------------------------------------
# BLOC AFFICHAGE PHOTO (avec diagnostic)
# ------------------------------------------------------------------

# ------------------------------------------------------------------
# SÉLECTEUR PHOTO MANUEL — grille cliquable dans l'onglet Passerelles
# ------------------------------------------------------------------
def _render_photo_picker(player_name: str, canon: str, photos_index: Dict[str, str]) -> None:
    """
    Affiche toutes les photos disponibles en grille.
    L'utilisateur clique sur la bonne → le choix est sauvegardé dans
    PHOTO_MAPPING_PATH (JSON) et en session_state.

    Affiche d'abord les photos les mieux scorées par le matcher automatique,
    puis toutes les autres.
    """
    if not photos_index:
        st.warning("Aucune photo disponible dans le dossier local.")
        return

    # Charger le mapping courant pour afficher la sélection active
    mapping = st.session_state.get("photo_manual_mapping") or load_photo_manual_mapping()
    current_file = mapping.get(canon, "")

    # Trier : meilleures correspondances fuzzy en premier
    pn = _photo_key_spaced(player_name)
    scored_files = sorted(
        [(_quick_ratio(pn, k), os.path.basename(v), v)
         for k, v in photos_index.items()],
        reverse=True
    )
    # Dédoublonner sur le nom de fichier (garde le meilleur score)
    seen, ordered_files = set(), []
    for sc, fn, path in scored_files:
        if fn not in seen:
            seen.add(fn)
            ordered_files.append((sc, fn, path))

    if current_file:
        st.caption(f"✅ Photo actuellement associée : **{current_file}**  —  cliquez sur une autre pour changer.")
    else:
        st.caption("Cliquez sur la photo correspondant à cette joueuse pour l'associer.")

    # Afficher en grille de 5 colonnes
    N_COLS = 5
    rows = [ordered_files[i:i + N_COLS] for i in range(0, len(ordered_files), N_COLS)]

    for row in rows:
        cols = st.columns(N_COLS)
        for col, (sc, fn, path) in zip(cols, row):
            with col:
                data = load_photo_bytes(path)
                if data:
                    st.image(data, width=110)
                else:
                    st.caption("🚫 illisible")

                # Indicateur sélection active
                is_selected = fn == current_file
                label = f"✅ {fn[:18]}" if is_selected else fn[:18]
                btn_type = "primary" if is_selected else "secondary"

                if st.button(
                    label,
                    key=f"pick_photo_{canon}_{fn}",
                    type=btn_type,
                    width="stretch",
                ):
                    set_manual_photo(player_name, fn)
                    st.success(f"✅ Photo **{fn}** associée à **{player_name}**")
                    st.rerun()

    # Option : effacer le mapping pour cette joueuse
    if current_file:
        st.divider()
        if st.button("🗑️ Supprimer l'association manuelle", key=f"del_photo_{canon}"):
            mapping = load_photo_manual_mapping()
            mapping.pop(canon, None)
            save_photo_manual_mapping(mapping)
            st.session_state["photo_manual_mapping"] = mapping
            st.info("Association supprimée.")
            st.rerun()


@st.cache_data(ttl=3600, show_spinner=False)
def load_photo_bytes(path: str) -> Optional[bytes]:
    """
    Charge une image depuis le disque et retourne des bytes JPEG compatibles Streamlit.
    Gère HEIC, HEIF, PNG, JPG et tout format supporté par Pillow.
    Retourne None si le fichier est invalide ou illisible.
    """
    if not path or not os.path.exists(path):
        return None
    try:
        from PIL import Image as PilImage
        ext = os.path.splitext(path)[1].lower()
        with open(path, "rb") as f:
            raw_bytes = f.read()
        # Enregistrer le support HEIC si pillow-heif est installé
        if ext in (".heic", ".heif"):
            try:
                import pillow_heif
                pillow_heif.register_heif_opener()
            except ImportError:
                pass
        # Ouvrir, valider et convertir en JPEG pour Streamlit
        im = PilImage.open(io.BytesIO(raw_bytes))
        im.load()
        im = im.convert("RGB")
        buf = io.BytesIO()
        im.save(buf, format="JPEG", quality=92, optimize=True)
        return buf.getvalue()
    except Exception:
        return None


# ✅ FIX 4 : sync_photos_from_drive corrigée
# - signature avec paramètres par défaut
# - drive_service initialisé localement
# - list_all_files_in_folder_recursive remplacée par list_files_recursive
def reconvert_photos_to_jpeg(folder: str = PHOTOS_FOLDER) -> Tuple[int, int, List[str]]:
    """
    Parcourt tous les fichiers du dossier photos et tente de les convertir en JPEG.
    - HEIC/HEIF/WebP/PNG/etc. → renommés en .jpg et convertis
    - Fichiers déjà en .jpg valides → vérifiés, reconvertis si corrompus
    - Retourne (nb_ok, nb_echec, liste_erreurs)
    """
    if not os.path.exists(folder):
        return 0, 0, []

    ok, fail = 0, 0
    errors: List[str] = []

    # Enregistrer pillow-heif si disponible (HEIC/HEIF)
    try:
        import pillow_heif as _ph
        _ph.register_heif_opener()
    except ImportError:
        pass

    from PIL import Image as _PilImg

    files = [f for f in os.listdir(folder)
             if os.path.splitext(f)[1].lower() in IMAGE_EXTS]

    for fn in files:
        src_path = os.path.join(folder, fn)
        stem, ext = os.path.splitext(fn)
        dst_path = os.path.join(folder, stem + ".jpg")

        try:
            with open(src_path, "rb") as f_in:
                raw = f_in.read()

            # Tentative Pillow (pillow-heif enregistré au-dessus si dispo)
            jpeg_bytes = None
            try:
                im = _PilImg.open(io.BytesIO(raw))
                im.load()
                im = im.convert("RGB")
                buf = io.BytesIO()
                im.save(buf, format="JPEG", quality=92, optimize=True)
                jpeg_bytes = buf.getvalue()
            except Exception:
                pass

            if jpeg_bytes is None:
                # Fichier vraiment illisible (HEIC sans pillow-heif, format exotique...)
                fail += 1
                errors.append(f"{fn}: non supporté par Pillow (HEIC sans pillow-heif ?)")
                continue

            with open(dst_path, "wb") as f_out:
                f_out.write(jpeg_bytes)

            # Supprimer le fichier original s'il avait une extension différente
            if src_path != dst_path and os.path.exists(src_path):
                try:
                    os.remove(src_path)
                except Exception:
                    pass

            ok += 1

        except Exception as e:
            fail += 1
            errors.append(f"{fn}: {e}")

    return ok, fail, errors


# ─── LOGOS CLUBS ────────────────────────────────────────────────────────────

@st.cache_data(ttl=3600, show_spinner=False)
def sync_logos_from_drive() -> dict:
    """Télécharge les logos clubs depuis Drive et retourne un index {nom_normalisé: chemin_local}.
    Les fichiers sont nommés par le nom du club (ex: HAC.png, PSG.png, OL.png).
    """
    folder_id = DRIVE_LOGOS_FOLDER_ID
    local_folder = LOGOS_FOLDER
    index = {}

    if not folder_id:
        return index
    os.makedirs(local_folder, exist_ok=True)

    try:
        drive_service = authenticate_google_drive()
        items = list_files_recursive(drive_service, folder_id)
    except Exception:
        return index

    exts = ('.jpg', '.jpeg', '.png', '.webp', '.svg')
    for it in items:
        name = (it.get('name') or '').strip()
        if not any(name.lower().endswith(e) for e in exts):
            continue
        stem = os.path.splitext(name)[0]
        ext  = os.path.splitext(name)[1].lower()
        local_path = os.path.join(local_folder, name)
        # Télécharger si absent
        if not os.path.exists(local_path):
            try:
                req = drive_service.files().get_media(fileId=it['id'])
                buf = io.BytesIO()
                from googleapiclient.http import MediaIoBaseDownload
                dl = MediaIoBaseDownload(buf, req, chunksize=512*1024)
                done = False
                while not done:
                    _, done = dl.next_chunk()
                with open(local_path, 'wb') as f:
                    f.write(buf.getvalue())
            except Exception:
                continue
        # Indexer par nom normalisé
        key = normalize_str(stem)
        index[key] = local_path

    return index


# Noms de fichiers logo qui ne figurent pas parmi les alias d'adversaires (_ADV_NORM_MAP).
_LOGO_ALIAS = {"Montpellier": ("mhsc",), "Saint-Étienne": ("asse",)}


def find_logo_for_club(club_name: str, logos_index: dict = None) -> str:
    """Retourne le chemin local du logo pour un club, ou '' si non trouvé.
    Cherche par correspondance exacte puis partielle sur le nom normalisé.
    """
    if not club_name or logos_index is None:
        return ""
    cn = normalize_str(club_name)
    # Exact
    if cn in logos_index:
        return logos_index[cn]
    # Nom long (Bepro : « Le Havre AC U19 Féminines », « Montpellier HSC Féminines ») : sans la
    # catégorie, puis via les alias d'adversaires (_ADV_NORM_MAP) → fichier « HAC », « MHSC »…
    cn = re.sub(r"\b(feminines?|u\d{2}f?)\b", " ", cn)
    cn = " ".join(cn.split())
    if cn in logos_index:
        return logos_index[cn]
    _canon = next((v for k, v in sorted(_ADV_NORM_MAP.items(), key=lambda kv: -len(kv[0]))
                   if len(k) >= 3 and re.search(rf"(^|\s){re.escape(k)}($|\s)", cn)), None)
    if _canon:
        _alias = {normalize_str(_canon)} | {k for k, v in _ADV_NORM_MAP.items() if v == _canon} \
                 | set(_LOGO_ALIAS.get(_canon, ()))
        for a in _alias:
            if a in logos_index:
                return logos_index[a]
    # Partiel : le nom du fichier est contenu dans le nom du club ou vice versa
    for key, path in logos_index.items():
        if key in cn or cn in key:
            return path
    # Tokens : un token significatif du club matche un token du fichier
    tokens_club = set(t for t in re.split(r'[\s\-_]+', cn) if len(t) >= 3)
    for key, path in logos_index.items():
        tokens_key = set(t for t in re.split(r'[\s\-_]+', key) if len(t) >= 3)
        if tokens_club & tokens_key:
            return path
    return ""


def logo_path_to_b64(path: str) -> str:
    """Convertit un fichier logo en data URI base64."""
    if not path or not os.path.exists(path):
        return ""
    ext = os.path.splitext(path)[1].lower().lstrip('.')
    mime = {"png": "image/png", "jpg": "image/jpeg", "jpeg": "image/jpeg",
            "webp": "image/webp", "svg": "image/svg+xml"}.get(ext, "image/png")
    try:
        import base64 as _b64l
        with open(path, 'rb') as f:
            return f"data:{mime};base64,{_b64l.b64encode(f.read()).decode()}"
    except Exception:
        return ""


def sync_photos_from_drive(folder_id: str = None, local_folder: str = None):
    """Télécharge (cache local) les photos des joueuses depuis Google Drive."""
    if folder_id is None:
        folder_id = PHOTOS_FOLDER_ID
    if local_folder is None:
        local_folder = PHOTOS_FOLDER

    if not folder_id:
        st.warning('Photos: PHOTOS_FOLDER_ID non configuré.')
        return
    os.makedirs(local_folder, exist_ok=True)

    try:
        # ✅ drive_service initialisé localement (n'existait pas dans la portée)
        drive_service = authenticate_google_drive()
        # ✅ list_all_files_in_folder_recursive remplacée par list_files_recursive
        items = list_files_recursive(drive_service, folder_id)
    except Exception as e:
        st.warning(f"Photos: impossible d'accéder au dossier Drive. Partage ce dossier avec le service account. Erreur: {e}")
        return

    if not items:
        st.warning('Photos: aucun fichier trouvé dans le dossier Drive (y compris sous-dossiers/raccourcis).')
        return

    exts = ('.jpg', '.jpeg', '.png', '.webp', '.heic', '.heif')
    img_items = []
    for it in items:
        name = (it.get('name') or '').strip()
        mt = (it.get('mimeType') or '').lower()
        if name.lower().endswith(exts) or mt.startswith('image/'):
            img_items.append(it)

    if not img_items:
        st.warning('Photos: aucun fichier image (.jpg/.png/.heic…) trouvé dans le dossier Drive.')
        return

    downloaded = 0

    def _download_file(file_id: str, filename: str, size_str=None):
        nonlocal downloaded
        safe_name = filename.replace('/', '_').replace('\\', '_')
        ext_orig = os.path.splitext(safe_name)[1].lower()

        # Toujours stocker en JPEG pour garantir la lisibilité (Pillow universel)
        stem = os.path.splitext(safe_name)[0]
        safe_name_jpg = stem + ".jpg"
        local_path = os.path.join(local_folder, safe_name_jpg)

        try:
            # Si le fichier JPEG existe déjà et a une taille raisonnable, skip
            if os.path.exists(local_path):
                try:
                    if os.path.getsize(local_path) > 1024:
                        return
                except Exception:
                    pass

            # Télécharger en mémoire
            req = drive_service.files().get_media(fileId=file_id)
            buf = io.BytesIO()
            downloader = MediaIoBaseDownload(buf, req, chunksize=1024 * 1024)
            done = False
            while not done:
                status, done = downloader.next_chunk()
            raw_bytes = buf.getvalue()

            # Convertir en JPEG — 3 stratégies en cascade
            jpeg_bytes = None

            # Stratégie 1 : pillow-heif + Pillow (HEIC/HEIF natif)
            if ext_orig in (".heic", ".heif"):
                try:
                    import pillow_heif as _ph
                    _ph.register_heif_opener()
                    from PIL import Image as _PilImg
                    im = _PilImg.open(io.BytesIO(raw_bytes))
                    im.load()
                    im = im.convert("RGB")
                    out_buf = io.BytesIO()
                    im.save(out_buf, format="JPEG", quality=92, optimize=True)
                    jpeg_bytes = out_buf.getvalue()
                except Exception:
                    pass

            # Stratégie 2 : Pillow standard (JPG, PNG, WebP, et HEIC si s1 a réussi)
            if jpeg_bytes is None:
                try:
                    from PIL import Image as _PilImg
                    im = _PilImg.open(io.BytesIO(raw_bytes))
                    im.load()
                    im = im.convert("RGB")
                    out_buf = io.BytesIO()
                    im.save(out_buf, format="JPEG", quality=92, optimize=True)
                    jpeg_bytes = out_buf.getvalue()
                except Exception:
                    pass

            # Stratégie 3 (HEIC uniquement) : demander à Drive d'exporter en JPEG
            # Google Drive peut convertir les images HEIC côté serveur
            if jpeg_bytes is None and ext_orig in (".heic", ".heif"):
                try:
                    req_jpg = drive_service.files().export_media(
                        fileId=file_id, mimeType="image/jpeg"
                    )
                    buf_jpg = io.BytesIO()
                    dl_jpg = MediaIoBaseDownload(buf_jpg, req_jpg, chunksize=1024 * 1024)
                    done_jpg = False
                    while not done_jpg:
                        _, done_jpg = dl_jpg.next_chunk()
                    jpeg_bytes = buf_jpg.getvalue()
                except Exception:
                    pass

            if jpeg_bytes is not None:
                pass  # conversion réussie → local_path = stem + ".jpg" déjà défini
            else:
                # Aucune stratégie n'a fonctionné : stocker brut sous nom d'origine
                local_path = os.path.join(local_folder, safe_name)
                jpeg_bytes = raw_bytes

            with open(local_path, "wb") as f_out:
                f_out.write(jpeg_bytes)
            downloaded += 1

        except Exception as e:
            st.warning(f"Photos: impossible de télécharger {filename} -> {e}")

    for it in img_items:
        fid = it.get('id')
        name = it.get('name') or ''
        size = it.get('size')
        if fid and name:
            _download_file(fid, name, size)

    # Reconstruction de l'index après sync
    build_photos_index_local()
    if downloaded > 0:
        pass  # photos sync count recorded silently

_drive_service_tls = threading.local()

def authenticate_google_drive():
    """Un service Drive par thread : googleapiclient/httplib2 n'est pas
    thread-safe, un @st.cache_resource partagerait la même connexion HTTP
    entre toutes les sessions/threads concurrents et pouvait corrompre le
    tas (crashs SIGABRT/SIGSEGV aléatoires)."""
    _svc = getattr(_drive_service_tls, "service", None)
    if _svc is not None:
        return _svc
    scopes = ["https://www.googleapis.com/auth/drive"]
    service_account_info = st.secrets["GOOGLE_SERVICE_ACCOUNT_JSON"]
    creds = service_account.Credentials.from_service_account_info(service_account_info, scopes=scopes)
    _svc = build("drive", "v3", credentials=creds)
    _drive_service_tls.service = _svc
    return _svc


def _is_retryable_http_error(e: Exception) -> bool:
    if not isinstance(e, HttpError):
        return False
    status = getattr(e.resp, "status", None)
    return status in (429, 500, 502, 503, 504)


# =========================
# GPS DRIVE SYNC
# =========================
GPS_SYNC_STATE_PATH = os.path.join(DATA_FOLDER, "gps_sync_state.json")

def _load_gps_state() -> dict:
    if os.path.exists(GPS_SYNC_STATE_PATH):
        try:
            with open(GPS_SYNC_STATE_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"last_modifiedTime": None, "folders_failed": {}}

def _save_gps_state(state: dict) -> None:
    os.makedirs(DATA_FOLDER, exist_ok=True)
    with open(GPS_SYNC_STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)

def _execute_with_retry(call, max_tries: int = 7):
    for attempt in range(max_tries):
        try:
            return call.execute()
        except Exception as e:
            if _is_retryable_http_error(e) and attempt < max_tries - 1:
                time.sleep((2 ** attempt) + 0.2 * attempt)
                continue
            raise

def list_files_in_folder_paged(service, folder_id: str, q_extra: str = "", page_size: int = 200) -> List[dict]:
    q = f"'{folder_id}' in parents and trashed=false"
    if q_extra:
        q += f" and ({q_extra})"

    out: List[dict] = []
    page_token = None
    while True:
        req = service.files().list(
            q=q,
            fields="nextPageToken, files(id, name, mimeType, modifiedTime, createdTime, size, shortcutDetails, thumbnailLink)",
            pageSize=page_size,
            pageToken=page_token,
            supportsAllDrives=True,
            includeItemsFromAllDrives=True,
        )
        resp = _execute_with_retry(req)
        out.extend(resp.get("files", []))
        page_token = resp.get("nextPageToken")
        if not page_token:
            break
    return out

def walk_drive_folders(service, root_folder_id: str, state: dict):
    stack = [root_folder_id]
    seen = set()
    now = time.time()

    while stack:
        fid = stack.pop()
        if fid in seen:
            continue
        seen.add(fid)

        last_fail = state.get("folders_failed", {}).get(fid)
        if last_fail and (now - float(last_fail)) < 600:
            continue

        yield fid

        try:
            subfolders = list_files_in_folder_paged(
                service,
                fid,
                q_extra="mimeType='application/vnd.google-apps.folder'",
                page_size=200
            )
            for sf in subfolders:
                stack.append(sf["id"])
        except Exception:
            state.setdefault("folders_failed", {})[fid] = time.time()
            continue

def _safe_local_path(filename: str, file_id: str, dest_folder: str = None) -> str:
    base_folder = dest_folder if dest_folder else GPS_FOLDER
    os.makedirs(base_folder, exist_ok=True)

    rel = "" if filename is None else str(filename)
    rel = os.path.normpath(rel).lstrip("/")

    rel_dir = os.path.dirname(rel)
    base = os.path.basename(rel)
    base_noext, ext = os.path.splitext(base)

    target_dir = os.path.join(base_folder, rel_dir) if rel_dir else base_folder
    os.makedirs(target_dir, exist_ok=True)

    return os.path.join(target_dir, f"{base_noext}__{file_id[:8]}{ext}")


def _tmp_path_unique(final_path: str) -> str:
    """Fichier temporaire propre au processus/thread : deux syncs simultanées ne s'écrasent pas."""
    return f"{final_path}.{os.getpid()}.{threading.get_ident()}.tmp"


def _write_bytes_atomic(final_path: str, data: bytes) -> None:
    """Écrit puis renomme : un lecteur concurrent (collect_data) ne voit jamais un fichier à moitié écrit."""
    os.makedirs(os.path.dirname(final_path) or ".", exist_ok=True)
    tmp = _tmp_path_unique(final_path)
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, final_path)


def download_drive_csv_to_local(service, file_id: str, file_name: str, dest_folder: str = None) -> str:
    request = service.files().get_media(fileId=file_id)
    if not str(file_name).lower().endswith(".csv"):
        file_name = os.path.splitext(str(file_name))[0] + ".csv"

    final_path = _safe_local_path(str(file_name), file_id, dest_folder=dest_folder)

    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request, chunksize=1024 * 1024)
    done = False
    while not done:
        _, done = downloader.next_chunk()

    fh.seek(0)
    _write_bytes_atomic(final_path, fh.read())
    return final_path


def export_sheet_to_csv_local(service, file_id: str, file_name: str, dest_folder: str = None) -> str:
    request = service.files().export_media(fileId=file_id, mimeType="text/csv")
    file_name = os.path.splitext(str(file_name))[0] + ".csv"

    final_path = _safe_local_path(str(file_name), file_id, dest_folder=dest_folder)

    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request, chunksize=1024 * 1024)
    done = False
    while not done:
        _, done = downloader.next_chunk()

    fh.seek(0)
    _write_bytes_atomic(final_path, fh.read())
    return final_path


def sync_gps_from_drive_autonomous():
    service = authenticate_google_drive()
    state = _load_gps_state()
    last_m = state.get("last_modifiedTime")
    newest_modified = last_m

    def is_gps_candidate(f: dict) -> bool:
        name = (f.get("name") or "").lower()
        mt = f.get("mimeType") or ""
        if mt == "application/vnd.google-apps.folder":
            return False
        # Dossier entièrement dédié au GPS (DRIVE_GPS_FOLDER_ID) : tout .csv/sheet y est
        # accepté, même si son nom ne suit aucune convention connue (ex. export brut d'un 2e
        # capteur/logiciel) -- le format réel est de toute façon revalidé au chargement local
        # (is_gf1_export_format / is_multisection_gps_v2_file), donc un fichier non-GPS
        # téléchargé par erreur reste simplement ignoré en aval.
        return name.endswith(".csv") or mt == "application/vnd.google-apps.spreadsheet"

    for folder_id in walk_drive_folders(service, DRIVE_GPS_FOLDER_ID, state):
        try:
            # createdTime aussi : un fichier déposé sur le Drive garde souvent sa date de
            # modification d'origine (antérieure à la dernière sync) et serait sinon ignoré.
            q_extra = f"modifiedTime > '{last_m}' or createdTime > '{last_m}'" if last_m else ""
            items = list_files_in_folder_paged(service, folder_id, q_extra=q_extra, page_size=200)

            for f in items:
                if not is_gps_candidate(f):
                    continue

                fid = f["id"]
                name = f.get("name", "")
                mt = f.get("mimeType", "")

                try:
                    # Router les fichiers match vers leur dossier dédié. Le nom de fichier ne
                    # permet pas toujours de savoir s'il s'agit d'un match (ex. export brut
                    # d'un 2e capteur GPS sans convention de nommage club) -> on télécharge
                    # d'abord, puis on corrige le dossier si le contenu (marqueur "Type" de
                    # l'en-tête v2) contredit l'heuristique sur le nom.
                    _dest_folder = GPS_MATCH_FOLDER if is_gps_match_file(name) else GPS_FOLDER
                    os.makedirs(_dest_folder, exist_ok=True)
                    _local_path = None
                    if mt == "application/vnd.google-apps.spreadsheet":
                        _local_path = export_sheet_to_csv_local(service, fid, name, dest_folder=_dest_folder)
                    elif name.lower().endswith(".csv"):
                        _local_path = download_drive_csv_to_local(service, fid, name, dest_folder=_dest_folder)

                    if _local_path and _dest_folder == GPS_FOLDER and is_multisection_gps_v2_file(_local_path):
                        _v2_type = str(parse_gps_v2_sections(_local_path).get("header", {}).get("Type", "")).strip().lower()
                        if "match" in _v2_type:
                            os.makedirs(GPS_MATCH_FOLDER, exist_ok=True)
                            _corrected_path = os.path.join(GPS_MATCH_FOLDER, os.path.basename(_local_path))
                            shutil.move(_local_path, _corrected_path)
                except Exception as e:
                    st.warning(f"GPS: téléchargement/export CSV impossible {name} -> {e}")

                for mtime in (f.get("modifiedTime"), f.get("createdTime")):
                    if mtime and (newest_modified is None or mtime > newest_modified):
                        newest_modified = mtime

        except Exception:
            state.setdefault("folders_failed", {})[folder_id] = time.time()
            continue

    state["last_modifiedTime"] = newest_modified
    state["folders_failed"] = {k: v for k, v in state.get("folders_failed", {}).items() if (time.time() - float(v)) < 86400}
    _save_gps_state(state)


def list_files_in_folder(service, folder_id: str, include_folders: bool = False) -> List[dict]:
    query = f"'{folder_id}' in parents and trashed=false"
    fields = "nextPageToken, files(id, name, mimeType, modifiedTime, size, shortcutDetails, thumbnailLink)"

    page_token = None
    out: List[dict] = []

    while True:
        max_tries = 6
        resp = None
        for attempt in range(max_tries):
            try:
                resp = service.files().list(
                    q=query,
                    fields=fields,
                    pageSize=200,
                    pageToken=page_token,
                    supportsAllDrives=True,
                    includeItemsFromAllDrives=True,
                ).execute()
                break
            except Exception as e:
                if _is_retryable_http_error(e) and attempt < max_tries - 1:
                    time.sleep((2 ** attempt) + (0.1 * attempt))
                    continue
                raise

        if not resp:
            break

        items = resp.get("files", []) or []
        if not include_folders:
            items = [f for f in items if f.get("mimeType") != "application/vnd.google-apps.folder"]
        out.extend(items)

        page_token = resp.get("nextPageToken")
        if not page_token:
            break

    return out


def list_files_recursive(service, folder_id: str) -> List[dict]:
    """Parcourt récursivement un dossier Drive et retourne tous les fichiers (hors folders)."""
    stack = [folder_id]
    out: List[dict] = []
    seen = set()
    while stack:
        fid = stack.pop()
        if fid in seen:
            continue
        seen.add(fid)

        items = list_files_in_folder(service, fid, include_folders=True)
        for it in items:
            mt = it.get("mimeType")
            if mt == "application/vnd.google-apps.folder":
                stack.append(it["id"])
            else:
                out.append(it)
    return out

def download_file(service, file_id, file_name, output_folder, mime_type=None, modified_time=None):
    os.makedirs(output_folder, exist_ok=True)
    final_path = os.path.join(output_folder, file_name)
    tmp_path = _tmp_path_unique(final_path)

    # Fichier déjà présent et non vide → skip, SAUF si modified_time (Drive) prouve
    # qu'une version plus récente existe côté Drive que la copie locale. Avant ce
    # correctif, ce skip était inconditionnel dès qu'un fichier non-trivial existait
    # déjà — ça empêchait silencieusement toute mise à jour d'un fichier déjà
    # synchronisé une fois (le check de fraîcheur de _should_download(), fait par
    # l'appelant AVANT d'appeler download_file(), était donc annulé ici).
    if os.path.exists(final_path) and os.path.getsize(final_path) > 512:
        _stale = False
        if modified_time:
            try:
                _drive_dt = datetime.fromisoformat(str(modified_time).replace("Z", "+00:00"))
                _local_dt = datetime.fromtimestamp(os.path.getmtime(final_path), tz=timezone.utc)
                _stale = _drive_dt > _local_dt
            except Exception:
                _stale = False
        if not _stale:
            return final_path

    if mime_type == "application/vnd.google-apps.spreadsheet":
        request = service.files().export_media(
            fileId=file_id, mimeType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        )
        if not final_path.lower().endswith(".xlsx"):
            final_path = os.path.splitext(final_path)[0] + ".xlsx"
            tmp_path = _tmp_path_unique(final_path)
        # Re-check après renommage xlsx (même logique de fraîcheur que ci-dessus)
        if os.path.exists(final_path) and os.path.getsize(final_path) > 512:
            _stale2 = False
            if modified_time:
                try:
                    _drive_dt2 = datetime.fromisoformat(str(modified_time).replace("Z", "+00:00"))
                    _local_dt2 = datetime.fromtimestamp(os.path.getmtime(final_path), tz=timezone.utc)
                    _stale2 = _drive_dt2 > _local_dt2
                except Exception:
                    _stale2 = False
            if not _stale2:
                return final_path
    elif mime_type and mime_type.startswith("application/vnd.google-apps."):
        # Type Google natif non exportable (Docs, Slides, etc.) → on skip
        raise ValueError(f"Type non téléchargeable : {mime_type}")
    else:
        request = service.files().get_media(fileId=file_id)

    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request, chunksize=1024 * 1024)
    done = False
    retries = 0
    while not done:
        try:
            _, done = downloader.next_chunk()
        except HttpError as e:
            status = getattr(e.resp, "status", None)
            if status in (403, 404):
                raise  # fichier inaccessible → on remonte l'erreur
            if retries < 3 and status in (429, 500, 502, 503, 504):
                time.sleep(2 ** retries)
                retries += 1
                continue
            raise

    fh.seek(0)
    with open(tmp_path, "wb") as f:
        f.write(fh.read())

    os.replace(tmp_path, final_path)
    return final_path


def download_permissions_file():
    """Télécharge le fichier de permissions depuis Drive.
    Si le fichier existe déjà en local et que Drive est inaccessible,
    retourne le fichier local sans erreur.
    """
    local_path = os.path.join(DATA_FOLDER, PERMISSIONS_FILENAME)
    # Variantes de nom possibles
    _alt = None
    if os.path.exists(DATA_FOLDER):
        for _f in os.listdir(DATA_FOLDER):
            if normalize_str(_f) == normalize_str(PERMISSIONS_FILENAME):
                _alt = os.path.join(DATA_FOLDER, _f)
                break

    try:
        service = authenticate_google_drive()
        files = list_files_in_folder(service, DRIVE_MAIN_FOLDER_ID)

        target = normalize_str(PERMISSIONS_FILENAME)
        # Plusieurs fichiers du même nom possibles (copie restée dans le dossier) et l'ordre
        # de la liste Drive n'est pas garanti : toujours prendre le plus récemment modifié.
        _matches = [f for f in files if normalize_str(f["name"]) == target]
        candidate = max(_matches, key=lambda f: f.get("modifiedTime") or "", default=None)
        if not candidate:
            # Pas trouvé sur Drive → utiliser le fichier local s'il existe
            return _alt or local_path if (_alt and os.path.exists(_alt)) else None

        path = download_file(
            service, candidate["id"], candidate["name"], DATA_FOLDER,
            mime_type=candidate.get("mimeType"), modified_time=candidate.get("modifiedTime")
        )
        return path

    except Exception as e:
        # Broken pipe ou Drive inaccessible → utiliser le fichier local
        _local = _alt or local_path
        if _local and os.path.exists(_local):
            return _local
        # Seulement logguer si vraiment pas de fichier local
        _warn(f"Permissions Drive inaccessible ({type(e).__name__}) — "
              f"vérifier la connexion ou placer {PERMISSIONS_FILENAME} dans data/")
        return None


# =========================
# RÔLES
# =========================
ROLE_ADMIN   = "Admin"
ROLE_STAFF   = "Staff"
ROLE_JOUEUSE = "Joueuse"


def _infer_role(perm_list: list, player) -> str:
    """Déduit le rôle si la colonne 'Rôle' est absente ou vide dans le fichier permissions."""
    if "all" in perm_list:
        return ROLE_ADMIN
    if player:
        return ROLE_JOUEUSE
    return ROLE_STAFF


def get_user_role(user_profile: str, permissions: dict) -> str:
    """Retourne le rôle (Admin/Staff/Joueuse) du profil connecté."""
    return permissions.get(user_profile, {}).get("role", ROLE_STAFF)


@st.cache_data(ttl=1800, show_spinner=False)
def load_permissions():
    try:
        permissions_path = download_permissions_file()
        if not permissions_path or not os.path.exists(permissions_path):
            return {}

        permissions_df = read_excel_auto(permissions_path)

        if isinstance(permissions_df, dict):
            permissions_df = list(permissions_df.values())[0] if len(permissions_df) else pd.DataFrame()

        if not isinstance(permissions_df, pd.DataFrame) or permissions_df.empty:
            return {}

        for col in ["Profil", "Mot de passe", "Permissions", "Joueuse", "Rôle"]:
            if col not in permissions_df.columns:
                permissions_df[col] = np.nan

        permissions = {}
        for _, row in permissions_df.iterrows():
            profile = str(row.get("Profil", "")).strip()
            if not profile:
                continue

            raw_perm = row.get("Permissions", np.nan)
            perm_list = [p.strip() for p in str(raw_perm).split(",") if p.strip()] if pd.notna(raw_perm) else []

            player = row.get("Joueuse", np.nan)
            player = nettoyer_nom_joueuse(str(player)) if pd.notna(player) else None

            role_raw = row.get("Rôle", np.nan)
            role = str(role_raw).strip() if pd.notna(role_raw) and str(role_raw).strip() else None
            if role not in (ROLE_ADMIN, ROLE_STAFF, ROLE_JOUEUSE):
                role = _infer_role(perm_list, player)

            permissions[profile] = {
                # Case vide → NaN → "nan" : jamais un mot de passe valide (sinon « nan » ouvre le profil)
                "password": str(row.get("Mot de passe")).strip() if pd.notna(row.get("Mot de passe")) else "",
                "permissions": perm_list,
                "player": player,
                "role": role,
            }
        return permissions
    except Exception as e:
        _warn(f"Permissions: impossible de charger ({type(e).__name__}: {e})")
        return {}


# Types MIME Google natifs NON téléchargeables directement (hors Sheets)
_SKIP_MIME_TYPES = {
    "application/vnd.google-apps.document",       # Google Docs
    "application/vnd.google-apps.presentation",   # Google Slides
    "application/vnd.google-apps.form",           # Google Forms
    "application/vnd.google-apps.drawing",        # Google Drawings
    "application/vnd.google-apps.map",            # Google Maps
    "application/vnd.google-apps.folder",         # Dossiers
    "application/vnd.google-apps.shortcut",       # Raccourcis
    "application/vnd.google-apps.script",         # Apps Script
    "application/vnd.google-apps.site",           # Google Sites
}


def _is_downloadable(f: dict) -> bool:
    """Retourne True si le fichier est téléchargeable (CSV/Excel/Sheets seulement)."""
    name = str(f.get("name", ""))
    mime = str(f.get("mimeType", ""))
    if mime in _SKIP_MIME_TYPES:
        return False
    is_sheet = mime == "application/vnd.google-apps.spreadsheet"
    is_data_file = name.lower().endswith((".csv", ".xlsx", ".xls"))
    return is_sheet or is_data_file


def download_google_drive():
    """Sync incrémentale : ne télécharge que les fichiers modifiés depuis la copie locale."""
    service = authenticate_google_drive()
    os.makedirs(DATA_FOLDER, exist_ok=True)
    os.makedirs(PASSERELLE_FOLDER, exist_ok=True)
    os.makedirs(GPS_FOLDER, exist_ok=True)

    def _should_download(drive_file: dict, local_folder: str) -> bool:
        """True si le fichier Drive est absent ou plus récent que la copie locale."""
        local_path = os.path.join(local_folder, drive_file["name"])
        if not os.path.exists(local_path):
            return True
        mtime_drive = drive_file.get("modifiedTime")
        if not mtime_drive:
            return True
        try:
            from datetime import timezone
            import datetime as _dt
            drive_dt = _dt.datetime.fromisoformat(mtime_drive.replace("Z", "+00:00"))
            local_ts  = os.path.getmtime(local_path)
            local_dt  = _dt.datetime.fromtimestamp(local_ts, tz=timezone.utc)
            return drive_dt > local_dt
        except Exception:
            return True

    files = list_files_in_folder(service, DRIVE_MAIN_FOLDER_ID)
    n_skip = 0
    for f in files:
        if not _is_downloadable(f):
            continue
        if not _should_download(f, DATA_FOLDER):
            n_skip += 1
            continue
        try:
            download_file(service, f["id"], f["name"], DATA_FOLDER, mime_type=f.get("mimeType"), modified_time=f.get("modifiedTime"))
        except Exception as e:
            _warn(f"Drive: impossible de télécharger '{f['name']}' → {e}")
    if n_skip:
        _warn(f"Drive: {n_skip} fichier(s) déjà à jour (ignorés)")

    files_pass = list_files_in_folder(service, DRIVE_PASSERELLE_FOLDER_ID)
    for f in files_pass:
        if normalize_str(f["name"]) == normalize_str(PASSERELLE_FILENAME):
            if _should_download(f, PASSERELLE_FOLDER):
                try:
                    download_file(service, f["id"], f["name"], PASSERELLE_FOLDER, mime_type=f.get("mimeType"), modified_time=f.get("modifiedTime"))
                except Exception as e:
                    _warn(f"Drive: impossible de télécharger le fichier passerelle → {e}")
            break

# (initialisé dans main() pour éviter l'exécution hors contexte Streamlit)


# =========================
# REFERENTIEL NOMS
# =========================
@st.cache_data(ttl=3600, show_spinner=False)
def build_referentiel_players(ref_path: str) -> Tuple[Set[str], Dict[str, str], Dict[str, str], Dict[str, str], Dict[str, Set[str]], Dict[str, Set[str]]]:
    ref = read_excel_auto(ref_path)

    if isinstance(ref, dict):
        if len(ref) == 0:
            raise ValueError("Référentiel vide (aucune feuille lisible).")
        ref = list(ref.values())[0]

    if not isinstance(ref, pd.DataFrame) or ref.empty:
        raise ValueError("Référentiel illisible ou vide.")

    cols_norm = {normalize_str(c): c for c in ref.columns}

    if "Nom de joueuse" in ref.columns:
        col_name = "Nom de joueuse"
        ref = ref.copy()
        ref["CANON"] = ref[col_name].astype(str).map(normalize_name_raw)
    elif cols_norm.get("nom de joueuse") is not None:
        col_name = cols_norm["nom de joueuse"]
        ref = ref.copy()
        ref["CANON"] = ref[col_name].astype(str).map(normalize_name_raw)
    else:
        cols = {str(c).strip().upper(): c for c in ref.columns}
        col_nom = cols.get("NOM") or cols_norm.get("nom")
        col_pre = cols.get("PRÉNOM") or cols.get("PRENOM") or cols_norm.get("prenom") or cols_norm.get("prénom")

        if not col_nom or not col_pre:
            raise ValueError(f"Référentiel: colonnes introuvables (NOM/Prénom ou 'Nom de joueuse'): {ref.columns.tolist()}")

        ref = ref.copy()
        ref["CANON"] = (ref[col_nom].astype(str) + " " + ref[col_pre].astype(str)).map(normalize_name_raw)

    ref = ref[ref["CANON"].astype(str).str.strip().ne("")].copy()
    ref_set = set(ref["CANON"].dropna().unique().tolist())

    # Complété par le trombinoscope de la saison : joueuses absentes du référentiel Excel.
    # Une joueuse déjà présente sous une autre orthographe (≥ 2 mots communs, ex. DESMAREST /
    # DEMAREST POUPLET Léonie) n'est pas dupliquée.
    _ref_toks = [set(c.split()) for c in ref_set]
    for _j in load_trombi():
        _c = normalize_name_raw(f"{_j['nom']} {_j['prenom']}")
        if _c and _c not in ref_set and not any(len(set(_c.split()) & _t) >= 2 for _t in _ref_toks):
            ref_set.add(_c)
            _ref_toks.append(set(_c.split()))

    alias_to_canon: Dict[str, str] = {}
    tokenkey_to_canon: Dict[str, str] = {}
    compact_to_canon: Dict[str, str] = {}
    first_to_canons: Dict[str, Set[str]] = {}
    last_to_canons: Dict[str, Set[str]] = {}

    def _add_index(d: Dict[str, Set[str]], k: str, canon: str):
        if not k:
            return
        if k not in d:
            d[k] = set()
        d[k].add(canon)

    for canon in ref_set:
        alias_to_canon[canon] = canon
        compact_to_canon[compact_name(canon)] = canon

        toks = tokens_name(canon)
        if toks:
            token_key = " ".join(sorted(toks))
            tokenkey_to_canon[token_key] = canon

            for t in toks:
                _add_index(first_to_canons, t, canon)
                _add_index(last_to_canons, t, canon)

            _add_index(first_to_canons, toks[-1], canon)
            _add_index(last_to_canons, toks[0], canon)

        if toks and len(toks) >= 2:
            inv1 = " ".join([toks[-1]] + toks[:-1])
            alias_to_canon[normalize_name_raw(inv1)] = canon

            if len(toks) >= 3:
                inv2 = " ".join(toks[-2:] + toks[:-2])
                alias_to_canon[normalize_name_raw(inv2)] = canon

        if toks and len(toks) >= 2:
            nom = " ".join(toks[:-1])
            prenom = toks[-1]
            alias_to_canon[normalize_name_raw(f"{nom}, {prenom}")] = canon
            alias_to_canon[normalize_name_raw(f"{prenom} {nom}")] = canon

        if toks and len(toks) >= 2:
            nom = " ".join(toks[:-1])
            prenom = toks[-1]
            alias_to_canon[normalize_name_raw(f"{nom} {prenom[0]}")] = canon
            alias_to_canon[normalize_name_raw(f"{nom} {prenom[0]}.")] = canon

    # Alias explicites (noms de balise GPS sans rapport avec le vrai nom) : code + Paramètres.
    for _brut, _vrai in {**ALIAS_NOMS_GPS, **load_gps_name_map()}.items():
        _canon = normalize_name_raw(_vrai)
        if _canon in ref_set:
            alias_to_canon[normalize_name_raw(_brut)] = _canon
            alias_to_canon[normalize_name_raw(" ".join(reversed(str(_brut).split())))] = _canon

    return ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons

def best_from_candidates(raw_clean: str, candidates: List[str], min_score: float = 0.88) -> Tuple[Optional[str], float, Optional[float]]:
    if not candidates:
        return None, 0.0, None

    best_canon = None
    best_score = 0.0
    second = 0.0

    for canon in candidates:
        sc = SequenceMatcher(None, raw_clean, canon).ratio()
        if sc > best_score:
            second = best_score
            best_score = sc
            best_canon = canon
        elif sc > second:
            second = sc

    if best_canon and best_score >= min_score and (best_score - second) >= 0.04:
        return best_canon, best_score, second
    return None, best_score, second


def map_player_name(
    raw_name: str,
    ref_set: Set[str],
    alias_to_canon: Dict[str, str],
    tokenkey_to_canon: Dict[str, str],
    compact_to_canon: Dict[str, str],
    first_to_canons: Dict[str, Set[str]],
    last_to_canons: Dict[str, Set[str]],
    cutoff_fuzzy: float = 0.90,
    cutoff_token: float = 0.92,
    cutoff_single: float = 0.90,
) -> Tuple[str, str, str]:
    if raw_name is None:
        return "", "unmatched", "empty"

    raw = str(raw_name).strip()
    if not raw or raw.upper() in {"NAN", "NONE", "NULL"}:
        return "", "unmatched", "empty"

    cleaned = normalize_name_raw(raw)
    if not cleaned:
        return "", "unmatched", raw

    if cleaned in ref_set:
        return cleaned, "exact", raw

    if cleaned in alias_to_canon:
        return alias_to_canon[cleaned], "alias", raw

    toks = tokens_name(cleaned)
    if toks:
        key = " ".join(sorted(toks))
        if key in tokenkey_to_canon:
            return tokenkey_to_canon[key], "token_set", raw

        best_canon = None
        best_score = 0.0
        for k, canon in tokenkey_to_canon.items():
            sc = SequenceMatcher(None, key, k).ratio()
            if sc > best_score:
                best_score = sc
                best_canon = canon
        if best_canon and best_score >= cutoff_token:
            return best_canon, f"token_fuzzy({best_score:.2f})", raw

    comp = compact_name(cleaned)
    if comp in compact_to_canon:
        return compact_to_canon[comp], "compact", raw

    if toks and len(toks) == 1:
        t = toks[0]
        cand: Set[str] = set()
        cand |= first_to_canons.get(t, set())
        cand |= last_to_canons.get(t, set())

        if not cand:
            keys = list(set(list(first_to_canons.keys()) + list(last_to_canons.keys())))
            near = get_close_matches(t, keys, n=8, cutoff=0.86)
            for nk in near:
                cand |= first_to_canons.get(nk, set())
                cand |= last_to_canons.get(nk, set())

        cand_list = list(cand)
        best, sc, sc2 = best_from_candidates(cleaned, cand_list, min_score=cutoff_single)
        if best:
            return best, f"single_token({sc:.2f})", raw

    best = get_close_matches(cleaned, list(ref_set), n=1, cutoff=cutoff_fuzzy)
    if best:
        return best[0], "fuzzy", raw

    return cleaned, "unmatched", raw


def normalize_players_in_df(
    df: pd.DataFrame,
    cols: List[str],
    ref_set: Set[str],
    alias_to_canon: Dict[str, str],
    tokenkey_to_canon: Dict[str, str],
    compact_to_canon: Dict[str, str],
    first_to_canons: Dict[str, Set[str]],
    last_to_canons: Dict[str, Set[str]],
    filename: str,
    report: List[dict],
    fuzzy_cutoff: float = 0.93,
) -> pd.DataFrame:
    out = df.copy()
    # map_player_name est pure (même entrée → même sortie) mais coûteuse (fuzzy
    # matching difflib) : une même valeur revient des milliers de fois dans un
    # fichier (noms, "PFC", équipes). Sans ce memo, la reconstruction du cache
    # après un sync Drive prenait ~1 min 40 et bloquait le premier affichage.
    _memo: Dict[Tuple[str, str], Tuple[str, str, str]] = {}
    for col in cols:
        if col not in out.columns:
            continue
        new_vals = []
        for v in out[col].tolist():
            _k = (type(v).__name__, str(v))
            if _k not in _memo:
                _memo[_k] = map_player_name(
                    v,
                    ref_set,
                    alias_to_canon,
                    tokenkey_to_canon,
                    compact_to_canon,
                    first_to_canons,
                    last_to_canons,
                    cutoff_fuzzy=fuzzy_cutoff,
                    cutoff_token=0.92,
                    cutoff_single=0.90,
                )
            mapped, status, raw = _memo[_k]
            if status not in {"exact", "alias", "token_set", "compact"} and str(v).strip():
                report.append({"file": filename, "column": col, "raw": raw, "mapped": mapped, "status": status})
            new_vals.append(mapped if looks_like_player(mapped) else v)
        out[col] = new_vals
    return out


# =========================
# PASSERELLES
# =========================
def _passerelle_fmt_date(v) -> str:
    """Convertit n'importe quelle valeur de date en 'dd/mm/yyyy' ou '' si vide."""
    if v is None:
        return ""
    # Timestamp pandas / datetime Python
    if hasattr(v, "strftime"):
        try:
            return v.strftime("%d/%m/%Y")
        except Exception:
            return ""
    s = str(v).strip()
    if not s or s.lower() in ("nan", "none", "nat", ""):
        return ""
    # Format ISO yyyy-mm-dd (pandas lit souvent les dates ainsi)
    if re.match(r"^\d{4}-\d{2}-\d{2}", s):
        try:
            return pd.to_datetime(s).strftime("%d/%m/%Y")
        except Exception:
            pass
    # Format dd/mm/yyyy déjà correct
    if re.match(r"^\d{2}/\d{2}/\d{4}$", s):
        return s
    # Dernier recours : laisser pandas interpréter
    try:
        return pd.to_datetime(s, dayfirst=True).strftime("%d/%m/%Y")
    except Exception:
        return s  # retourner tel quel si vraiment impossible


def _passerelle_clean(v) -> str:
    """Nettoie une valeur : None/NaN/NAT → '', sinon strip."""
    if v is None:
        return ""
    s = str(v).strip()
    return "" if s.lower() in ("nan", "none", "nat", "") else s


def _find_col(df: pd.DataFrame, *candidates: str):
    """Trouve la première colonne correspondant à un des candidats (insensible casse/accents)."""
    col_map = {normalize_str(str(c)): str(c) for c in df.columns}
    # Correspondance exacte normalisée
    for cand in candidates:
        key = normalize_str(cand)
        if key in col_map:
            return col_map[key]
    # Correspondance partielle
    for cand in candidates:
        key = normalize_str(cand)
        for k, orig in col_map.items():
            if key and (key in k or k in key):
                return orig
    return None


@st.cache_data(ttl=600, show_spinner=False)
def load_passerelle_data():
    passerelle_data = {}
    passerelle_file = os.path.join(PASSERELLE_FOLDER, PASSERELLE_FILENAME)
    if not os.path.exists(passerelle_file):
        return passerelle_data
    try:
        df = read_excel_auto(passerelle_file)
        if isinstance(df, dict):
            df = list(df.values())[0] if df else pd.DataFrame()
        if not isinstance(df, pd.DataFrame) or df.empty:
            return passerelle_data

        # Détection flexible des colonnes (gère variations d'intitulé)
        col_nom    = _find_col(df, "Nom", "NOM", "Nom de famille")
        col_prenom = _find_col(df, "Prénom", "Prenom", "PRENOM", "Prénom")
        col_ddn    = _find_col(df,
                        "Date de naissance", "Date naissance",
                        "DateNaissance", "DOB", "Naissance",
                        "Date de Naissance", "date_naissance")
        col_photo  = _find_col(df, "Photo", "PHOTO", "Lien photo")
        col_p1     = _find_col(df, "Poste 1", "Poste1", "Poste principal", "Poste")
        col_p2     = _find_col(df, "Poste 2", "Poste2", "Poste secondaire")
        col_pied   = _find_col(df, "Pied Fort", "Pied", "Pied fort")
        col_taille   = _find_col(df, "Taille", "Taille (cm)", "Height")
        col_obj1     = _find_col(df, "Objectif 1", "Objectifs 1", "Obj1", "Objectif1")
        col_obj2     = _find_col(df, "Objectif 2", "Objectifs 2", "Obj2", "Objectif2")
        col_obj3     = _find_col(df, "Objectif 3", "Objectifs 3", "Obj3", "Objectif3")

        def _get(row, col):
            return row.get(col) if col else None

        for _, row in df.iterrows():
            nom = _passerelle_clean(_get(row, col_nom))
            if not nom:
                continue

            # Clé du dict : "NOM Prénom" (ou juste NOM si pas de prénom)
            prenom = _passerelle_clean(_get(row, col_prenom))
            key = f"{nom} {prenom}".strip() if prenom else nom

            passerelle_data[key] = {
                "Nom":    nom,
                "Prénom": prenom,
                "Photo":  _passerelle_clean(_get(row, col_photo)),
                "Date de naissance": _passerelle_fmt_date(_get(row, col_ddn)),
                "Poste 1":   _passerelle_clean(_get(row, col_p1)),
                "Poste 2":   _passerelle_clean(_get(row, col_p2)),
                "Pied Fort": _passerelle_clean(_get(row, col_pied)),
                "Taille":    _passerelle_clean(_get(row, col_taille)),
                "Objectif 1": _passerelle_clean(_get(row, col_obj1)),
                "Objectif 2": _passerelle_clean(_get(row, col_obj2)),
                "Objectif 3": _passerelle_clean(_get(row, col_obj3)),
            }
    except Exception as e:
        _warn(f"Passerelle: erreur lecture → {e}")
    return passerelle_data



# =========================
# ÉVALUATIONS OBJECTIFS (Google Forms → Google Sheet → CSV)
# =========================
@st.cache_data(ttl=1800, show_spinner=False)
def load_objectifs_evaluations() -> pd.DataFrame:
    """
    Charge le CSV exporté du Google Sheet lié au Google Forms d'évaluation des objectifs.
    Colonnes attendues dans le CSV :
      - Horodateur (timestamp de soumission)
      - Joueuse     (liste déroulante : Nom Prénom de la joueuse)
      - Objectif évalué  (texte de l'objectif, correspondant à Objectif 1/2/3)
      - Note         (entier 1-5)
      - Évaluateur   (optionnel)
    Retourne un DataFrame vide si le fichier n'existe pas encore.
    """
    import os, glob
    os.makedirs(OBJECTIFS_FOLDER, exist_ok=True)

    # Chercher un CSV dans le dossier local
    csv_files = sorted(glob.glob(os.path.join(OBJECTIFS_FOLDER, "*.csv")), reverse=True)
    if not csv_files:
        return pd.DataFrame()

    try:
        df = pd.read_csv(csv_files[0], encoding="utf-8-sig")
        # Normalisation des noms de colonnes (Google Forms génère des en-têtes longs)
        rename_map = {}
        for col in df.columns:
            col_low = col.lower().strip()
            if "joueuse" in col_low or "joueur" in col_low or "nom" in col_low:
                rename_map[col] = "Joueuse"
            elif "objectif" in col_low and "évalué" in col_low:
                rename_map[col] = "Objectif évalué"
            elif "note" in col_low or "évaluation" in col_low or "score" in col_low:
                rename_map[col] = "Note"
            elif "horodateur" in col_low or "timestamp" in col_low:
                rename_map[col] = "Horodateur"
            elif "évaluateur" in col_low or "evaluateur" in col_low or "staff" in col_low:
                rename_map[col] = "Évaluateur"
        df = df.rename(columns=rename_map)

        # Normaliser la colonne Note en numérique
        if "Note" in df.columns:
            df["Note"] = pd.to_numeric(df["Note"], errors="coerce")

        return df
    except Exception as e:
        _warn(f"Évaluations objectifs : erreur lecture CSV → {e}")
        return pd.DataFrame()


# =========================
# PERMISSIONS HELPERS
# =========================
def check_permission(user_profile, required_permission, permissions):
    if user_profile not in permissions:
        return False
    if "all" in permissions[user_profile]["permissions"]:
        return True
    return required_permission in permissions[user_profile]["permissions"]


def get_player_for_profile(profile, permissions):
    if profile in permissions:
        return permissions[profile].get("player", None)
    return None


# =========================
# TEMPS DE JEU (segments Duration)
# =========================
def infer_duration_unit(series: pd.Series) -> str:
    s = pd.to_numeric(series, errors="coerce").dropna()
    if s.empty:
        return "seconds"
    total = s.sum()
    if 30 <= total <= 200:
        return "minutes"
    if 1500 <= total <= 20000:
        return "seconds"
    if s.median() < 10:
        return "seconds"
    return "minutes"


def extract_lineup_from_row(row: pd.Series, available_posts: List[str]) -> Set[str]:
    players = set()
    for poste in available_posts:
        if poste not in row.index:
            continue
        v = row.get(poste, "")
        for cand in split_if_comma(v):
            p = nettoyer_nom_joueuse(str(cand))
            if looks_like_player(p):
                players.add(p)
    return players


@st.cache_data(ttl=1800, show_spinner=False)
def load_temps_jeu_rescue() -> pd.DataFrame:
    """Charge la feuille "SuiviMatch" du fichier de sauvetage temps de jeu
    (TEMPS_JEU_RESCUE_FILENAME) : une ligne par (joueuse, match), utilisée en
    dernier recours quand un CSV tactique n'a ni ligne d'équipe ("PFC"/adversaire)
    ni couple Duration+poste exploitable pour calculer le temps de jeu (cf.
    players_duration_from_player_rows ci-dessous). Colonnes retenues : Player
    (NOM+Prénom canonicalisés comme les "Row" des CSV tactiques), Date,
    Adversaire (brut, pour le matching flou), Temps de jeu (minutes).
    Retourne un DataFrame vide si le fichier est absent — sauvetage optionnel,
    jamais bloquant."""
    path = find_local_file_by_normalized_name(DATA_FOLDER, TEMPS_JEU_RESCUE_FILENAME)
    if not path or not os.path.exists(path):
        return pd.DataFrame()
    try:
        df = read_excel_auto(path, sheet_name="SuiviMatch")
        if isinstance(df, dict):
            df = df.get("SuiviMatch") or (list(df.values())[0] if df else pd.DataFrame())
        needed = {"NOM", "Prénom", "Date", "Adversaire", "Temps de jeu"}
        if not isinstance(df, pd.DataFrame) or df.empty or not needed.issubset(set(df.columns)):
            return pd.DataFrame()
        out = pd.DataFrame()
        out["Player"] = (df["NOM"].fillna("").astype(str) + " " + df["Prénom"].fillna("").astype(str)).map(nettoyer_nom_joueuse)
        out["Date"] = pd.to_datetime(df["Date"], errors="coerce")
        out["Adversaire"] = df["Adversaire"].fillna("").astype(str)
        out["Temps de jeu (en minutes)"] = pd.to_numeric(df["Temps de jeu"], errors="coerce")
        out = out[out["Player"].ne("") & out["Date"].notna() & out["Temps de jeu (en minutes)"].notna()]
        return out.reset_index(drop=True)
    except Exception:
        return pd.DataFrame()


def _temps_jeu_rescue_adv_score(a_raw: str, b_raw: str) -> float:
    """Similarité adversaire pour le sauvetage temps de jeu — variante locale de
    _adv_similarity : gère en plus les ligatures œ/æ (ex. "Paris So Cœur") et
    sépare lettres/chiffres collés (ex. "FC93" vs "FC 93 Bobigny"), deux écarts
    de nommage réels entre les CSV tactiques et le fichier de sauvetage."""
    def _norm(s):
        s = str(s or "").strip()
        s = s.replace("œ", "oe").replace("Œ", "Oe").replace("æ", "ae").replace("Æ", "Ae")
        s = normalize_str(s)
        return re.sub(r"(?<=[a-z])(?=[0-9])|(?<=[0-9])(?=[a-z])", " ", s)
    a, b = _norm(a_raw), _norm(b_raw)
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    if a in b or b in a:
        return 0.85
    ta, tb = set(re.findall(r"[a-z0-9]{2,}", a)), set(re.findall(r"[a-z0-9]{2,}", b))
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / max(len(ta), len(tb))


def get_temps_jeu_rescue_for_match(rescue_df: pd.DataFrame, match_date, adv_label: str) -> pd.DataFrame:
    """Filtre le fichier de sauvetage sur la date exacte du match, puis choisit
    — parmi les candidats de ce jour (plusieurs équipes/catégories du club
    peuvent jouer le même jour) — celui dont l'adversaire ressemble le plus à
    adv_label. Retourne ["Player", "Temps de jeu (en minutes)"], ou un
    DataFrame vide si aucune date ne correspond ou si aucun adversaire de ce
    jour ne dépasse le seuil de similarité minimal."""
    if rescue_df is None or rescue_df.empty or match_date is None or pd.isna(match_date):
        return pd.DataFrame()
    same_day = rescue_df[rescue_df["Date"].dt.date == pd.Timestamp(match_date).date()]
    if same_day.empty:
        return pd.DataFrame()

    scores = same_day["Adversaire"].map(lambda a: _temps_jeu_rescue_adv_score(adv_label, a))
    best_adv, best_score = None, 0.0
    for adv, score in zip(same_day["Adversaire"], scores):
        if score > best_score:
            best_score, best_adv = score, adv
    if best_score < 0.3:
        return pd.DataFrame()

    matched = same_day[same_day["Adversaire"] == best_adv]
    out = matched.groupby("Player", as_index=False)["Temps de jeu (en minutes)"].sum()
    return out


def players_duration_from_player_rows(d2: pd.DataFrame, available_posts: list) -> pd.DataFrame:
    """
    Fallback quand le CSV ne contient PAS de ligne d'équipe (ex: pas de ligne
    "PFC"/"Sarcelles" dans Row) — certains exports Sportscode placent la durée
    et le poste directement sur la ligne de chaque joueuse plutôt que sur une
    ligne d'équipe avec un instant par formation.
    Calcule "Temps de jeu (en minutes)" en sommant la Duration de chaque ligne
    où la joueuse a un poste renseigné.
    """
    if d2 is None or d2.empty or "Duration" not in d2.columns or not available_posts:
        return pd.DataFrame()

    mask = d2["Duration"].notna() & d2[available_posts].notna().any(axis=1)
    rows = d2.loc[mask].copy()
    if rows.empty:
        return pd.DataFrame()

    unit = infer_duration_unit(rows["Duration"])

    def to_seconds(x):
        try:
            x = float(x)
        except Exception:
            return 0.0
        return (x * 60.0 if unit == "minutes" else x) if x > 0 else 0.0

    played_seconds: Dict[str, float] = {}
    for _, row in rows.iterrows():
        player = nettoyer_nom_joueuse(str(row.get("Row", "")))
        if not player:
            continue
        dur_sec = to_seconds(row["Duration"])
        if dur_sec <= 0:
            continue
        played_seconds[player] = played_seconds.get(player, 0.0) + dur_sec

    if not played_seconds:
        return pd.DataFrame()

    df = pd.DataFrame({
        "Player": list(played_seconds.keys()),
        "Temps de jeu (en minutes)": [v / 60.0 for v in played_seconds.values()],
    })
    return df.sort_values("Temps de jeu (en minutes)", ascending=False).reset_index(drop=True)


def players_duration(match: pd.DataFrame, home_team: str, away_team: str) -> pd.DataFrame:
    if match is None or match.empty:
        return pd.DataFrame()

    if "Duration" not in match.columns or "Row" not in match.columns:
        return pd.DataFrame()

    available_posts = [c for c in POST_COLS if c in match.columns]
    if not available_posts:
        return pd.DataFrame()

    m = match.copy()

    home_clean = nettoyer_nom_equipe(home_team)
    away_clean = nettoyer_nom_equipe(away_team)

    m["Row_team"] = m["Row"].astype(str).apply(nettoyer_nom_equipe)
    m = m[m["Row_team"].isin({home_clean, away_clean})].copy()
    if m.empty:
        return pd.DataFrame()

    unit = infer_duration_unit(m["Duration"])

    def to_seconds(x):
        try:
            x = float(x)
        except Exception:
            return 0.0
        if x <= 0:
            return 0.0
        return x * 60.0 if unit == "minutes" else x

    played_seconds: Dict[str, float] = {}

    for _, row in m.iterrows():
        dur_sec = to_seconds(row["Duration"])
        if dur_sec <= 0:
            continue

        lineup = extract_lineup_from_row(row, available_posts)
        if not lineup:
            continue

        for p in lineup:
            played_seconds[p] = played_seconds.get(p, 0.0) + dur_sec

    if not played_seconds:
        return pd.DataFrame()

    df = pd.DataFrame(
        {"Player": list(played_seconds.keys()), "Temps de jeu (en minutes)": [v / 60.0 for v in played_seconds.values()]}
    )
    return df.sort_values("Temps de jeu (en minutes)", ascending=False).reset_index(drop=True)


# =========================
# STATS ACTIONS
# =========================
def players_shots(joueurs):
    if joueurs is None or joueurs.empty or "Row" not in joueurs.columns:
        return pd.DataFrame()

    df = joueurs.copy()

    if "Action" in df.columns:
        mask_shot = df["Action"].astype(str).str.contains("Tir", na=False)
    else:
        mask_shot = pd.Series([False] * len(df), index=df.index)

    df = df[mask_shot].copy()
    if df.empty:
        return pd.DataFrame()

    df["Player"] = df["Row"].astype(str).apply(nettoyer_nom_joueuse)
    df["__shots"] = df["Action"].astype(str).apply(lambda s: s.count("Tir"))

    if "Tir" in df.columns:
        # « But » qualifie un tir cadré : « Tir Cadré, But » (avec Action « Tir, Tir ») = UN tir
        # cadré, pas deux tirs / deux tirs cadrés (Fontainebleau 10/10/2026). Le nombre de tirs
        # suit les issues de la colonne Tir quand elle est renseignée.
        def _issues(c):
            t = [x.strip() for x in str(c).split(",")] if pd.notna(c) else []
            cad, but = t.count("Tir Cadré"), t.count("But")
            cadres = cad + max(0, but - cad)
            return cadres, cadres + t.count("Tir Non Cadré") + t.count("Tir Contré"), but
        _iss = df["Tir"].apply(_issues)
        df["__on_target"] = _iss.str[0]
        df["__shots"] = np.where(_iss.str[1] > 0, _iss.str[1], df["__shots"])
        df["__goals"] = _iss.str[2]
    else:
        df["__on_target"] = 0
        df["__goals"] = 0

    out = (
        df.groupby("Player", as_index=False)
        .agg({"__shots": "sum", "__on_target": "sum", "__goals": "sum"})
        .rename(columns={"__shots": "Tirs", "__on_target": "Tirs cadrés", "__goals": "Buts"})
        .sort_values(by="Tirs", ascending=False)
        .reset_index(drop=True)
    )
    return out


def players_passes(joueurs):
    if joueurs is None or joueurs.empty or "Action" not in joueurs.columns or "Row" not in joueurs.columns:
        return pd.DataFrame()

    short_, long_ = {}, {}
    ok_s, ok_l = {}, {}
    total_, ok_total = {}, {}

    for i in range(len(joueurs)):
        action = joueurs.iloc[i].get("Action", None)
        if not (isinstance(action, str) and "Passe" in action):
            continue

        player = nettoyer_nom_joueuse(str(joueurs.iloc[i].get("Row", "")))
        passe = joueurs.iloc[i].get("Passe", "") if "Passe" in joueurs.columns else ""
        passe = "" if pd.isna(passe) else str(passe)

        is_short = "Courte" in passe
        is_long = "Longue" in passe
        is_ok = "Réussie" in passe

        total_[player] = total_.get(player, 0) + 1
        if is_ok:
            ok_total[player] = ok_total.get(player, 0) + 1

        if is_short:
            short_[player] = short_.get(player, 0) + 1
            if is_ok:
                ok_s[player] = ok_s.get(player, 0) + 1
        elif is_long:
            long_[player] = long_.get(player, 0) + 1
            if is_ok:
                ok_l[player] = ok_l.get(player, 0) + 1

    if not total_:
        return pd.DataFrame()

    players = sorted(total_.keys())
    df = pd.DataFrame(
        {
            "Player": players,
            "Passes courtes": [short_.get(p, 0) for p in players],
            "Passes longues": [long_.get(p, 0) for p in players],
            "Passes réussies (courtes)": [ok_s.get(p, 0) for p in players],
            "Passes réussies (longues)": [ok_l.get(p, 0) for p in players],
            "Passes": [total_.get(p, 0) for p in players],
            "Passes réussies": [ok_total.get(p, 0) for p in players],
        }
    )
    df["Pourcentage de passes réussies"] = np.where(df["Passes"] > 0, (df["Passes réussies"] / df["Passes"]) * 100, 0)
    return df.sort_values(by="Passes", ascending=False).reset_index(drop=True)


def players_assists(joueurs):
    if joueurs is None or joueurs.empty or "Action" not in joueurs.columns or "Row" not in joueurs.columns:
        return pd.DataFrame()

    assists = {}
    for i in range(len(joueurs)):
        action = joueurs.iloc[i].get("Action", None)
        if not (isinstance(action, str) and "Passe" in action):
            continue

        player = nettoyer_nom_joueuse(str(joueurs.iloc[i].get("Row", "")))
        passe = joueurs.iloc[i].get("Passe", "") if "Passe" in joueurs.columns else ""
        passe = "" if pd.isna(passe) else str(passe)

        if "Passe Décisive" in passe:
            assists[player] = assists.get(player, 0) + 1

    if not assists:
        return pd.DataFrame()

    return pd.DataFrame({"Player": list(assists.keys()), "Passes décisives": list(assists.values())})


def players_pass_directions(joueurs):
    if joueurs is None or joueurs.empty:
        return pd.DataFrame()
    if "Action" not in joueurs.columns or "Row" not in joueurs.columns or "Ungrouped" not in joueurs.columns:
        return pd.DataFrame()

    out_cols = [
        "Passes vers l'avant",
        "Passes vers l'avant réussies",
        "Passes vers l'arrière",
        "Passes vers l'arrière réussies",
        "Passes latérales Gauche",
        "Passes latérales Gauche réussies",
        "Passes latérales Droite",
        "Passes latérales Droite réussies",
        "Passes diagonales Gauche",
        "Passes diagonales Gauche réussies",
        "Passes diagonales Droite",
        "Passes diagonales Droite réussies",
    ]

    totals: Dict[str, Dict[str, int]] = {}

    def ensure(p):
        if p not in totals:
            totals[p] = {c: 0 for c in out_cols}

    for i in range(len(joueurs)):
        action = joueurs.iloc[i].get("Action", None)
        if not (isinstance(action, str) and "Passe" in action):
            continue

        player = nettoyer_nom_joueuse(str(joueurs.iloc[i].get("Row", "")))
        if not looks_like_player(player):
            continue

        ung = joueurs.iloc[i].get("Ungrouped", "")
        ung_norm = normalize_str(ung)

        cat_total = None
        cat_ok = None

        if "diago gauche" in ung_norm or "diagonale gauche" in ung_norm:
            cat_total = "Passes diagonales Gauche"
            cat_ok = "Passes diagonales Gauche réussies"
        elif "diago droite" in ung_norm or "diagonale droite" in ung_norm:
            cat_total = "Passes diagonales Droite"
            cat_ok = "Passes diagonales Droite réussies"
        elif "laterale gauche" in ung_norm:
            cat_total = "Passes latérales Gauche"
            cat_ok = "Passes latérales Gauche réussies"
        elif "laterale droite" in ung_norm:
            cat_total = "Passes latérales Droite"
            cat_ok = "Passes latérales Droite réussies"
        elif "arriere" in ung_norm:
            cat_total = "Passes vers l'arrière"
            cat_ok = "Passes vers l'arrière réussies"
        elif "avant" in ung_norm:
            cat_total = "Passes vers l'avant"
            cat_ok = "Passes vers l'avant réussies"

        if not cat_total:
            continue

        ensure(player)
        totals[player][cat_total] += 1

        passe = joueurs.iloc[i].get("Passe", "")
        if isinstance(passe, str) and "Réussie" in passe:
            totals[player][cat_ok] += 1

    if not totals:
        return pd.DataFrame()

    rows = []
    for p, d in totals.items():
        r = {"Player": p}
        r.update(d)
        rows.append(r)

    df = pd.DataFrame(rows)
    for c in out_cols:
        if c not in df.columns:
            df[c] = 0
    return df


def players_dribbles(joueurs):
    if joueurs is None or joueurs.empty or "Action" not in joueurs.columns or "Row" not in joueurs.columns:
        return pd.DataFrame()
    drb, drb_ok = {}, {}
    for i in range(len(joueurs)):
        action = joueurs.iloc[i].get("Action", None)
        if isinstance(action, str) and "Dribble" in action:
            player = nettoyer_nom_joueuse(str(joueurs.iloc[i].get("Row", "")))
            drb[player] = drb.get(player, 0) + action.count("Dribble")
            status = joueurs.iloc[i].get("Dribble", None) if "Dribble" in joueurs.columns else None
            if isinstance(status, str) and "Réussi" in status:
                drb_ok[player] = drb_ok.get(player, 0) + status.count("Réussi")
    if not drb:
        return pd.DataFrame()
    df = pd.DataFrame({"Player": list(drb.keys()), "Dribbles": list(drb.values()), "Dribbles réussis": [drb_ok.get(p, 0) for p in drb]})
    df["Pourcentage de dribbles réussis"] = (df["Dribbles réussis"] / df["Dribbles"] * 100).fillna(0)
    return df.sort_values(by="Dribbles", ascending=False).reset_index(drop=True)


def players_defensive_duels(joueurs):
    if joueurs is None or joueurs.empty or "Action" not in joueurs.columns or "Row" not in joueurs.columns:
        return pd.DataFrame()
    duels, ok, faults = {}, {}, {}
    duels_col = "Duel défensifs" if "Duel défensifs" in joueurs.columns else ("Duel défensif" if "Duel défensif" in joueurs.columns else None)
    for i in range(len(joueurs)):
        action = joueurs.iloc[i].get("Action", None)
        if isinstance(action, str) and "Duel défensif" in action:
            player = nettoyer_nom_joueuse(str(joueurs.iloc[i].get("Row", "")))
            duels[player] = duels.get(player, 0) + action.count("Duel défensif")
            if duels_col:
                status = joueurs.iloc[i].get(duels_col, None)
                if isinstance(status, str):
                    if "Gagné" in status:
                        ok[player] = ok.get(player, 0) + status.count("Gagné")
                    if "Faute" in status:
                        faults[player] = faults.get(player, 0) + status.count("Faute")
    if not duels:
        return pd.DataFrame()
    df = pd.DataFrame({"Player": list(duels.keys()), "Duels défensifs": list(duels.values()), "Duels défensifs gagnés": [ok.get(p, 0) for p in duels], "Fautes": [faults.get(p, 0) for p in duels]})
    df["Pourcentage de duels défensifs gagnés"] = (df["Duels défensifs gagnés"] / df["Duels défensifs"] * 100).fillna(0)
    return df.sort_values(by="Duels défensifs", ascending=False).reset_index(drop=True)


def players_interceptions(joueurs):
    if joueurs is None or joueurs.empty or "Action" not in joueurs.columns or "Row" not in joueurs.columns:
        return pd.DataFrame()
    inter = {}
    for i in range(len(joueurs)):
        action = joueurs.iloc[i].get("Action", None)
        if isinstance(action, str) and "Interception" in action:
            player = nettoyer_nom_joueuse(str(joueurs.iloc[i].get("Row", "")))
            inter[player] = inter.get(player, 0) + action.count("Interception")
    if not inter:
        return pd.DataFrame()
    return pd.DataFrame({"Player": list(inter.keys()), "Interceptions": list(inter.values())}).sort_values(by="Interceptions", ascending=False).reset_index(drop=True)


def players_ball_losses(joueurs):
    if joueurs is None or joueurs.empty or "Action" not in joueurs.columns or "Row" not in joueurs.columns:
        return pd.DataFrame()
    losses = {}
    for i in range(len(joueurs)):
        action = joueurs.iloc[i].get("Action", None)
        if isinstance(action, str) and "Perte de balle" in action:
            player = nettoyer_nom_joueuse(str(joueurs.iloc[i].get("Row", "")))
            losses[player] = losses.get(player, 0) + action.count("Perte de balle")
    if not losses:
        return pd.DataFrame()
    return pd.DataFrame({"Player": list(losses.keys()), "Pertes de balle": list(losses.values())}).sort_values(by="Pertes de balle", ascending=False).reset_index(drop=True)


def creativity_helpers_from_events(joueurs: pd.DataFrame) -> pd.DataFrame:
    if joueurs is None or joueurs.empty or "Row" not in joueurs.columns:
        return pd.DataFrame()

    d = joueurs.copy()
    d["Player"] = d["Row"].astype(str).apply(nettoyer_nom_joueuse)

    total_passes = pd.Series(dtype=float)
    last_third = pd.Series(dtype=float)
    assists = pd.Series(dtype=float)

    if "Action" in d.columns and "Passe" in d.columns:
        mask_p = d["Action"].astype(str).str.contains("Passe", na=False)
        passe_txt = d.loc[mask_p, "Passe"].astype(str).fillna("")
        player_p = d.loc[mask_p, "Player"]

        total_passes = passe_txt.str.strip().ne("").groupby(player_p).sum().astype(float)
        last_third = passe_txt.str.count("Passe dans dernier 1/3").groupby(player_p).sum().astype(float)
        assists = passe_txt.str.count("Passe Décisive").groupby(player_p).sum().astype(float)

    deseq = pd.Series(dtype=float)
    team_total = 0.0
    if "Création de Deséquilibre" in d.columns:
        filled = d["Création de Deséquilibre"].notna() & d["Création de Deséquilibre"].astype(str).str.strip().ne("")
        deseq = filled.groupby(d["Player"]).sum().astype(float)
        team_total = float(filled.sum())

    players = sorted(set(d["Player"].dropna().unique().tolist()))
    out = pd.DataFrame({"Player": players})
    out["__total_passes"] = out["Player"].map(total_passes).fillna(0.0).astype(float)
    out["__last_third"] = out["Player"].map(last_third).fillna(0.0).astype(float)
    out["__assists"] = out["Player"].map(assists).fillna(0.0).astype(float)
    out["__deseq"] = out["Player"].map(deseq).fillna(0.0).astype(float)
    out["__team_deseq_total"] = team_total
    return out


# =========================
# METRICS / KPI / POSTES
# =========================
def create_metrics(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    required_cols = {
        "Timing": ["Duels défensifs", "Fautes"],
        "Force physique": ["Duels défensifs", "Duels défensifs gagnés"],
        "Intelligence tactique": ["Interceptions"],
        "Technique 1": ["Passes"],
        "Technique 2": ["Passes courtes", "Passes réussies (courtes)"],
        "Technique 3": ["Passes longues", "Passes réussies (longues)"],
        "Explosivité": ["Dribbles", "Dribbles réussis"],
        "Prise de risque": ["Dribbles"],
        "Précision": ["Tirs", "Tirs cadrés"],
        "Sang-froid": ["Tirs"],
    }

    for metric, cols in required_cols.items():
        if not all(c in df.columns for c in cols):
            continue

        if metric == "Timing":
            df[metric] = np.where(df[cols[0]] > 0, (df[cols[0]] - df.get(cols[1], 0)) / df[cols[0]], 0)
        elif metric == "Force physique":
            df[metric] = np.where(df[cols[0]] > 0, df.get(cols[1], 0) / df[cols[0]], 0)
        elif metric in ["Intelligence tactique", "Technique 1", "Prise de risque", "Sang-froid"]:
            mmax = pd.to_numeric(df[cols[0]], errors="coerce").max()
            df[metric] = np.where(df[cols[0]] > 0, df[cols[0]] / mmax, 0) if (mmax is not None and mmax > 0) else 0
        else:
            df[metric] = np.where(df[cols[0]] > 0, df.get(cols[1], 0) / df[cols[0]], 0)

    def _series_or_zeros(col: str) -> pd.Series:
        if col in df.columns:
            return pd.to_numeric(df[col], errors="coerce").fillna(0)
        return pd.Series(0, index=df.index, dtype=float)

    total_passes = _series_or_zeros("__total_passes")
    last_third = _series_or_zeros("__last_third")
    assists = _series_or_zeros("__assists")
    deseq = _series_or_zeros("__deseq")
    team_total = _series_or_zeros("__team_deseq_total")

    denom = total_passes.replace(0, np.nan)
    df["Créativité 1"] = ((last_third + 2 * assists) / denom * 100).fillna(0)

    denom_team = team_total.replace(0, np.nan)
    df["Créativité 2"] = (deseq / denom_team * 100).fillna(0)

    to_rank = list(required_cols.keys()) + ["Créativité 1", "Créativité 2"]
    for metric in to_rank:
        if metric in df.columns:
            df[metric] = (pd.to_numeric(df[metric], errors="coerce").rank(pct=True) * 100).fillna(0)

    return df


def create_kpis(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    out = df.copy()

    if "Timing" in out.columns and "Force physique" in out.columns:
        out["Rigueur"] = (out["Timing"] + out["Force physique"]) / 2
    if "Intelligence tactique" in out.columns:
        out["Récupération"] = out["Intelligence tactique"]

    tech = [m for m in ["Technique 1", "Technique 2", "Technique 3"] if m in out.columns]
    if tech:
        out["Distribution"] = out[tech].mean(axis=1)

    if "Explosivité" in out.columns and "Prise de risque" in out.columns:
        out["Percussion"] = (out["Explosivité"] + out["Prise de risque"]) / 2

    if "Précision" in out.columns and "Sang-froid" in out.columns:
        out["Finition"] = (out["Précision"] + out["Sang-froid"]) / 2

    if "Créativité 1" in out.columns and "Créativité 2" in out.columns:
        out["Créativité"] = (out["Créativité 1"] + out["Créativité 2"]) / 2

    return out


def create_poste(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    out = df.copy()
    required = ["Rigueur", "Récupération", "Distribution", "Percussion", "Finition"]
    if not all(k in out.columns for k in required):
        return out

    out["Défenseur central"] = (
        out["Rigueur"] * 5 + out["Récupération"] * 5 + out["Distribution"] * 5 + out["Percussion"] * 1 + out["Finition"] * 1
    ) / 17
    out["Défenseur latéral"] = (
        out["Rigueur"] * 3 + out["Récupération"] * 3 + out["Distribution"] * 3 + out["Percussion"] * 3 + out["Finition"] * 3
    ) / 15
    out["Milieu défensif"] = (
        out["Rigueur"] * 4 + out["Récupération"] * 4 + out["Distribution"] * 4 + out["Percussion"] * 2 + out["Finition"] * 2
    ) / 16
    out["Milieu relayeur"] = (
        out["Rigueur"] * 3 + out["Récupération"] * 3 + out["Distribution"] * 3 + out["Percussion"] * 3 + out["Finition"] * 3
    ) / 15
    out["Milieu offensif"] = (
        out["Rigueur"] * 2 + out["Récupération"] * 2 + out["Distribution"] * 2 + out["Percussion"] * 4 + out["Finition"] * 4
    ) / 14
    out["Attaquant"] = (
        out["Rigueur"] * 1 + out["Récupération"] * 1 + out["Distribution"] * 1 + out["Percussion"] * 5 + out["Finition"] * 5
    ) / 13

    return out


# ─── APL (Arkema Première Ligue) — Parsing CSV format Sportscode ─────────────

# Mapping profil Row → code poste EDF
_APL_PROFIL_TO_POSTE = {
    "Gardienne":           "Gardienne",
    "Défenseure centrale": "Défenseure centrale",
    "Défenseure latérale": "Défenseure latérale",
    "Milieux axiale":      "Milieux axiale",
    "Milieux offensive":   "Milieux offensive",
    "Attaquante":          "Attaquante",
}

def parse_apl_csv(df_raw: pd.DataFrame) -> pd.DataFrame:
    """Parse un CSV Sportscode APL (format identique aux fichiers U19/EDF)
    et retourne un DataFrame avec les mêmes colonnes que create_metrics attend,
    agrégé par profil de poste (moyenne sur les n joueuses du profil).
    
    Colonnes produites :
      Player, Poste, Passes, Passes courtes, Passes longues,
      Passes réussies, Passes réussies (courtes), Passes réussies (longues),
      Duels défensifs, Duels défensifs gagnés, Fautes,
      Dribbles, Dribbles réussis, Interceptions,
      Tirs, Tirs cadrés, Buts,
      __total_passes, __last_third, __assists, __deseq, __team_deseq_total
    """
    import re as _re

    def _parse_multi(val):
        if pd.isna(val): return []
        return [v.strip() for v in str(val).split(',') if v.strip()]

    # Profil de base = Row sans suffixe numérique
    df_raw = df_raw.copy()
    df_raw['_profil'] = df_raw['Row'].apply(
        lambda r: _re.sub(r'\s*\d+$', '', str(r)).strip()
    )

    # Calculer stats par Row individuel (= une joueuse)
    player_stats = {}
    team_deseq_total = 0

    for row_name, grp in df_raw.groupby('Row'):
        profil = _re.sub(r'\s*\d+$', '', row_name).strip()
        poste  = _APL_PROFIL_TO_POSTE.get(profil, profil)

        s = dict(
            profil=profil, poste=poste,
            passes=0, passes_courtes=0, passes_longues=0,
            passes_ok=0, passes_ok_courtes=0, passes_ok_longues=0,
            passes_last_third=0, passes_decisives=0,
            duels=0, duels_ok=0, fautes=0,
            dribbles=0, dribbles_ok=0,
            interceptions=0,
            tirs=0, tirs_cadres=0, buts=0,
            deseq=0,
        )

        for _, row in grp.iterrows():
            actions  = _parse_multi(row.get('Action'))
            passes   = _parse_multi(row.get('Passe'))
            duels    = _parse_multi(row.get('Duel défensifs'))
            dribbles = _parse_multi(row.get('Dribble'))
            tirs     = _parse_multi(row.get('Tir'))

            if 'Passe' in actions:
                s['passes'] += 1
                est_ok = 'Réussie' in passes
                if est_ok: s['passes_ok'] += 1
                if 'Courte' in passes:
                    s['passes_courtes'] += 1
                    if est_ok: s['passes_ok_courtes'] += 1
                if 'Longue' in passes:
                    s['passes_longues'] += 1
                    if est_ok: s['passes_ok_longues'] += 1
                if 'Passe dans dernier 1/3' in passes:
                    s['passes_last_third'] += 1
                if 'Passe Décisive' in passes:
                    s['passes_decisives'] += 1

            if 'Duel défensif' in actions:
                s['duels'] += 1
                if 'Gagné' in duels: s['duels_ok'] += 1
                if 'Faute' in duels: s['fautes'] += 1

            if dribbles or 'Dribble' in actions:
                s['dribbles'] += 1
                if 'Réussi' in dribbles: s['dribbles_ok'] += 1

            if 'Interception' in actions:
                s['interceptions'] += 1

            if tirs or 'Tir' in actions:
                s['tirs'] += 1
                if 'Tir Cadré' in tirs: s['tirs_cadres'] += 1
                if 'But' in tirs: s['buts'] += 1

            if pd.notna(row.get('Création de Deséquilibre')):
                s['deseq'] += 1
                team_deseq_total += 1

        player_stats[row_name] = s

    if team_deseq_total == 0:
        team_deseq_total = 1  # éviter division par zéro

    # Agréger par profil_base → moyenne
    from collections import defaultdict
    profil_groups = defaultdict(list)
    for row_name, s in player_stats.items():
        profil_groups[s['profil']].append(s)

    rows_out = []
    for profil, players in profil_groups.items():
        n = len(players)
        def _avg(k): return sum(p[k] for p in players) / n
        def _sum(k): return sum(p[k] for p in players)

        # Ratios calculés par joueuse individuelle (scale-invariant)
        # → comparables avec pfc_kpi quelle que soit la durée du match
        def _ratio(num_k, den_k):
            vals = [p[num_k]/p[den_k]*100 for p in players if p[den_k] > 0]
            return np.mean(vals) if vals else np.nan

        poste = _APL_PROFIL_TO_POSTE.get(profil, profil)
        rows_out.append({
            'Player':                       f"{profil} (APL)",
            'Poste':                        poste,
            # Colonnes brutes — pour create_metrics
            'Passes':                       _avg('passes'),
            'Passes courtes':               _avg('passes_courtes'),
            'Passes longues':               _avg('passes_longues'),
            'Passes réussies':              _avg('passes_ok'),
            'Passes réussies (courtes)':    _avg('passes_ok_courtes'),
            'Passes réussies (longues)':    _avg('passes_ok_longues'),
            'Duels défensifs':              _avg('duels'),
            'Duels défensifs gagnés':       _avg('duels_ok'),
            'Fautes':                       _avg('fautes'),
            'Dribbles':                     _avg('dribbles'),
            'Dribbles réussis':             _avg('dribbles_ok'),
            'Interceptions':                _avg('interceptions'),
            'Tirs':                         _avg('tirs'),
            'Tirs cadrés':                  _avg('tirs_cadres'),
            'Buts':                         _avg('buts'),
            # Ratios (scale-invariant — comparables entre APL et pfc_kpi)
            'APL_pct_passes_ok':            _ratio('passes_ok', 'passes'),
            'APL_pct_passes_courtes_ok':    _ratio('passes_ok_courtes', 'passes_courtes'),
            'APL_pct_passes_longues_ok':    _ratio('passes_ok_longues', 'passes_longues'),
            'APL_pct_duels_ok':             _ratio('duels_ok', 'duels'),
            'APL_pct_dribbles_ok':          _ratio('dribbles_ok', 'dribbles'),
            'APL_pct_tirs_cadres':          _ratio('tirs_cadres', 'tirs'),
            'APL_interceptions_p90':        _avg('interceptions'),  # nb absolu gardé tel quel
            # Colonnes créativité
            '__total_passes':               _avg('passes'),
            '__last_third':                 _avg('passes_last_third'),
            '__assists':                    _avg('passes_decisives'),
            '__deseq':                      _avg('deseq'),
            '__team_deseq_total':           team_deseq_total / n,
        })

    return pd.DataFrame(rows_out)


@st.cache_data(ttl=1800, show_spinner=False)
def load_apl_files_raw() -> pd.DataFrame:
    """Charge tous les CSV APL et retourne les lignes individuelles par match
    (non agrégées) pour permettre le calcul de Z-scores avec variance réelle."""
    import glob as _glob

    candidates = _glob.glob(os.path.join(DATA_FOLDER, "Indiv_*.csv")) + \
                 _glob.glob(os.path.join(DATA_FOLDER, "APL_*.csv")) + \
                 _glob.glob(os.path.join(DATA_FOLDER, "apl_*.csv"))

    if not candidates:
        return pd.DataFrame()

    all_dfs = []
    for path in candidates:
        try:
            raw = read_csv_auto(path)
            if 'Row' not in raw.columns or 'Action' not in raw.columns:
                continue
            apl_rows = {'Gardienne','Défenseure centrale','Défenseure latérale',
                        'Milieux axiale','Milieux offensive','Attaquante'}
            rows_found = set(raw['Row'].dropna().apply(
                lambda r: re.sub(r'\s*\d+$', '', str(r)).strip()
            ).unique())
            if not rows_found & apl_rows:
                continue
            # Parser sans agréger → une ligne par joueuse par match
            parsed = parse_apl_csv_individual(raw)
            if not parsed.empty:
                all_dfs.append(parsed)
        except Exception as e:
            _warn(f"APL raw: impossible de lire {os.path.basename(path)} → {e}")

    if not all_dfs:
        return pd.DataFrame()

    return pd.concat(all_dfs, ignore_index=True)


def parse_apl_csv_individual(df_raw: pd.DataFrame) -> pd.DataFrame:
    """Parse un CSV APL et retourne une ligne par (profil, match) sans agréger."""
    rows_out = []
    profils_found = set()

    for _, row in df_raw.iterrows():
        raw_row = str(row.get('Row', '')).strip()
        profil = re.sub(r'\s*\d+$', '', raw_row).strip()
        if profil not in {'Gardienne','Défenseure centrale','Défenseure latérale',
                          'Milieux axiale','Milieux offensive','Attaquante'}:
            continue
        profils_found.add(profil)

    if not profils_found:
        return pd.DataFrame()

    # Grouper par profil, puis prendre chaque action comme une observation
    for profil in profils_found:
        mask = df_raw['Row'].apply(lambda r: re.sub(r'\s*\d+$', '', str(r)).strip()) == profil
        sub = df_raw[mask].copy()
        if sub.empty:
            continue

        def _val(col):
            if col not in sub.columns: return np.nan
            return pd.to_numeric(sub[col], errors='coerce').sum()

        poste = _APL_PROFIL_TO_POSTE.get(profil, profil)
        rows_out.append({
            'Player': f"{profil} (APL)",
            'Poste': poste,
            'Passes':                    _val('passes') if 'passes' in sub.columns else np.nan,
            'Passes courtes':            _val('passes_courtes') if 'passes_courtes' in sub.columns else np.nan,
            'Passes longues':            _val('passes_longues') if 'passes_longues' in sub.columns else np.nan,
            'Passes réussies':           _val('passes_ok') if 'passes_ok' in sub.columns else np.nan,
            'Passes réussies (courtes)': _val('passes_ok_courtes') if 'passes_ok_courtes' in sub.columns else np.nan,
            'Passes réussies (longues)': _val('passes_ok_longues') if 'passes_ok_longues' in sub.columns else np.nan,
            'Duels défensifs':           _val('duels') if 'duels' in sub.columns else np.nan,
            'Duels défensifs gagnés':    _val('duels_ok') if 'duels_ok' in sub.columns else np.nan,
            'Fautes':                    _val('fautes') if 'fautes' in sub.columns else np.nan,
            'Dribbles':                  _val('dribbles') if 'dribbles' in sub.columns else np.nan,
            'Dribbles réussis':          _val('dribbles_ok') if 'dribbles_ok' in sub.columns else np.nan,
            'Interceptions':             _val('interceptions') if 'interceptions' in sub.columns else np.nan,
            'Tirs':                      _val('tirs') if 'tirs' in sub.columns else np.nan,
            'Tirs cadrés':               _val('tirs_cadres') if 'tirs_cadres' in sub.columns else np.nan,
        })

    return pd.DataFrame(rows_out)


def load_apl_files() -> pd.DataFrame:
    # Corps resté orphelin après le return de parse_apl_csv_individual depuis le commit
    # fd3b884 (11/05/2026) : collect_data appelait une fonction inexistante → APL absent.
    """Charge tous les CSV APL depuis data/ et retourne un DataFrame
    agrégé par profil de poste (moyenne toutes joueuses, tous matchs).
    Compatible avec create_metrics / create_kpis / create_poste.
    """
    import glob as _glob

    candidates = _glob.glob(os.path.join(DATA_FOLDER, "Indiv_*.csv")) + \
                 _glob.glob(os.path.join(DATA_FOLDER, "APL_*.csv")) + \
                 _glob.glob(os.path.join(DATA_FOLDER, "apl_*.csv"))

    if not candidates:
        return pd.DataFrame()

    all_dfs = []
    for path in candidates:
        try:
            raw = read_csv_auto(path)
            if 'Row' not in raw.columns or 'Action' not in raw.columns:
                continue
            # Vérifier que c'est un fichier APL/Pro (pas U19)
            # Heuristique : Row contient "Défenseure" ou "Gardienne" ou "Milieux" ou "Attaquante"
            apl_rows = {'Gardienne','Défenseure centrale','Défenseure latérale',
                        'Milieux axiale','Milieux offensive','Attaquante'}
            rows_found = set(raw['Row'].dropna().apply(
                lambda r: re.sub(r'\s*\d+$', '', str(r)).strip()
            ).unique())
            if not rows_found & apl_rows:
                continue
            all_dfs.append(parse_apl_csv(raw))
        except Exception as e:
            _warn(f"APL: impossible de lire {os.path.basename(path)} → {e}")

    if not all_dfs:
        return pd.DataFrame()

    # Agréger tous les matchs : moyenne par Poste sur tous les fichiers
    combined = pd.concat(all_dfs, ignore_index=True)
    num_cols = combined.select_dtypes(include='number').columns.tolist()
    agg = combined.groupby('Poste')[num_cols].mean().reset_index()
    # Reconstruire Player label
    poste_to_profil = {v: k for k, v in _APL_PROFIL_TO_POSTE.items()}
    agg['Player'] = agg['Poste'].map(poste_to_profil).fillna(agg['Poste']).apply(
        lambda x: f"{x} (APL)"
    )
    return agg
def create_data(match, joueurs, is_edf, home_team=None, away_team=None, duration_df=None):
    if is_edf:
        if "Player" not in joueurs.columns or "Temps de jeu" not in joueurs.columns or "Poste" not in joueurs.columns:
            return pd.DataFrame()
        df_duration = pd.DataFrame(
            {
                "Player": joueurs["Player"].apply(nettoyer_nom_joueuse),
                "Temps de jeu (en minutes)": pd.to_numeric(joueurs["Temps de jeu"], errors="coerce").fillna(0),
                "Poste": joueurs["Poste"],
            }
        )
        dfs = [df_duration]
    elif duration_df is not None and not duration_df.empty:
        # Fallback : durée calculée directement depuis les lignes joueuses
        # (format CSV sans ligne d'équipe — cf. _bg_sync fix Sarcelles U18)
        dfs = [duration_df]
    else:
        if not home_team or not away_team:
            return pd.DataFrame()
        df_duration = players_duration(match, home_team=home_team, away_team=away_team)
        dfs = [df_duration]

    for func in [
        players_shots,
        players_passes,
        players_assists,
        players_pass_directions,
        players_dribbles,
        players_defensive_duels,
        players_interceptions,
        players_ball_losses,
    ]:
        try:
            res = func(joueurs)
            if res is not None and not res.empty:
                dfs.append(res)
        except Exception:
            pass

    valid = []
    for d in dfs:
        if d is not None and not d.empty and "Player" in d.columns:
            dd = d.copy()
            dd["Player"] = dd["Player"].apply(nettoyer_nom_joueuse)
            valid.append(dd)

    if not valid:
        return pd.DataFrame()

    df = valid[0]
    for other in valid[1:]:
        df = df.merge(other, on="Player", how="outer")

    df.fillna(0, inplace=True)

    try:
        ch = creativity_helpers_from_events(joueurs)
        if ch is not None and not ch.empty:
            df = df.merge(ch, on="Player", how="left")
    except Exception:
        ch = None

    for c in ["__total_passes", "__last_third", "__assists", "__deseq", "__team_deseq_total"]:
        if c not in df.columns:
            df[c] = 0
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0)

    df = df[(df.iloc[:, 1:] != 0).any(axis=1)]

    if "Temps de jeu (en minutes)" in df.columns:
        df = df[df["Temps de jeu (en minutes)"] >= 10]

    df = create_metrics(df)
    df = create_kpis(df)
    df = create_poste(df)
    return df


def filter_data_by_player(df, player_name):
    if not player_name or df is None or df.empty or "Player" not in df.columns:
        return df
    pn = nettoyer_nom_joueuse(player_name)
    tmp = df.copy()
    tmp["Player_clean"] = tmp["Player"].apply(nettoyer_nom_joueuse)
    out = tmp[tmp["Player_clean"] == pn].copy()
    out.drop(columns=["Player_clean"], inplace=True, errors="ignore")
    return out


def prepare_comparison_data(df, player_name, selected_matches=None):
    if df is None or df.empty or "Player" not in df.columns:
        return pd.DataFrame()
    pn = nettoyer_nom_joueuse(player_name)
    tmp = df.copy()
    tmp["Player_clean"] = tmp["Player"].apply(nettoyer_nom_joueuse)
    filtered = tmp[tmp["Player_clean"] == pn].copy()
    if selected_matches and "Adversaire" in filtered.columns:
        filtered = filtered[filtered["Adversaire"].isin(selected_matches)]
    if filtered.empty:
        return pd.DataFrame()

    aggregated = (
        filtered.groupby("Player")
        .agg({"Temps de jeu (en minutes)": "sum", "Buts": "sum"})
        .join(
            filtered.groupby("Player")
            .mean(numeric_only=True)
            .drop(columns=["Temps de jeu (en minutes)", "Buts"], errors="ignore")
        )
        .reset_index()
    )

    return safe_int_numeric_only(aggregated)


def prepare_combined_ranking(player_df: pd.DataFrame,
                              ref_df: pd.DataFrame,
                              player_label: str,
                              ref_label: str) -> pd.DataFrame:
    """
    Comparaison Z-score : positionne la joueuse PFC par rapport aux standards APL/EDF.

    Méthode :
    1. Calculer les ratios bruts sur la joueuse PFC et sur chaque ligne APL.
    2. Calculer mean et std sur les lignes APL (distribution de référence).
    3. Z-score joueuse = (ratio_joueuse - mean_apl) / std_apl
    4. Normaliser sur 0-100 : z_norm = clip((z + 3) / 6 * 100, 0, 100)
       → Z=0 (= moyenne APL) donne 50/100
       → Z=+3 (très au-dessus) donne 100/100
       → Z=-3 (très en dessous) donne 0/100
    5. La ligne de référence APL est fixée à 50 (= sa moyenne par définition).

    Interprétation : score > 50 = au-dessus de la moyenne APL sur cette métrique.
    """
    # ── Définition des métriques comparables ──────────────────────────────
    _RATIO_DEFS = {
        "Timing":           lambda r: _safe_ratio(r, "Duels défensifs", fautes_col="Fautes"),
        "Force physique":   lambda r: _safe_ratio(r, "Duels défensifs gagnés", "Duels défensifs"),
        "Intelligence tactique": lambda r: _safe_ratio(r, "Passes réussies", "Passes"),
        "Technique 1":      lambda r: _safe_ratio(r, "Passes réussies (courtes)", "Passes courtes"),
        "Technique 2":      lambda r: _safe_ratio(r, "Passes réussies (longues)", "Passes longues"),
        "Technique 3":      lambda r: _safe_ratio(r, "Dribbles réussis", "Dribbles"),
        "Explosivité":      lambda r: _safe_ratio(r, "Dribbles réussis", "Dribbles"),
        "Précision":        lambda r: _safe_ratio(r, "Tirs cadrés", "Tirs"),
        "Sang-froid":       lambda r: _safe_vol(r, "Interceptions"),
        "Prise de risque":  lambda r: _safe_vol(r, "Passes"),
    }

    def _safe_ratio(row, num_col, den_col=None, fautes_col=None):
        def _g(col):
            if col is None or col not in row.index: return None
            v = pd.to_numeric(row.get(col), errors="coerce")
            return float(v) if pd.notna(v) else None
        if fautes_col:
            d = _g(num_col); f = _g(fautes_col) or 0
            return (d - f) / d if (d and d > 0) else np.nan
        n = _g(num_col); d = _g(den_col) if den_col else None
        return n / d if (n is not None and d and d > 0) else np.nan

    def _safe_vol(row, col):
        if col not in row.index: return np.nan
        v = pd.to_numeric(row.get(col), errors="coerce")
        return float(v) if pd.notna(v) else np.nan

    if player_df is None or player_df.empty or ref_df is None or ref_df.empty:
        return pd.DataFrame()

    # ── Calculer les ratios bruts ─────────────────────────────────────────
    def _compute_ratios(df):
        rows = []
        for _, row in df.iterrows():
            d = {"Player": row.get("Player", "?")}
            for name, fn in _RATIO_DEFS.items():
                try: d[name] = fn(row)
                except: d[name] = np.nan
            rows.append(d)
        return pd.DataFrame(rows)

    pfc_ratios = _compute_ratios(player_df)
    ref_ratios = _compute_ratios(ref_df)

    # Colonnes avec données suffisantes dans les deux datasets
    ratio_cols = [c for c in _RATIO_DEFS.keys()
                  if c in pfc_ratios.columns and c in ref_ratios.columns
                  and pfc_ratios[c].notna().any() and ref_ratios[c].notna().any()]
    if len(ratio_cols) < 3:
        return pd.DataFrame()

    # ── Z-score : normaliser la joueuse par rapport à la distribution APL ─
    apl_means = ref_ratios[ratio_cols].mean()
    apl_stds  = ref_ratios[ratio_cols].std().replace(0, np.nan)

    player_vals = pfc_ratios[ratio_cols].mean()  # moyenne si plusieurs matchs

    # Z-score → normalisation 0-100 (Z=0→50, Z=±3→0/100)
    z_scores = (player_vals - apl_means) / apl_stds
    player_norm = ((z_scores + 3) / 6 * 100).clip(0, 100)

    # Ligne joueuse
    player_row = player_norm.copy()
    player_row["Player"] = player_label

    # Ligne référence APL = 50 partout (= sa propre moyenne par définition du Z-score)
    ref_row = pd.Series({c: 50.0 for c in ratio_cols})
    ref_row["Player"] = ref_label

    result = pd.DataFrame([
        {**{"Player": player_label}, **player_norm.to_dict()},
        {**{"Player": ref_label},    **ref_row.to_dict()},
    ])
    return result.reset_index(drop=True)


def aggregate_player_stats(df: pd.DataFrame) -> pd.DataFrame:
    """Agrège les stats d'une joueuse (moyenne pondérée par temps de jeu)."""
    if df is None or df.empty:
        return pd.DataFrame()

    sum_cols = ["Temps de jeu (en minutes)", "Buts"]
    existing_sum = [c for c in sum_cols if c in df.columns]

    mean_df = df.mean(numeric_only=True)
    agg = mean_df.to_frame().T

    for c in existing_sum:
        if c in df.columns:
            agg[c] = df[c].sum()

    if "Player" in df.columns:
        agg.insert(0, "Player", df["Player"].iloc[0])

    return safe_int_numeric_only(agg)


# =========================
# AGRÉGATION GLOBALE (export)
# =========================
def aggregate_global_players(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty or "Player" not in df.columns:
        return pd.DataFrame()

    d = df.copy()
    if "Temps de jeu (en minutes)" not in d.columns:
        d["Temps de jeu (en minutes)"] = 0.0

    meta_cols = {"Player", "Adversaire", "Journée", "Catégorie", "Date", "Saison"}

    score_cols = {
        "Timing", "Force physique", "Intelligence tactique",
        "Technique 1", "Technique 2", "Technique 3",
        "Explosivité", "Prise de risque", "Précision", "Sang-froid",
        "Créativité 1", "Créativité 2",
        "Rigueur", "Récupération", "Distribution", "Percussion", "Finition", "Créativité",
        "Défenseur central", "Défenseur latéral", "Milieu défensif", "Milieu relayeur", "Milieu offensif", "Attaquant",
    }

    minutes = pd.to_numeric(d["Temps de jeu (en minutes)"], errors="coerce").fillna(0.0)
    w = minutes.replace(0, np.nan)

    num_cols = [c for c in d.columns if c not in meta_cols and pd.api.types.is_numeric_dtype(d[c])]
    count_cols = [c for c in num_cols if c not in score_cols and "Pourcentage" not in c and c != "Temps de jeu (en minutes)"]

    for c in count_cols:
        d[c] = pd.to_numeric(d[c], errors="coerce").fillna(0.0) * minutes / 90.0

    def wavg(s):
        s = pd.to_numeric(s, errors="coerce")
        return np.nan if w.isna().all() else np.nansum(s * w) / np.nansum(w)

    agg_dict = {"Temps de jeu (en minutes)": "sum"}
    for c in num_cols:
        if c == "Temps de jeu (en minutes)":
            continue
        if c in score_cols or "Pourcentage" in c:
            agg_dict[c] = wavg
        else:
            agg_dict[c] = "sum"

    out = d.groupby("Player", as_index=False).agg(agg_dict)

    for c in out.columns:
        if c == "Player":
            continue
        if "Pourcentage" in c or c in score_cols:
            out[c] = pd.to_numeric(out[c], errors="coerce").round(1)
        else:
            out[c] = pd.to_numeric(out[c], errors="coerce").round(0).astype("Int64")

    return out


def denormalize_match_rows_from_per90(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty or "Temps de jeu (en minutes)" not in df.columns:
        return df

    out = df.copy()
    minutes = pd.to_numeric(out["Temps de jeu (en minutes)"], errors="coerce")

    exclude = {
        "Player", "Adversaire", "Journée", "Journee", "Catégorie", "Categorie", "Date", "Saison",
        "Row", "Row_clean", "Row_team", "Player_clean", "Poste",
        "Temps de jeu", "Temps de jeu (en minutes)",
    }

    exclude_exact = {
        "Timing", "Force physique", "Intelligence tactique",
        "Technique 1", "Technique 2", "Technique 3",
        "Explosivité", "Prise de risque", "Précision", "Sang-froid",
        "Créativité 1", "Créativité 2", "Créativité",
        "Rigueur", "Récupération", "Recuperation", "Distribution", "Percussion", "Finition",
        "Défenseur central", "Defenseur central", "Défenseur latéral", "Defenseur lateral",
        "Milieu défensif", "Milieu defensif", "Milieu relayeur", "Milieu offensif", "Attaquant",
    }

    scaled_cols: List[str] = []
    for col in list(out.columns):
        if col in exclude:
            continue
        if isinstance(col, str) and "pourcentage" in col.lower():
            continue
        if col in exclude_exact:
            continue

        coerced = pd.to_numeric(out[col], errors="coerce")
        if coerced.notna().sum() == 0:
            continue

        out[col] = np.where(minutes > 0, coerced * (minutes / 90.0), coerced)
        scaled_cols.append(col)

    for col in scaled_cols:
        out[col] = pd.to_numeric(out[col], errors="coerce").round(0).astype("Int64")

    return out


# =========================
# GPS - FORMAT GF1 + LEGACY
# =========================
GPS_GF1_REQUIRED = {
    "Activity Date",
    "Capteur",
    "Numéro de joueur",
    "Nom de joueur",
    "Temps joué",
    "Distance (m)",
    "Distance par plage de vitesse (13-15 km/h)",
    "Distance par plage de vitesse (15-19 km/h)",
    "Distance par plage de vitesse (19-23 km/h)",
    "Distance par plage de vitesse (23-25 km/h)",
    "Distance par plage de vitesse (>25 km/h)",
}

def is_gf1_export_format(df: pd.DataFrame) -> bool:
    if df is None or df.empty:
        return False
    cols = set(map(str, df.columns))
    return len(GPS_GF1_REQUIRED.intersection(cols)) >= 8


def standardize_gps_gf1_export(df: pd.DataFrame, filename: str) -> pd.DataFrame:
    if df is None or df.empty:
        return df
    d = df.copy()

    rename_map = {
        "Activity Date": "DATE",
        "Nom de joueur": "NOM",
        "Temps joué": "Durée_min",
        "Distance (m)": "Distance (m)",
        "Distance HID (>13 km/h)": "Distance HID (>13 km/h)",
        "Distance HID (>19 km/h)": "Distance HID (>19 km/h)",
        "# of Sprints (>23 km/h)": "Sprints_23",
        "# of Sprints (>25 km/h)": "Sprints_25",
        "Vitesse max (km/h)": "Vitesse max (km/h)",
        "Accélération maximale (m/s²)": "Accélération maximale (m/s²)",
        "#accel/decel": "#accel/decel",
    }
    for k, v in list(rename_map.items()):
        if k in d.columns:
            d = d.rename(columns={k: v})

    # Convertir "Durée_min" (issu de "Temps joué") : format H:MM:SS → minutes
    if "Durée_min" in d.columns:
        def _parse_hmmss(val):
            s = str(val).strip()
            if not s or s.lower() in ("nan", "none", ""):
                return np.nan
            # Déjà numérique (minutes brutes) ?
            try:
                return float(s)
            except ValueError:
                pass
            # Format H:MM:SS ou MM:SS
            parts = s.split(":")
            try:
                if len(parts) == 3:          # H:MM:SS
                    h, m, sec = int(parts[0]), int(parts[1]), int(parts[2])
                    return round(h * 60 + m + sec / 60, 1)
                elif len(parts) == 2:        # MM:SS
                    m, sec = int(parts[0]), int(parts[1])
                    return round(m + sec / 60, 1)
            except Exception:
                pass
            return np.nan
        d["Durée_min"] = d["Durée_min"].apply(_parse_hmmss)

    if "DATE" in d.columns:
        # Parser avec gestion timezone : retirer tz et ne garder que la date (sans heure)
        _dates = pd.to_datetime(d["DATE"], errors="coerce", utc=True)
        d["DATE"] = _dates.dt.tz_localize(None).dt.normalize()  # minuit, sans tz
    else:
        dt = parse_date_from_gf1_filename(filename)
        d["DATE"] = pd.Timestamp(dt.date()) if dt else pd.NaT

    d["SEMAINE"] = d["DATE"].dt.isocalendar().week.astype("Int64")
    w_file = parse_week_from_gf1_filename(filename)
    if w_file is not None:
        d["SEMAINE"] = pd.Series([w_file] * len(d), index=d.index, dtype="Int64")

    for c in ["Distance (m)", "Sprints_23", "Sprints_25", "Vitesse max (km/h)", "Accélération maximale (m/s²)", "#accel/decel"]:
        if c in d.columns:
            d[c] = pd.to_numeric(d[c], errors="coerce")

    def _num(col):
        if col in df.columns:
            return pd.to_numeric(df[col], errors="coerce").fillna(0.0)
        return pd.Series(0.0, index=df.index)

    v0_7    = _num("Distance par plage de vitesse (0-7 km/h)")
    v7_13   = _num("Distance par plage de vitesse (7-13 km/h)")
    v13_15  = _num("Distance par plage de vitesse (13-15 km/h)")
    v15_19  = _num("Distance par plage de vitesse (15-19 km/h)")
    v19_23  = _num("Distance par plage de vitesse (19-23 km/h)")
    v23_25  = _num("Distance par plage de vitesse (23-25 km/h)")
    v_sup25 = _num("Distance par plage de vitesse (>25 km/h)")

    d["V_0_7"]            = v0_7
    d["V_7_13"]           = v7_13
    d["Distance 13-19 (m)"] = v13_15 + v15_19
    d["Distance 19-23 (m)"] = v19_23
    d["Distance >23 (m)"]   = v23_25 + v_sup25

    d["__source_file"] = os.path.basename(filename)
    return d


# ─── GPS — 2e format (multi-sections, point-virgule) ────────────────────
# Export d'un second capteur/logiciel GPS, structurellement différent de GF1 : fichier
# multi-sections (Global Metrics / Effective Metrics / Periods Metrics), colonnes en anglais.
# On ne lit que "Effective Metrics" (validé avec le club) et on produit le MÊME schéma
# standardisé que standardize_gps_gf1_export() ci-dessus, pour que tout le reste de l'app
# fonctionne sans changement supplémentaire. Même logique que parsing_utils.py (dupliquée
# ici pour suivre le pattern déjà en place pour is_gf1_export_format/standardize_gps_gf1_export
# dans ce fichier).
_GPS_V2_SECTION_MARKERS = {"Periods", "Global Metrics", "Effective Metrics", "Periods Metrics"}


def is_multisection_gps_v2_file(path: str) -> bool:
    """Peek rapide : détecte le format GPS multi-sections. À appeler AVANT read_csv_auto/
    is_gf1_export_format — ce format n'est pas un tableau plat, read_csv_auto ne saurait pas
    le lire correctement."""
    try:
        with open(path, "r", encoding="utf-8-sig", errors="ignore") as f:
            head = "".join(f.readline() for _ in range(60))
    except Exception:
        return False
    return "Global Metrics" in head and "Effective Metrics" in head


def _gps_v2_read_rows(path: str) -> list:
    with open(path, "r", encoding="utf-8-sig", errors="ignore", newline="") as f:
        return list(csv.reader(f, delimiter=";"))


def parse_gps_v2_sections(path: str) -> dict:
    """Extrait l'en-tête match/séance (2 premières lignes non vides) et la table de la
    section "Effective Metrics" (entre son marqueur et le marqueur suivant, ou la fin du
    fichier). Les sections "Global Metrics"/"Periods Metrics" ne sont pas lues."""
    rows = _gps_v2_read_rows(path)
    out = {"header": {}, "Effective Metrics": pd.DataFrame()}

    def _is_blank(r):
        return not r or all(not str(c).strip() for c in r)

    _non_blank = [r for r in rows if not _is_blank(r)]
    if len(_non_blank) >= 2 and len(_non_blank[0]) >= 5:
        out["header"] = dict(zip([c.strip() for c in _non_blank[0]], _non_blank[1]))

    # « Global Metrics » sert de repli quand « Effective Metrics » est vide/à zéro (export
    # INDIVIDUAL_MATCH sans périodes, ex. GUILLET Anna 10/10/2026), comme gps_compilation.
    for _section in ("Effective Metrics", "Global Metrics"):
        _start = None
        for i, r in enumerate(rows):
            if len(r) == 1 and r[0].strip() == _section:
                _start = i + 1
                break
        if _start is None:
            continue
        _end = len(rows)
        for i in range(_start, len(rows)):
            if len(rows[i]) == 1 and rows[i][0].strip() in _GPS_V2_SECTION_MARKERS:
                _end = i
                break
        _block = [r for r in rows[_start:_end] if not _is_blank(r)]
        if len(_block) < 2:
            continue
        _cols = [c.strip() for c in _block[0]]
        _n = len(_cols)
        _data = [(r[:_n] + [""] * (_n - len(r))) if len(r) < _n else r[:_n] for r in _block[1:]]
        out[_section] = pd.DataFrame(_data, columns=_cols)
    return out


def standardize_gps_v2_export(path: str, filename: str) -> pd.DataFrame:
    """Normalise la section 'Effective Metrics' d'un export GPS multi-sections vers le même
    schéma que standardize_gps_gf1_export.

    Zones de vitesse de ce format : R<7 = 0-7 km/h, Hid1 = 13-19, Hid2 = 19-23, Sprint = > 23,
    R>15 = cumul au-delà de 15 km/h (Hid1 est une BANDE, pas un cumul > 13 : sur les 592
    lignes 2026-27 vérifiées le 05/10/2026, les bandes reconstituées somment exactement à la
    distance, et Hid1 < R>15 dans 8 cas, impossible pour un cumul). D'où, comme dans
    gps_compilation._bandes_b : 7-13 = D − (R<7 + Hid1 + Hid2 + Sprint) ;
    15-19 = R>15 − (Hid2 + Sprint) ; 13-15 = Hid1 − (15-19). Sprints_25, V_23_25/V_sup25 et
    Acc_4/Dec_4 n'existent pas dans ce format : laissés absents plutôt qu'inventés."""
    sections = parse_gps_v2_sections(path)
    eff = sections.get("Effective Metrics")
    _glob = sections.get("Global Metrics")
    if (eff is None or eff.empty
            or pd.to_numeric(eff.get("Distance (m)", pd.Series(dtype=str)), errors="coerce").fillna(0).sum() == 0):
        eff = _glob   # temps effectif non calculé par le capteur → métriques globales
    if eff is None or eff.empty:
        return pd.DataFrame()

    d = pd.DataFrame(index=eff.index)

    _first = eff["First Name"].fillna("").astype(str).str.strip() if "First Name" in eff.columns else pd.Series("", index=eff.index)
    _last = eff["Last Name"].fillna("").astype(str).str.strip() if "Last Name" in eff.columns else pd.Series("", index=eff.index)
    _first = _first.replace(".", "")  # placeholder observé côté capteur quand le prénom n'est pas saisi
    _last = _last.replace(".", "")
    d["NOM"] = (_first + " " + _last).str.strip()

    _start_date = sections.get("header", {}).get("Start Date")
    _dt = pd.to_datetime(_start_date, errors="coerce", utc=True) if _start_date else pd.NaT
    if pd.notna(_dt):
        d["DATE"] = pd.Timestamp(_dt.tz_localize(None).normalize())
    else:
        _fallback_dt = parse_date_from_gf1_filename(filename)
        d["DATE"] = pd.Timestamp(_fallback_dt.date()) if _fallback_dt else pd.NaT

    def _col(name):
        return pd.to_numeric(eff[name], errors="coerce") if name in eff.columns else np.nan

    _D, _r7, _h1 = _col("Distance (m)"), _col("R<7 distance (m)"), _col("Hid1 distance (m)")
    _r15, _h2, _sp = _col("R>15 distance (m)"), _col("Hid2 distance (m)"), _col("Sprint distance (m)")
    _clip = lambda v: v.clip(lower=0) if isinstance(v, pd.Series) else v
    _v15_19 = _clip(_r15 - (_h2 + _sp))

    d["Durée_min"] = _col("Time (min)")
    d["Distance (m)"] = _D
    # HID = cumuls au-delà du seuil (comme les exports GF1), et non la seule bande Hid1/Hid2.
    d["Distance HID (>13 km/h)"] = _h1 + _h2 + _sp
    d["Distance HID (>19 km/h)"] = _h2 + _sp
    d["Sprints_23"] = _col("Sprint count")
    d["Vitesse max (km/h)"] = _col("Speed max (km/h)")
    d["Accélération maximale (m/s²)"] = _col("Accel max (m/s²)")
    # Plages de vitesse (mêmes colonnes que les exports GF1, lues par les rapports et le monitoring)
    d["V_0_7"] = _r7
    d["V_7_13"] = _clip(_D - (_r7 + _h1 + _h2 + _sp))
    d["V_13_15"] = _clip(_h1 - _v15_19)
    d["V_15_19"] = _v15_19
    d["V_19_23"] = _h2
    d["Distance 13-19 (m)"] = _h1
    d["Distance 19-23 (m)"] = _h2
    d["Distance >23 (m)"] = _sp
    # Accélérations / décélérations
    d["Acc_2"] = _col("Accel > 2 m/s² (nb)")
    d["Acc_3"] = _col("Accel > 3 m/s² (nb)")
    d["Dec_2"] = _col("Decel > 2 m/s² (nb)")
    d["Dec_3"] = _col("Decel > 3 m/s² (nb)")
    d["#accel/decel"] = _col("AD2 (nb)")

    d["SEMAINE"] = d["DATE"].dt.isocalendar().week.astype("Int64")
    d["__source_file"] = os.path.basename(filename)
    return d


def parse_gps_v2_header_name(name: str) -> dict:
    """Extrait adversaire/journée depuis le champ "Name" de l'en-tête d'un export
    GPS multi-sections (ex. "1 / J02 Paris FC - HAC 12/09/2026") — utile quand le
    NOM DE FICHIER Drive ne suit aucune convention club (export brut d'un 2e capteur),
    auquel cas parse_match_info_from_filename() ne peut rien en tirer."""
    info = {"adversaire": "", "journee": ""}
    if not name:
        return info
    j_m = re.search(r'\bJ0*(\d{1,2})\b', name, re.IGNORECASE)
    if j_m:
        info["journee"] = j_m.group(1).zfill(2)

    # Retire le préfixe "N / " (index) puis "J14 " (journée) en tête, pour que la
    # capture de l'adversaire n'avale pas ces tokens dans le cas "ADV - Paris FC".
    core = re.sub(r'^\s*\d+\s*/\s*', '', name)
    core = re.sub(r'^\s*J0*\d{1,2}\s+', '', core, flags=re.IGNORECASE)

    date_suffix = r'(?:\s+\d{1,2}[/.\-]\d{1,2}[/.\-]\d{2,4})?\s*$'
    adv = None
    m1 = re.search(r'Paris\s*FC\s*-\s*([A-Za-zÀ-ɏ][\w\s]*?)' + date_suffix, core, re.IGNORECASE)
    if m1 and m1.group(1).strip():
        adv = m1.group(1).strip()
    if not adv:
        m2 = re.search(r'([A-Za-zÀ-ɏ][\w\s]*?)\s*-\s*Paris\s*FC' + date_suffix, core, re.IGNORECASE)
        if m2 and m2.group(1).strip():
            adv = m2.group(1).strip()
    if adv:
        info["adversaire"] = re.sub(r'\s{2,}', ' ', adv).strip(" _-")[:40]
    return info


# ─── GPS MATCH ──────────────────────────────────────────────────────

def is_gps_match_file(filename: str) -> bool:
    """Détecte un fichier GPS de match : U19_, U17_, J0x_, vs _, - _, etc."""
    fn = normalize_str(filename)
    match_patterns = ["u23", "u20", "u19", "u18", "u17", "u16", "u15", "_j0", "_j1", "_j2", " vs ", "match", "contre"]
    # NB : "gf1" retiré des indices de séance — c'est le préfixe générique de TOUS
    # les exports GPS bruts (matchs compris), pas un signal spécifique séance.
    seance_patterns = ["seance", "séance", "entrainement", "entraînement", "training"]
    has_match = any(p in fn for p in match_patterns)
    has_seance = any(p in fn for p in seance_patterns)
    return has_match and not has_seance


def parse_match_info_from_filename(filename: str) -> dict:
    """Extrait adversaire, date et journée depuis le nom de fichier GPS match."""
    import re
    name = os.path.splitext(filename)[0]
    info = {"adversaire": "", "date": None, "journee": "", "label": name}

    # Date : format DD_MM_YY(YY), DD-MM-YY(YY) ou DD.MM.YY(YY), isolé par des bornes
    # non-numériques (sans quoi "2425 ... 08-12-2024" matchait à tort "25 ... 08"
    # comme date — un préfixe de saison à 4 chiffres collé à la vraie date créait un
    # faux positif). Plusieurs candidats sont possibles dans un même nom (ex. préfixe
    # de saison ou numéro de journée adjacent, qui peuvent eux-mêmes matcher le motif
    # DD_MM_YY par coïncidence) : on priorise l'année sur 4 chiffres (non ambiguë),
    # puis le candidat le plus à droite dans le nom (la vraie date suit en général
    # les préfixes numériques plutôt que les précéder), et on ne garde le résultat
    # que s'il forme une date valide (sinon on retente avec le candidat suivant).
    _date_candidates = [
        (m.start(1), m.group(2), m.group(3), m.group(4))
        for m in re.finditer(
            r'(?=((?<!\d)(\d{2})[_\-.](\d{2})[_\-.](\d{2,4})(?!\d)))', name
        )
    ]
    _date_candidates.sort(key=lambda c: (len(c[3]) == 4, c[0]), reverse=True)
    for _, d, m, y in _date_candidates:
        y = "20" + y if len(y) == 2 else y
        try:
            info["date"] = pd.Timestamp(f"{y}-{m}-{d}")
            break
        except Exception:
            continue

    # Journée : J0x ou J1x
    j_match = re.search(r'[_\-](J\d+)[_\-]', name, re.IGNORECASE)
    if j_match:
        info["journee"] = j_match.group(1).upper()

    # Adversaire : pattern "PFC - XXX" ou "XXX - PFC" ou "PFC_XXX"
    adv_match = re.search(r'Paris[_\s]FC[_\s\-]+([^_\-\d]+)|([^_\-\d]+)[_\s\-]+Paris[_\s]FC', name, re.IGNORECASE)
    if adv_match:
        adv = (adv_match.group(1) or adv_match.group(2) or "").strip().strip("_- ")
        # Nettoyer les mots parasites
        adv = re.sub(r'(U19|U17|U16|U15|J\d+)', '', adv, flags=re.IGNORECASE).strip().strip("_- ")
        info["adversaire"] = adv[:40] if adv else ""

    # Label lisible
    date_str = info["date"].strftime("%d/%m/%Y") if info["date"] else ""
    parts = [p for p in [info["journee"], info["adversaire"], date_str] if p]
    info["label"] = " · ".join(parts) if parts else name

    return info


@st.cache_data(ttl=1800, show_spinner=False)
def load_gps_match(ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon,
                   first_to_canons, last_to_canons) -> pd.DataFrame:
    """Charge et normalise tous les fichiers GPS match détectés localement."""
    paths = []
    # Dossier dédié gps_match : TOUT fichier CSV est accepté, quel que soit son nom
    if os.path.exists(GPS_MATCH_FOLDER):
        for root, _, files in os.walk(GPS_MATCH_FOLDER):
            for f in files:
                if f.lower().endswith(".csv"):
                    full = os.path.join(root, f)
                    if full not in paths:
                        paths.append(full)
    # Dossier GPS général et DATA : filtrer par nom pour ne pas confondre avec les séances
    for d in [GPS_FOLDER, DATA_FOLDER]:
        if not os.path.exists(d):
            continue
        for root, _, files in os.walk(d):
            if os.path.normpath(root).startswith(os.path.normpath(RECRUT_DIR)):
                continue   # CSV des joueuses suivies (Recrutement)
            for f in files:
                if not f.lower().endswith(".csv"):
                    continue
                if is_gps_match_file(f):
                    full = os.path.join(root, f)
                    if full not in paths:
                        paths.append(full)

    if not paths:
        return pd.DataFrame()

    frames = []
    for p in sorted(paths):
        try:
            fname = os.path.basename(p)

            _v2_name_info = None
            if is_multisection_gps_v2_file(p):
                df = standardize_gps_v2_export(p, fname)
                if df.empty:
                    continue
                # Export brut d'un 2e capteur : le nom de fichier Drive ne suit pas
                # forcément la convention club (ex. "2026_12-09-2026.csv", sans
                # adversaire/journée) — le champ "Name" de l'en-tête, lui, les a.
                _v2_header_name = parse_gps_v2_sections(p).get("header", {}).get("Name", "")
                _v2_name_info = parse_gps_v2_header_name(_v2_header_name)
            else:
                df = read_csv_auto(p)

                # Filtrer les lignes agrégats (Nom de joueur vide = totaux/moyennes)
                if "Nom de joueur" in df.columns:
                    df = df[df["Nom de joueur"].notna() & (df["Nom de joueur"].astype(str).str.strip() != "")].copy()

                # Réutiliser la standardisation GF1 existante
                if is_gf1_export_format(df):
                    df = standardize_gps_gf1_export(df, fname)
                else:
                    continue  # format inconnu

            # Infos match depuis nom de fichier, complétées par l'en-tête v2 si le
            # nom de fichier n'a pas pu fournir l'adversaire/la journée.
            minfo = parse_match_info_from_filename(fname)
            if _v2_name_info:
                if not minfo["adversaire"] and _v2_name_info["adversaire"]:
                    minfo["adversaire"] = _v2_name_info["adversaire"]
                if not minfo["journee"] and _v2_name_info["journee"]:
                    minfo["journee"] = _v2_name_info["journee"]
                _date_str = minfo["date"].strftime("%d/%m/%Y") if minfo["date"] else ""
                _parts = [x for x in [minfo["journee"], minfo["adversaire"], _date_str] if x]
                if _parts:
                    minfo["label"] = " · ".join(_parts)
            df["__match_label"] = minfo["label"]
            df["__adversaire"] = minfo["adversaire"]
            df["__journee"] = minfo["journee"]
            # N'utiliser la date du filename que si la colonne DATE est absente ou entièrement vide
            if "DATE" not in df.columns or df["DATE"].isna().all():
                if minfo["date"] is not None:
                    df["DATE"] = minfo["date"]

            # Garder colonnes plages vitesse pour barres
            for col_orig, col_std in [
                ("Distance par plage de vitesse (0-7 km/h)", "V_0_7"),
                ("Distance par plage de vitesse (7-13 km/h)", "V_7_13"),
                ("Distance par plage de vitesse (13-15 km/h)", "V_13_15"),
                ("Distance par plage de vitesse (15-19 km/h)", "V_15_19"),
                ("Distance par plage de vitesse (19-23 km/h)", "V_19_23"),
                ("Distance par plage de vitesse (23-25 km/h)", "V_23_25"),
                ("Distance par plage de vitesse (>25 km/h)", "V_sup25"),
                ("# of Accelerations (>2 m/s²)", "Acc_2"),
                ("# of Accelerations (>3 m/s²)", "Acc_3"),
                ("# of Accelerations (>4 m/s²)", "Acc_4"),
                ("# of Decélerations (>2 m/s²)", "Dec_2"),
                ("# of Decélerations (>3 m/s²)", "Dec_3"),
                ("# of Decélerations (>4 m/s²)", "Dec_4"),
                ("Accélération maximale (m/s²)", "Acc_max"),
                ("#accel/decel", "#accel/decel"),
                ("Unnamed: 25", "#accel/decel"),
            ]:
                # Chercher dans le df original (avant standardize, qui l'a renommé)
                if col_orig in df.columns:
                    df[col_std] = pd.to_numeric(df[col_orig], errors="coerce")
                elif col_std not in df.columns:
                    # Chercher via le df original avant rename
                    pass

            df["__source_file"] = fname
            frames.append(df)
        except Exception as e:
            _warn(f"GPS Match: impossible de lire {os.path.basename(p)} → {e}")
            continue

    if not frames:
        return pd.DataFrame()

    result = pd.concat(frames, ignore_index=True)

    # Mapper les noms vers les noms canoniques
    if "NOM" in result.columns:
        # Appliquer d'abord la concordance manuelle GPS → canon
        _gps_map = load_gps_name_map()
        mapped, statuses = [], []
        for v in result["NOM"].astype(str).tolist():
            # 1. Concordance manuelle GPS
            _vk = normalize_name_raw(v)
            if _vk in _gps_map:
                mapped.append(_gps_map[_vk])
                statuses.append("gps_manual")
                continue
            # 2. Matching automatique via référentiel
            m, status, _ = map_player_name(v, ref_set, alias_to_canon, tokenkey_to_canon,
                                           compact_to_canon, first_to_canons, last_to_canons, cutoff_fuzzy=0.88)
            mapped.append(m)
            statuses.append(status)
        result["Player"] = mapped
        result["Player"] = result["Player"].apply(nettoyer_nom_joueuse)
        result["__name_status"] = statuses

    # Convertir colonnes numériques
    for c in ["Durée_min", "Distance (m)", "Distance HID (>13 km/h)", "Distance HID (>19 km/h)",
              "Sprints_23", "Sprints_25", "Vitesse max (km/h)",
              "V_0_7","V_7_13","V_13_15","V_15_19","V_19_23","V_23_25","V_sup25",
              "Acc_2","Acc_3","Acc_4","Dec_2","Dec_3","Dec_4","Acc_max","#accel/decel"]:
        if c in result.columns:
            result[c] = pd.to_numeric(result[c], errors="coerce")
    # Ancien format (GF1) : pas de colonne Acc/Déc cumulée → même définition que le nouveau
    # format (AD2 = accélérations > 2 m/s² + décélérations > 2 m/s², vérifié : 164 + 96 = 260).
    if "Acc_2" in result.columns and "Dec_2" in result.columns:
        _ad2 = result["Acc_2"] + result["Dec_2"]
        result["#accel/decel"] = result["#accel/decel"].fillna(_ad2) if "#accel/decel" in result.columns else _ad2

    result["DATE"] = pd.to_datetime(result.get("DATE", pd.NaT), errors="coerce")

    # Un même match est présent sous plusieurs fichiers (export « GF1_… » et copie nommée
    # « U19 1:J01 … », chacun avec et sans suffixe __id8) : sans dédoublonnage, chaque match
    # comptait jusqu'à 4 fois dans les cumuls/moyennes de saison (audit 01/10/2026 : 617
    # couples joueuse × date en double). Une ligne par joueuse × jour × (distance, durée),
    # en gardant de préférence le fichier au nom descriptif (libellé de match plus lisible).
    if "Player" in result.columns and not result.empty:
        _cols = [c for c in ["Distance (m)", "Durée_min"] if c in result.columns]
        _n0 = len(result)
        result = (result.assign(_dk=result["DATE"].dt.normalize(),
                                _gf1=result["__source_file"].astype(str).str.startswith("GF1_"))
                  .sort_values("_gf1", kind="stable")
                  .drop_duplicates(["Player", "_dk"] + _cols)
                  .drop(columns=["_dk", "_gf1"])
                  .sort_index())
        if len(result) < _n0:
            _warn(f"GPS Match: {_n0 - len(result)} ligne(s) en double ignorée(s) (même match présent dans plusieurs fichiers)")
    return result


def sync_gps_match_from_drive() -> Tuple[int, int]:
    """Télécharge les fichiers GPS match depuis le dossier Drive dédié."""
    if not DRIVE_GPS_MATCH_FOLDER_ID:
        # Chercher automatiquement dans le dossier GPS principal
        return 0, 0
    os.makedirs(GPS_MATCH_FOLDER, exist_ok=True)
    service = authenticate_google_drive()
    ok, fail = 0, 0
    try:
        items = list_files_in_folder_paged(service, DRIVE_GPS_MATCH_FOLDER_ID, page_size=200)
        for f in items:
            name = f.get("name", "")
            if not name.lower().endswith(".csv"):
                continue
            fid = f["id"]
            # download_drive_csv_to_local écrit sous « <nom>__<id8>.csv » : tester ce nom-là
            # (avant : test sur <nom> seul, toujours faux → tout le dossier retéléchargé à
            # chaque session, ce qui invalidait aussi le cache Parquet).
            dest = _safe_local_path(name, fid, dest_folder=GPS_MATCH_FOLDER)
            if os.path.exists(os.path.join(GPS_MATCH_FOLDER, name)):
                ok += 1          # déposé sous son nom d'origine (Import)
                continue
            if os.path.exists(dest):
                _drive_mt = pd.to_datetime(f.get("modifiedTime"), errors="coerce", utc=True)
                if pd.isna(_drive_mt) or os.path.getmtime(dest) >= _drive_mt.timestamp():
                    ok += 1      # déjà à jour
                    continue
            try:
                download_drive_csv_to_local(service, fid, name, dest_folder=GPS_MATCH_FOLDER)
                ok += 1
            except Exception as e:
                _warn(f"GPS Match sync: {name} → {e}")
                fail += 1
    except Exception as e:
        _warn(f"GPS Match sync Drive: {e}")
    return ok, fail


def sync_bepro_from_drive() -> Tuple[int, int]:
    """Télécharge les exports Bepro (.zip / .json « Raw Event ») du dossier Drive dédié
    vers data/bepro. Sans DRIVE_BEPRO_FOLDER_ID, les zips peuvent être déposés via
    Gestion → Import."""
    if not DRIVE_BEPRO_FOLDER_ID:
        return 0, 0
    from bepro_utils import is_bepro_file
    os.makedirs(BEPRO_FOLDER, exist_ok=True)
    service = authenticate_google_drive()
    ok, fail = 0, 0
    try:
        for f in list_files_in_folder_paged(service, DRIVE_BEPRO_FOLDER_ID, page_size=200):
            name = f.get("name", "")
            if not is_bepro_file(name):
                continue
            dest = os.path.join(BEPRO_FOLDER, name)
            if os.path.exists(dest):
                ok += 1
                continue
            try:
                fh = io.BytesIO()
                downloader = MediaIoBaseDownload(fh, service.files().get_media(fileId=f["id"]), chunksize=1024 * 1024)
                done = False
                while not done:
                    _, done = downloader.next_chunk()
                with open(dest, "wb") as out:
                    out.write(fh.getvalue())
                ok += 1
            except Exception as e:
                _warn(f"Bepro sync: {name} → {e}")
                fail += 1
    except Exception as e:
        _warn(f"Bepro sync Drive: {e}")
    return ok, fail


def _bepro_folder_signature() -> tuple:
    if not os.path.isdir(BEPRO_FOLDER):
        return ()
    return tuple(sorted((n, os.path.getmtime(os.path.join(BEPRO_FOLDER, n))) for n in os.listdir(BEPRO_FOLDER)))


@st.cache_data(ttl=3600, show_spinner=False)
def _load_bepro_cached(_sig: tuple) -> dict:
    from bepro_utils import load_bepro_folder
    return load_bepro_folder(BEPRO_FOLDER)


def _bepro_ok(stats: dict) -> dict:
    """Ne garde les stats Bepro que si tous les matchs sélectionnés sont couverts."""
    return stats if stats and stats.get("_complet") else None


SCORES_MATCHS_PATH = os.path.join("data", "scores_matchs.json")


def load_scores_matchs() -> dict:
    """Scores saisis à la main pour les matchs Bepro (Bepro n'exporte pas les buts
    adverses ; le site de la FFF bloque les accès automatiques) : {"AAAA-MM-JJ|U19": "2-1"},
    score du point de vue du Paris FC."""
    try:
        with open(SCORES_MATCHS_PATH, encoding="utf-8") as f:
            return json.load(f) or {}
    except Exception:
        return {}


def save_scores_matchs(scores: dict) -> bool:
    try:
        os.makedirs(os.path.dirname(SCORES_MATCHS_PATH), exist_ok=True)
        with open(SCORES_MATCHS_PATH, "w", encoding="utf-8") as f:
            json.dump(scores, f, ensure_ascii=False, indent=2)
        return True
    except Exception as e:
        _warn(f"Scores : enregistrement impossible → {e}")
        return False


def bepro_only_matches(tac_files: list) -> list:
    """Matchs couverts par un export Bepro mais sans fichier Sportscode (même date, même
    catégorie) : pseudo-fichiers tactiques pour qu'ils apparaissent dans le rapport individuel
    (ex. Le Mans – Paris FC U19 du 27/09/2026). Le « df » ne contient que la colonne Row
    (joueuses de l'export, rattachées au référentiel) : stats techniques et heatmap viennent
    alors de Bepro (get_bepro_stats_for_matches), GPS et profil comme d'habitude."""
    out = []
    try:
        bepro = _load_bepro_cached(_bepro_folder_signature())
    except Exception:
        return out
    if not bepro:
        return out

    def _cat(txt):
        m_ = re.search(r"U(\d{2})", str(txt or ""))
        return m_.group(1) if m_ else ""

    _deja = {(pd.Timestamp(t.get("date")).normalize(), _cat(t.get("filename")))
             for t in tac_files if t.get("date") is not None and pd.notna(t.get("date"))}
    ref = None
    try:
        _rp = os.path.join(DATA_FOLDER, REFERENTIEL_FILENAME)
        if not os.path.exists(_rp):
            _rp = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME) or ""
        ref = build_referentiel_players(_rp) if _rp and os.path.exists(_rp) else None
    except Exception:
        ref = None
    for name, v in bepro.items():
        info = v["info"]
        if info.get("date") is None:
            continue
        from bepro_utils import bepro_categorie
        cat = _cat(bepro_categorie(info))  # « 23 » au Challenge Espoirs (équipe nommée « U19 » par Bepro)
        if (pd.Timestamp(info["date"]).normalize(), cat) in _deja:
            continue
        home, away = info.get("home", ""), info.get("away", "")
        adv = away if re.search(r"paris\s*fc", home, re.IGNORECASE) else home
        adv = re.sub(r"\s+U\d{2}\b.*$", "", adv).strip() or adv
        joueuses = []
        # « Player 4 » : joueuse non nommée dans Bepro et absente de la table n° → nom
        # (bepro_utils.BEPRO_JOUEUSES_SANS_NOM / data/bepro_noms.json) — écartée.
        from bepro_utils import est_sans_nom
        _dfv = v["df"]
        if "team" in _dfv.columns:  # l'export peut contenir quelques actions adverses (buts)
            _pfc_rows = _dfv["team"].astype(str).str.contains(r"paris\s*fc", case=False, regex=True)
            _dfv = _dfv[_pfc_rows] if _pfc_rows.any() else _dfv
        for pn in sorted({p for p in _dfv["player"].dropna().unique()
                          if str(p).strip() and not est_sans_nom(p)}):
            canon = None
            if ref is not None:
                c, statut, _ = map_player_name(pn, *ref, cutoff_fuzzy=0.90)
                canon = nettoyer_nom_joueuse(c) if statut != "unmatched" and c else None
            if not canon:  # hors référentiel : Bepro écrit « Prénom Nom [Nom] » → « NOM [NOM] Prénom »
                toks = str(pn).split()
                canon = f"{' '.join(toks[1:]).upper()} {toks[0]}".strip() if len(toks) > 1 else str(pn)
            joueuses.append(canon)
        d = pd.Timestamp(info["date"])
        y = d.year if d.month >= 7 else d.year - 1
        _scores = load_scores_matchs()
        _score = _scores.get(f"{d:%Y-%m-%d}|U{cat}", "")
        if not _score and cat == "23":  # score saisi quand le match était classé U19
            _score = _scores.get(f"{d:%Y-%m-%d}|U19", "")
        out.append({
            "score": _score,
            "filename": f"BEPRO {d:%Y-%m-%d} {home} vs {away}",
            "date": d, "journee": "", "adversaire": adv,
            "competition": f"U{cat} Bepro" if cat else "Bepro",
            "saison": f"{y % 100:02d}/{(y + 1) % 100:02d}",
            "df": pd.DataFrame({"Row": joueuses}),
            "bepro_only": True,
            "categorie": f"U{cat}" if cat else "",
            "bepro_df": v["df"],
        })
    return out


def _categorie_match_row(r: dict) -> str:
    """Catégorie (« U19 », « U23 ») d'une ligne de match : celle du match Bepro seul si elle
    est connue (Bepro nomme l'équipe « U19 » même au Challenge Espoirs U23), sinon celle du
    nom du fichier Sportscode."""
    tac = r.get("tac_obj") or {}
    if tac.get("categorie"):
        return tac["categorie"]
    _m = re.search(r"U(\d{2})", str(tac.get("filename", "") or r.get("display", "") or ""))
    return f"U{_m.group(1)}" if _m else ""


def get_bepro_kpi_scores(match_rows: list, player: str, gps_match_df=None) -> dict:
    """Indicateurs tactiques (Rigueur, Récupération, … — mêmes create_metrics / create_kpis
    que Sportscode, percentiles parmi les joueuses du match) calculés depuis Bepro, moyennés
    sur les matchs sélectionnés. Compteurs ramenés sur 90 min avec le temps de jeu GPS de
    chaque joueuse quand il est connu (comme collect_data). {} si un des matchs n'a pas
    d'export Bepro ou si la joueuse n'y figure pas — l'appelant garde alors Sportscode."""
    try:
        from bepro_utils import bepro_kpi_inputs, bepro_minutes, find_bepro_match, match_player_name
        bepro = _load_bepro_cached(_bepro_folder_signature())
        if not bepro or not match_rows:
            return {}
        parts = []
        for r in match_rows:
            bdf = find_bepro_match(bepro, r.get("date"), r.get("adversaire", ""), _categorie_match_row(r))
            if bdf is None:
                return {}
            inp = bepro_kpi_inputs(bdf)
            if inp.empty:
                return {}
            inp["__team_deseq_total"] = float(inp["__deseq"].sum())
            num = [c for c in inp.columns if c not in ("Player", "__team_deseq_total")]
            inp[num] = inp[num].astype(float)
            for i, pn in inp["Player"].items():
                # Temps joué Bepro (même temps que celui affiché dans le rapport), repli GPS
                tp = bepro_minutes(bdf, pn)
                if not tp and gps_match_df is not None and not getattr(gps_match_df, "empty", True):
                    try:
                        gs = get_gps_match_summary_for_player(gps_match_df, pn, match_date=pd.Timestamp(r.get("date")))
                        tp = float((gs or {}).get("duration_min") or 0)
                    except Exception:
                        tp = 0.0
                if tp > 0:
                    inp.loc[i, num] = inp.loc[i, num] * (90.0 / tp)
            k = create_kpis(create_metrics(inp))
            nm = match_player_name(player, k["Player"].tolist())
            if not nm:
                return {}
            parts.append(k[k["Player"] == nm].iloc[[0]])
        sub = pd.concat(parts, ignore_index=True)
        out = {}
        for kpi in REPORT_SPIDER_KPIS:
            if kpi in sub.columns:
                v = pd.to_numeric(sub[kpi], errors="coerce").mean()
                if pd.notna(v):
                    out[kpi] = float(v)
        if out:
            out["_n"] = len(parts)
            out["_source"] = "Bepro"
        return out
    except Exception as e:
        _warn(f"Bepro : indicateurs tactiques non calculés → {e}")
        return {}


def get_compo_minutes(pfc_kpi_all, player: str, match_rows: list) -> Optional[float]:
    """Temps de jeu d'après la composition codée dans Sportscode (colonne « Temps de jeu (en
    minutes) » des KPI, calculée par create_data) — méthode d'avant le GPS, utilisée en repli
    quand un match n'a ni GPS ni Bepro (ex. FC Mantois J3 U23). Temps EFFECTIF (séquences
    taguées) : ~50' pour un match complet. Somme sur les matchs sélectionnés, None si absent."""
    if pfc_kpi_all is None or not isinstance(pfc_kpi_all, pd.DataFrame) or pfc_kpi_all.empty \
            or "Player" not in pfc_kpi_all.columns or "Temps de jeu (en minutes)" not in pfc_kpi_all.columns:
        return None
    _names = pfc_kpi_all["Player"].astype(str)
    _target = nettoyer_nom_joueuse(player or "")
    df = pfc_kpi_all[_names.apply(nettoyer_nom_joueuse) == _target]
    if df.empty:
        _tk = nom_tokens(player or "")
        df = pfc_kpi_all[_names.apply(lambda n: len(nom_tokens(n) & _tk) >= 2)]
    if df.empty or "Date" not in df.columns:
        return None
    _dts = pd.to_datetime(df["Date"], dayfirst=True, errors="coerce").dt.normalize()
    total, n = 0.0, 0
    for r in match_rows:
        d = pd.to_datetime(r.get("date"), errors="coerce")
        if pd.isna(d):
            continue
        m_ = df[_dts == d.normalize()]
        if len(m_) > 1 and r.get("adversaire") and "Adversaire" in m_.columns:
            _an = normalize_str(r.get("adversaire"))
            m2 = m_[m_["Adversaire"].astype(str).apply(lambda a: _an in normalize_str(a) or normalize_str(a) in _an)]
            if not m2.empty:
                m_ = m2
        if not m_.empty:
            v = pd.to_numeric(m_["Temps de jeu (en minutes)"].iloc[0], errors="coerce")
            if pd.notna(v) and v > 0:
                total += float(v); n += 1
    return round(total, 1) if n else None


def report_kpi_scores(pfc_kpi_all, player: str, match_rows: list, gps_match_df=None) -> dict:
    """Indicateurs de l'araignée du rapport individuel : Bepro si tous les matchs sélectionnés
    ont un export Bepro (même source que les stats techniques), sinon Sportscode (pfc_kpi)."""
    b = get_bepro_kpi_scores(match_rows, player, gps_match_df)
    return b if b else get_match_kpi_scores(pfc_kpi_all, player, match_rows)


def get_bepro_stats_for_matches(match_rows: list, player: str) -> dict:
    """Stats Bepro d'une joueuse sur les matchs sélectionnés (lignes avec 'date' / 'adversaire').
    {} si aucun export Bepro ne correspond ou si la joueuse n'y figure pas. Les matchs sans
    export Bepro sont ignorés : l'appelant ne doit utiliser ce résultat que si TOUS les matchs
    sont couverts (sinon mélange de sources), d'où la clé "_complet"."""
    try:
        from bepro_utils import compute_bepro_player_stats, find_bepro_match
        bepro = _load_bepro_cached(_bepro_folder_signature())
        if not bepro:
            return {}
        dfs = [find_bepro_match(bepro, r.get("date"), r.get("adversaire", ""), _categorie_match_row(r))
               for r in match_rows]
        found = [d for d in dfs if d is not None]
        if not found:
            return {}
        s = compute_bepro_player_stats(pd.concat(found, ignore_index=True), player)
        if s:
            s["_complet"] = len(found) == len(match_rows)
        return s
    except Exception as e:
        _warn(f"Bepro: lecture impossible → {e}")
        return {}


# ─── DONNÉES TECHNICO-TACTIQUES ─────────────────────────────────────

def is_tactical_file(filename: str) -> bool:
    """Détecte un fichier tactique : PFC_VS__ ou contient des colonnes Timeline/Action."""
    fn = normalize_str(filename)
    return fn.startswith(normalize_str("PFC_VS")) or "pfc_vs" in fn


def parse_tactical_filename(filename: str) -> dict:
    """Extrait date, adversaire, journée et saison depuis le nom d'un fichier tactique.

    Formats connus :
      - PFC_VS__2526_U19F_HAC_J10_U19_07-12-2025.csv   -> 25/26 · J10 · HAC
      - PFC_VS_ 2425 U19F MHSC_P2J4_U19_02-03-2025.csv -> 24/25 · J04 · MHSC
      - U19_2_J02_Paris_FC_-_OL_Lyonnes_25_01_26.csv   -> J02 · OL Lyonnes
      - U19_2_J03_PSG_-_Paris_FC_07_02_26.csv          -> J03 · PSG
    """
    name = os.path.splitext(os.path.basename(filename))[0]
    info = {"date": None, "journee": "", "adversaire": "", "adv_norm": "", "saison": "", "label": name}

    # Saison : 4 chiffres AABB consecutifs (ex: 2526 = 25/26)
    sais_m = re.search(r'(?<![0-9])(\d{2})(\d{2})(?![0-9])', name)
    if sais_m:
        a1, a2 = int(sais_m.group(1)), int(sais_m.group(2))
        if 20 <= a1 <= 30 and a2 == a1 + 1:
            info["saison"] = f"{a1}/{a2}"

    # Date
    dt = extract_any_date_from_string(name)
    if dt is not None and pd.notna(dt):
        try:
            info["date"] = pd.Timestamp(dt).normalize()
        except Exception:
            pass

    # Journee P2J4 ou Jxx
    pj_m = re.search(r'[_\s]P\d+J(\d{1,2})[_\s]', name, re.IGNORECASE)
    j_m  = re.search(r'[_\s\-]J0*(\d{1,2})[_\s\-]', name, re.IGNORECASE)
    if pj_m:
        info["journee"] = pj_m.group(1).zfill(2)
    elif j_m:
        info["journee"] = j_m.group(1).zfill(2)

    # Adversaire
    adv = None
    # Cas 1 : PFC_VS__SSSS_CAT_ADV_Jxx
    adv_m = re.search(
        r'PFC_VS_[\s_]+\d{4}[\s_]+\w+[\s_]+([A-Za-z\u00C0-\u024F][\w\s]+?)[\s_]+(?:P\d+)?J\d+',
        name, re.IGNORECASE)
    if adv_m:
        adv = adv_m.group(1).replace("_", " ").strip()
    # Cas 2 : Paris_FC_-_ADV
    if not adv:
        m2 = re.search(r'Paris[_\s]+FC[_\s]*-[_\s]*([A-Za-z\u00C0-\u024F][A-Za-z\u00C0-\u024F_\s]+)', name, re.IGNORECASE)
        if m2:
            adv = m2.group(1).replace("_", " ").strip()
            adv = re.sub(r'\s*\d+\s*', ' ', adv).strip()
    # Cas 3 : ADV_-_Paris_FC
    if not adv:
        m3 = re.search(r'([A-Za-z\u00C0-\u024F][A-Za-z\u00C0-\u024F_\s]+?)[_\s]*-[_\s]*Paris', name, re.IGNORECASE)
        if m3:
            adv = m3.group(1).replace("_", " ").strip()
            adv = re.sub(r'\s*\d+\s*', ' ', adv).strip()
    if adv:
        adv = re.sub(r'\b(U19F?|U17|U16|U15|NAT|CSV)\b', '', adv, flags=re.IGNORECASE)
        adv = re.sub(r'\s{2,}', ' ', adv).strip(" _-")
        info["adversaire"] = adv
        info["adv_norm"]   = normalize_str(adv)

    return info

# ─── ÉVALUATIONS AUTO-MATCH ─────────────────────────────────────────────────

_ADV_NORM_MAP = {
    "le havre": "Le Havre", "havre": "Le Havre", "hac": "Le Havre",
    "havres": "Le Havre", "la havre": "Le Havre",
    "psg": "PSG", "paris sg": "PSG", "paris saint germain": "PSG",
    "paris so coeur": "Paris SO Cœur", "paris co": "Paris SO Cœur",
    "ol": "OL", "olympique lyonnais": "OL", "lyon": "OL",
    "losc": "LOSC", "lille": "LOSC", "lille(losc)": "LOSC",
    "qrm": "QRM", "quevilly rouen": "QRM", "quevilly rouen metrople": "QRM",
    "quevilly rouen metropole": "QRM",
    "le mans": "Le Mans", "le mans fc": "Le Mans", "man": "Le Mans",
    "fc nantes": "Nantes", "nantes": "Nantes",
    "fleury": "FC Fleury", "fc fleury": "FC Fleury",
    "fc 93": "FC 93", "fc93": "FC 93", "f93": "FC 93",
    "montpellier": "Montpellier", "monpellier": "Montpellier",
    "montfermeil": "Montfermeil", "monfermeil": "Montfermeil",
    "valenciennes": "Valenciennes", "valencienne": "Valenciennes",
    "dunkerque": "Dunkerque", "dunkirk": "Dunkerque", "usl dunkerque": "Dunkerque",
    "vga saint-maur": "VGA Saint-Maur", "vga saint maur": "VGA Saint-Maur",
    "st maur": "VGA Saint-Maur", "saint maur": "VGA Saint-Maur",
    "as sarcelles": "Sarcelles", "sarcelles": "Sarcelles",
    "villejuif": "Villejuif", "us villejuif": "Villejuif",
    "rueil malmaison": "Rueil-Malmaison", "reuil malmaison": "Rueil-Malmaison",
    "rueil-malmaison": "Rueil-Malmaison",
    "saint etienne": "Saint-Étienne", "saint-etienne": "Saint-Étienne",
    "as saint etienne": "Saint-Étienne",
    "torcy": "Torcy", "us torcy": "Torcy",
    "athis mons": "Athis-Mons", "bobigny": "Bobigny", "issy": "Issy",
    "pfc": "PFC (interne)", "paris fc": "PFC (interne)",
    "interne": "Opposition interne", "opposition interne": "Opposition interne",
}

_EVAL_DIMS = [
    ("tech_balle",  "Ma performance au niveau technique avec ballon",                "Tech. avec ballon"),
    ("tech_sballe", "Ma performance au niveau technique sans ballon",                "Tech. sans ballon"),
    ("tact_att",    "Ma performance au niveau tactique quand mon équipe a le ballon","Tactique attaque"),
    ("tact_def",    "Ma performance au niveau tactique quand mon équipe défend",     "Tactique défense"),
    ("physique",    "Ma performance physique",                                       "Physique"),
    ("mentale",     "Ma performance mentale",                                        "Mental"),
]

def _norm_name_eval(s):
    import unicodedata as _ud
    s = str(s).strip()
    s = _ud.normalize("NFKD", s)
    s = "".join(c for c in s if not _ud.combining(c))
    return " ".join(s.lower().split())

# ── Index de concordance basé sur N°Personne (Noms Prénoms Paris FC) ──────
# Format : nom_normalisé_variante → nom_canonique ("Prénom NOM.title()")
_PLAYER_CANON_MAP = {
    # AMMAR PARMENTIER Thania
    "thania ammar parmentier": "Thania Ammar Parmentier",
    "ammar parmentier thania": "Thania Ammar Parmentier",
    "ammar thania":            "Thania Ammar Parmentier",
    "thania ammar":            "Thania Ammar Parmentier",
    # BARADJI Aicha
    "aicha baradji":  "Aicha Baradji",
    "baradji aicha":  "Aicha Baradji",
    # BELKOUCHE Inès
    "ines belkouche":     "Inès Belkouche",
    "inès belkouche":     "Inès Belkouche",
    "belkouche ines":     "Inès Belkouche",
    "belkouche inès":     "Inès Belkouche",
    # BENYOUB Yousra (orthographe correcte = Yousra)
    "yousra benyoub":  "Yousra Benyoub",
    "youssra benyoub": "Yousra Benyoub",
    "benyoub yousra":  "Yousra Benyoub",
    "benyoub youssra": "Yousra Benyoub",
    # BOUDINE FAERBER Lana
    "lana boudine faerber": "Lana Boudine Faerber",
    "boudine faerber lana": "Lana Boudine Faerber",
    "lana boudine":         "Lana Boudine Faerber",
    "boudine lana":         "Lana Boudine Faerber",
    "faerber lana":         "Lana Boudine Faerber",
    # BUISSON Maelly
    "maelly buisson":  "Maelly Buisson",
    "buisson maelly":  "Maelly Buisson",
    "maelly buisson":  "Maelly Buisson",
    # CHERIF Asmaou
    "asmaou cherif": "Asmaou Cherif",
    "cherif asmaou": "Asmaou Cherif",
    # DESMAREST POUPLET Léonie
    "leonie desmarest pouplet": "Léonie Desmarest Pouplet",
    "desmarest pouplet leonie": "Léonie Desmarest Pouplet",
    "demarest leonie":          "Léonie Desmarest Pouplet",
    "louise demarest":          "Léonie Desmarest Pouplet",
    "demarest pouplet leonie":  "Léonie Desmarest Pouplet",
    "leonie demarest":          "Léonie Desmarest Pouplet",
    # DIARRA Kadiatou
    "kadiatou diarra": "Kadiatou Diarra",
    "diarra kadiatou": "Kadiatou Diarra",
    "diarra":          "Kadiatou Diarra",
    # DIAWARA Lahna
    "lahna diawara": "Lahna Diawara",
    "diawara lahna": "Lahna Diawara",
    # DUMANS Nina
    "nina dumans": "Nina Dumans",
    "dumans nina": "Nina Dumans",
    # EDOBOR Jannifer (prénom exact = Jannifer)
    "jannifer edobor":  "Jannifer Edobor",
    "jennifer edobor":  "Jannifer Edobor",
    "edobor jannifer":  "Jannifer Edobor",
    "edobor jennifer":  "Jannifer Edobor",
    # EXILIE LASCARIES Louane
    "louane exilie lascaries": "Louane Exilie Lascaries",
    "exilie lascaries louane": "Louane Exilie Lascaries",
    "louane exilie":           "Louane Exilie Lascaries",
    "louane lascaries":        "Louane Exilie Lascaries",
    "louane":                  "Louane Exilie Lascaries",
    # GANE BERNARDINO NaIssya
    "naissya gane bernardino":  "Naïssya Gane Bernardino",
    "gane bernardino naissya":  "Naïssya Gane Bernardino",
    "neissya gane bernardino":  "Naïssya Gane Bernardino",
    # GARBAA Dhalia
    "dhalia garbaa": "Dhalia Garbaa",
    "garbaa dhalia": "Dhalia Garbaa",
    # KANDEM Sasha (orthographe correcte = Kandem)
    "sasha kandem":  "Sasha Kandem",
    "kandem sasha":  "Sasha Kandem",
    "sasha kamdem":  "Sasha Kandem",
    "kamdem sasha":  "Sasha Kandem",
    # KAPINGA MUYA Shanice
    "shanice kapinga muya": "Shanice Kapinga Muya",
    "kapinga muya shanice": "Shanice Kapinga Muya",
    "shanice kapinga":      "Shanice Kapinga Muya",
    "kapinga shanice":      "Shanice Kapinga Muya",
    "shanice":              "Shanice Kapinga Muya",
    # LE FLOCH DOUHI Maissane
    "maissane le floch douhi": "Maissane Le Floch Douhi",
    "le floch douhi maissane": "Maissane Le Floch Douhi",
    "maissane le floch":       "Maissane Le Floch Douhi",
    # MANE Mélita
    "melita mane": "Mélita Mane",
    "mane melita": "Mélita Mane",
    # MEGEVAND Maelline
    "maelline megevand": "Maelline Megevand",
    "megevand maelline": "Maelline Megevand",
    # MINYEMECK Dissya
    "dissya minyemeck":        "Dissya Minyemeck",
    "minyemeck dissya":        "Dissya Minyemeck",
    "minyemeck sitbon dissya": "Dissya Minyemeck",
    # MUPFASONI Maëlline
    "maelline mupfasoni": "Maëlline Mupfasoni",
    "mupfasoni maelline": "Maëlline Mupfasoni",
    "maeline mupfasoni":  "Maëlline Mupfasoni",
    "mupfasoni maeline":  "Maëlline Mupfasoni",
    # MUSTIERE Ysoé
    "ysoe mustiere":    "Ysoé Mustiere",
    "mustiere ysoe":    "Ysoé Mustiere",
    "ysoé mustiere":    "Ysoé Mustiere",
    "ysoe":             "Ysoé Mustiere",
    # NIAKHATE Lina
    "lina niakhate": "Lina Niakhate",
    "niakhate lina": "Lina Niakhate",
    # PLANCHEZ Camille
    "camille planchez": "Camille Planchez",
    "planchez camille": "Camille Planchez",
    # RENAI Sylia
    "sylia renai": "Sylia Renai",
    "renai sylia": "Sylia Renai",
    # RUFFIEN Lou
    "lou ruffien":  "Lou Ruffien",
    "ruffien lou":  "Lou Ruffien",
    # SAMOUN Lisa
    "lisa samoun":  "Lisa Samoun",
    "samoun lisa":  "Lisa Samoun",
    # SEGUIN Romy
    "romy seguin":  "Romy Seguin",
    "seguin romy":  "Romy Seguin",
    # SIDIBÉ Oumou
    "oumou sidibe":  "Oumou Sidibé",
    "sidibe oumou":  "Oumou Sidibé",
    "sidibe":        "Oumou Sidibé",
    # SINANI Adela
    "adela sinani": "Adela Sinani",
    "sinani adela": "Adela Sinani",
    "sinan adela":  "Adela Sinani",
    "sinan adela":  "Adela Sinani",
    # TAE Odélia
    "odelia tae": "Odélia Tae",
    "tae odelia": "Odélia Tae",
    "odelia":     "Odélia Tae",
    # WAPELABWEBE Sharon
    "sharon wapelabwebe": "Sharon Wapelabwebe",
    "wapelabwebe sharon": "Sharon Wapelabwebe",
    "wapelabwbe sharon":  "Sharon Wapelabwebe",
    # YERRO Sharlie
    "sharlie yerro": "Sharlie Yerro",
    "yerro sharlie": "Sharlie Yerro",
    "sharlie":       "Sharlie Yerro",
}

# Index N°Personne → nom canonique (pour Feuille 1)
_PLAYER_NUM_MAP = {
    "2547741685": "Thania Ammar Parmentier",
    "9603284989": "Aicha Baradji",
    "9603122832": "Inès Belkouche",
    "2548318072": "Yousra Benyoub",
    "2548396657": "Lana Boudine Faerber",
    "9602369553": "Maelly Buisson",
    "2548230067": "Asmaou Cherif",
    "9602291868": "Léonie Desmarest Pouplet",
    "9602876832": "Kadiatou Diarra",
    "2546647096": "Lahna Diawara",
    "2548358507": "Nina Dumans",
    "9603683655": "Jannifer Edobor",
    "9602431834": "Louane Exilie Lascaries",
    "2548537463": "Naïssya Gane Bernardino",
    "2547043008": "Dhalia Garbaa",
    "2548316423": "Sasha Kandem",
    "9603080392": "Shanice Kapinga Muya",
    "2547591136": "Maissane Le Floch Douhi",
    "2548489402": "Mélita Mane",
    "2547423476": "Maelline Megevand",
    "2548521088": "Dissya Minyemeck",
    "2548165337": "Maëlline Mupfasoni",
    "9602524300": "Ysoé Mustiere",
    "9602268228": "Lina Niakhate",
    "2547337461": "Camille Planchez",
    "9602935882": "Sylia Renai",
    "9605261759": "Lou Ruffien",
    "2548432689": "Lisa Samoun",
    "2548485429": "Romy Seguin",
    "2548128828": "Oumou Sidibé",
    "9602445774": "Adela Sinani",
    "9602368102": "Odélia Tae",
    "9603698059": "Sharon Wapelabwebe",
    "2548583574": "Sharlie Yerro",
}

def _resolve_player_name(s: str) -> str:
    """Retourne le nom canonique à partir de n'importe quelle variante."""
    import unicodedata as _ud
    raw = str(s).strip()
    n = _ud.normalize("NFKD", raw)
    n = "".join(c for c in n if not _ud.combining(c))
    n = " ".join(n.lower().split())
    # Lookup exact
    if n in _PLAYER_CANON_MAP:
        return _PLAYER_CANON_MAP[n]
    # Lookup par tokens (tous les tokens du référentiel doivent être présents)
    n_toks = frozenset(n.split())
    for key, canon in _PLAYER_CANON_MAP.items():
        k_toks = frozenset(key.split())
        if k_toks and k_toks == n_toks:
            return canon
    # Fallback : inclure au moins nom+prénom si 2 tokens communs
    best, best_score = None, 0
    for key, canon in _PLAYER_CANON_MAP.items():
        k_toks = frozenset(key.split())
        inter = len(n_toks & k_toks)
        if inter >= 2 and inter > best_score:
            best, best_score = canon, inter
    return best or raw.title()

def _norm_adv_eval(s):
    import unicodedata as _ud
    raw = str(s).strip()
    n = _ud.normalize("NFKD", raw)
    n = "".join(c for c in n if not _ud.combining(c))
    n = " ".join(n.lower().split())
    if n in _ADV_NORM_MAP:
        return _ADV_NORM_MAP[n]
    for k, v in _ADV_NORM_MAP.items():
        if len(k) >= 3 and (k in n or n in k):
            return v
    return raw.strip().title()

@st.cache_data(ttl=1800, show_spinner=False)
def load_evaluations():
    """Charge les deux feuilles du fichier évaluation.
    Retourne (df_joueur, df_coach) — deux DataFrames nettoyés.
    """
    import glob
    candidates = [
        EVAL_LOCAL_PATH,
        os.path.join(DATA_FOLDER, EVAL_FILENAME),
        os.path.join(DATA_FOLDER, "evaluations.xlsx"),
        "/mnt/user-data/uploads/Auto-e_valuation_de_votre_match__post-match__1-231___1_.xlsx",
        "/mnt/user-data/uploads/Auto-e_valuation_de_votre_match__post-match__1-231_.xlsx",
    ]
    for _p in glob.glob(os.path.join(DATA_FOLDER, "*.xlsx")) + glob.glob(os.path.join(DATA_FOLDER, "*.xls")):
        _n = os.path.basename(_p).lower()
        if any(k in _n for k in ["eval","auto","post-match","post_match","evaluation"]) and _p not in candidates:
            candidates.append(_p)

    xl = None
    for p in candidates:
        if os.path.exists(p):
            try:
                xl = pd.ExcelFile(p)
                break
            except Exception:
                continue
    if xl is None:
        return pd.DataFrame(), pd.DataFrame()

    # ── Feuille joueuses (Sheet1 — export Microsoft Forms) ──────────────
    df_j = pd.DataFrame()
    if "Sheet1" in xl.sheet_names:
        raw = xl.parse("Sheet1")
        col_nom = "Ton Nom et Prénom"; col_date = "Date du jour"; col_adv = "Adversaire du jour"
        if col_nom in raw.columns:
            # Résoudre vers le nom canonique du référentiel
            raw["joueur_label"] = raw[col_nom].astype(str).apply(_resolve_player_name)
            raw["joueur_norm"]  = raw["joueur_label"].apply(_norm_name_eval)
            raw["date"] = pd.to_datetime(raw[col_date], errors="coerce")
            raw = raw[raw["date"].notna() & (raw["date"].dt.year >= 2020)].copy()
            raw["adversaire"] = raw[col_adv].astype(str).apply(_norm_adv_eval)
            for key, col, _ in _EVAL_DIMS:
                if col in raw.columns:
                    raw[key] = pd.to_numeric(raw[col], errors="coerce").clip(1, 5)
            dim_keys = [k for k, c, _ in _EVAL_DIMS if k in raw.columns]
            raw["score_global"] = raw[dim_keys].mean(axis=1).round(2)
            df_j = raw.sort_values("date", ascending=False).reset_index(drop=True)

    # ── Feuille coach (Feuille 1) ────────────────────────────────────────
    df_c = pd.DataFrame()
    coach_sheet = EVAL_COACH_SHEET if EVAL_COACH_SHEET in xl.sheet_names else None
    if coach_sheet:
        raw_c = xl.parse(coach_sheet)
        # Résolution par N°Personne (fiable à 100%) puis fallback par nom
        def _resolve_coach_row(row):
            num = str(int(row["N°Personne"])) if pd.notna(row.get("N°Personne")) else ""
            if num in _PLAYER_NUM_MAP:
                return _PLAYER_NUM_MAP[num]
            # Fallback : NOM + Prénom
            full = str(row.get("NOM","")).strip() + " " + str(row.get("Prénom","")).strip()
            return _resolve_player_name(full)
        raw_c["joueur_label"] = raw_c.apply(_resolve_coach_row, axis=1)
        raw_c["joueur_norm"]  = raw_c["joueur_label"].apply(_norm_name_eval)
        raw_c["date"] = pd.to_datetime(raw_c["Date"], errors="coerce")
        raw_c = raw_c[raw_c["date"].notna() & (raw_c["date"].dt.year >= 2020)].copy()
        raw_c["adversaire"] = raw_c["Adversaire"].astype(str).apply(_norm_adv_eval)

        # Mapping colonnes coach → clés standard
        _COACH_MAP = [
            ("tech_balle_c",  "Evaluation Technique avec Ballon Coach"),
            ("tech_sballe_c", "Evaluation Technique Défensive Coach"),
            ("tact_att_c",    "Evaluation Tactique Off Coach"),
            ("tact_def_c",    "Evaluation Tactique Def Coach"),
            ("physique_c",    "Evaluation Physique Coach"),
            ("mentale_c",     "Evaluation Mental Coach"),
        ]
        for key, col in _COACH_MAP:
            if col in raw_c.columns:
                raw_c[key] = pd.to_numeric(raw_c[col], errors="coerce").clip(1, 5)

        coach_keys = [k for k, c in _COACH_MAP if k in raw_c.columns]
        raw_c["score_global_c"] = raw_c[coach_keys].mean(axis=1).round(2)

        # Colonnes joueuse dans Feuille 1 (si remplies)
        _JOUEUR_MAP = [
            ("tech_balle",  "Evaluation Technique avec Ballon Joueuse"),
            ("tech_sballe", "Evaluation Technique Défensive Joueuse"),
            ("tact_att",    "Evaluation Tactique Off Joueuse"),
            ("tact_def",    "Evaluation Tactique Def Joueuse"),
            ("physique",    "Evaluation Physique Joueuse"),
            ("mentale",     "Evaluation Mental Joueuse"),
        ]
        for key, col in _JOUEUR_MAP:
            if col in raw_c.columns:
                raw_c[key] = pd.to_numeric(raw_c[col], errors="coerce").clip(1, 5)

        df_c = raw_c.sort_values("date", ascending=False).reset_index(drop=True)

    return df_j, df_c


def render_evaluation_page(user_profile, permissions, selected_saison="Toutes les saisons", joueuse=None):
    """joueuse : nom choisi dans le sélecteur commun de « Suivi de la performance ».
    Fourni, il remplace le filtre « Joueuse » de la page (plus de sélecteur dédié)."""
    import math, numpy as np
    st.header("⭐ Évaluations post-match")

    # ── Chargement et sync ────────────────────────────────────────────────
    # Toujours proposer le rechargement et l'upload en haut de page (admin)
    if check_permission(user_profile, "all", permissions):
        with st.expander("⚙️ Gestion du fichier d'évaluation", expanded=False):
            st.markdown("Le fichier doit se trouver dans `data/` sur le serveur. Options :")
            _up_col, _btn_col = st.columns([3, 1])
            with _up_col:
                uploaded = st.file_uploader(
                    "Upload direct du fichier Excel (Microsoft Forms + Feuille 1)",
                    type=["xlsx","xls"], key="eval_uploader"
                )
                if uploaded:
                    os.makedirs(DATA_FOLDER, exist_ok=True)
                    dest = os.path.join(DATA_FOLDER, "evaluations.xlsx")
                    with open(dest, "wb") as _fo:
                        _fo.write(uploaded.read())
                    st.cache_data.clear()
                    st.success("✅ Fichier enregistré — rechargement...")
                    st.rerun()
            with _btn_col:
                st.markdown("&nbsp;", unsafe_allow_html=True)
                if st.button("🔄 Recharger", key="eval_reload_btn"):
                    st.cache_data.clear(); st.rerun()

    df_j, df_c = load_evaluations()
    _j_ok = df_j is not None and not df_j.empty
    _c_ok = df_c is not None and not df_c.empty

    if not _j_ok and not _c_ok:
        st.warning("Aucune donnée trouvée. Utilise l'encart ci-dessus pour uploader le fichier Excel.")
        return

    # ── Filtre saison ──────────────────────────────────────────────────────
    _d_debut, _d_fin = _saison_date_range(selected_saison)
    if _d_debut is not None:
        if _j_ok:
            df_j = df_j[(df_j["date"] >= _d_debut) & (df_j["date"] <= _d_fin)].copy()
        if _c_ok:
            df_c = df_c[(df_c["date"] >= _d_debut) & (df_c["date"] <= _d_fin)].copy()
        _j_ok = not df_j.empty if _j_ok else False
        _c_ok = not df_c.empty if _c_ok else False
        saison_label = f" — Saison {selected_saison[:2]}/{selected_saison[2:]}"
    else:
        saison_label = ""

    # Diagnostic
    n_coach  = len(df_c[df_c[["tech_balle_c","tech_sballe_c","tact_att_c","tact_def_c","physique_c","mentale_c"]].notna().any(axis=1)]) if _c_ok and "tech_balle_c" in df_c.columns else 0
    n_joueur = len(df_j) if _j_ok else 0
    st.caption(f"📊 {n_coach} évaluations entraîneur · {n_joueur} auto-évaluations joueuses{saison_label}")

    # Noms des formulaires ramenés au nom officiel de l'Effectif
    if _j_ok:
        df_j = canon_df(df_j.copy(), "joueur_label")
    if _c_ok:
        df_c = canon_df(df_c.copy(), "joueur_label")

    # ── Clés dimensions ────────────────────────────────────────────────────
    dim_keys   = [k for k, c, _ in _EVAL_DIMS]
    dim_keys_c = [k+"_c" for k in dim_keys]
    dim_labels = [lbl for k, c, lbl in _EVAL_DIMS]

    # ── Filtres ────────────────────────────────────────────────────────────
    # Construire listes depuis Feuille 1 (source principale pour filtres)
    all_players = liste_effectif(
        (df_c["joueur_label"].dropna().tolist() if not df_c.empty else []) +
        (df_j["joueur_label"].dropna().tolist() if not df_j.empty else [])
    )
    all_adv = sorted(set(
        (df_c["adversaire"].dropna().tolist() if not df_c.empty else []) +
        (df_j["adversaire"].dropna().tolist() if not df_j.empty else [])
    ))
    all_cats = ["Toutes"] + sorted(df_c["Catégorie"].dropna().unique().tolist()) if not df_c.empty and "Catégorie" in df_c.columns else ["Toutes"]

    # Plage de dates disponible
    all_dates = pd.concat([
        df_c["date"].dropna() if not df_c.empty else pd.Series(dtype="datetime64[ns]"),
        df_j["date"].dropna() if not df_j.empty else pd.Series(dtype="datetime64[ns]"),
    ])
    _min_date = all_dates.min().date() if not all_dates.empty else pd.Timestamp("2024-01-01").date()
    _max_date = all_dates.max().date() if not all_dates.empty else pd.Timestamp.today().date()

    # Sélecteur commun : correspondance par tokens de nom (ordre et casse
    # indifférents), en gardant la joueuse qui partage le plus de tokens.
    if joueuse is not None:
        _j_tok = nom_tokens(joueuse)
        _j_best = max(((len(nom_tokens(p) & _j_tok), p) for p in all_players),
                      key=lambda s: s[0], default=(0, None))
        if _j_best[0] == 0:
            st.info(f"Aucune évaluation pour **{joueuse}**.")
            return
        sel_player = _j_best[1]

    # ── Filtres (repliés par défaut) ───────────────────────────────────────
    with st.expander("🔍 Filtres", expanded=False):
        # Ligne 1 : filtres texte
        col_f1, col_f2, col_f3 = st.columns(3)
        with col_f1:
            if joueuse is None:
                sel_player = st.selectbox("Joueuse", ["Toutes"] + all_players, key="eval_player_sel")
        with col_f2:
            sel_adv = st.selectbox("Adversaire", ["Tous"] + all_adv, key="eval_adv_sel")
        with col_f3:
            sel_cat = st.selectbox("Catégorie", all_cats, key="eval_cat_sel")

        # Ligne 2 : bornes de dates
        col_d1, col_d2, col_d3 = st.columns([1, 1, 1])

        # Initialiser les dates dans session_state (une seule fois, sans conflit avec les widgets)
        st.session_state.setdefault("eval_date_debut", _min_date)
        st.session_state.setdefault("eval_date_fin", _max_date)
        if st.session_state["eval_date_debut"] < _min_date or st.session_state["eval_date_debut"] > _max_date:
            st.session_state["eval_date_debut"] = _min_date
        if st.session_state["eval_date_fin"] < _min_date or st.session_state["eval_date_fin"] > _max_date:
            st.session_state["eval_date_fin"] = _max_date

        with col_d3:
            st.markdown("&nbsp;", unsafe_allow_html=True)
            if st.button("↺ Réinitialiser les dates", key="eval_reset_dates"):
                st.session_state["eval_date_debut"] = _min_date
                st.session_state["eval_date_fin"]   = _max_date
                st.rerun()

        with col_d1:
            date_debut = st.date_input(
                "Date début",
                min_value=_min_date, max_value=_max_date,
                key="eval_date_debut"
            )
        with col_d2:
            date_fin = st.date_input(
                "Date fin",
                min_value=_min_date, max_value=_max_date,
                key="eval_date_fin"
            )

    def _filter(df, is_coach=False):
        if df is None or df.empty: return df
        fdf = df.copy()
        if sel_player != "Toutes":
            canon = _resolve_player_name(sel_player)
            canon_norm = _norm_name_eval(canon)
            fdf = fdf[fdf["joueur_norm"] == canon_norm]
        if sel_adv != "Tous":
            fdf = fdf[fdf["adversaire"] == sel_adv]
        if is_coach and sel_cat != "Toutes" and "Catégorie" in fdf.columns:
            fdf = fdf[fdf["Catégorie"] == sel_cat]
        # Filtre dates
        fdf = fdf[
            (fdf["date"].dt.date >= date_debut) &
            (fdf["date"].dt.date <= date_fin)
        ]
        return fdf

    fc = _filter(df_c, is_coach=True)
    fj = _filter(df_j, is_coach=False)

    # ── Appariement coach + joueuse ─────────────────────────────────────────
    # Clé primaire : joueur_norm + adversaire (fiable car dates souvent décalées
    # entre Sheet1/Forms et Feuille1/coach)

    if not fc.empty and not fj.empty:
        fc["_pair_key"] = fc["joueur_norm"] + "__" + fc["adversaire"].fillna("").astype(str)
        fj["_pair_key"] = fj["joueur_norm"] + "__" + fj["adversaire"].fillna("").astype(str)
        common_keys = set(fc["_pair_key"]) & set(fj["_pair_key"])

        if common_keys:
            fc = fc[fc["_pair_key"].isin(common_keys)].drop(columns=["_pair_key"])
            fj = fj[fj["_pair_key"].isin(common_keys)].drop(columns=["_pair_key"])
        else:
            # Fallback : joueur_norm seul
            if "_pair_key" in fc.columns: fc = fc.drop(columns=["_pair_key"])
            if "_pair_key" in fj.columns: fj = fj.drop(columns=["_pair_key"])
            paired_norms = set(fc["joueur_norm"]) & set(fj["joueur_norm"])
            fc = fc[fc["joueur_norm"].isin(paired_norms)]
            fj = fj[fj["joueur_norm"].isin(paired_norms)]

    elif not fc.empty and fj.empty:
        joueur_cols_f1 = [k for k in [k for k,c,_ in _EVAL_DIMS] if k in fc.columns]
        fc_with_j = fc.dropna(subset=joueur_cols_f1, how="all") if joueur_cols_f1 else pd.DataFrame()
        if fc_with_j.empty:
            st.info("Aucune paire Coach + Joueuse trouvée sur cette sélection.")
            return
        fc = fc_with_j

    n_pairs = min(len(fc), len(fj)) if not fj.empty else len(fc)
    st.caption(f"📊 {n_pairs} évaluations appariées (coach + joueuse)")

    # ══════════════════════════════════════════════════════════════════
    # VUE PAR JOUEUSE — radar + écarts + évolution
    # ══════════════════════════════════════════════════════════════════
    if sel_player != "Toutes":
        st.markdown(f"#### 🎯 Profil — {sel_player}")

        # Moyennes
        moy_c = fc[dim_keys_c].mean() if not fc.empty else pd.Series({k: float("nan") for k in dim_keys_c})
        moy_j = fj[dim_keys].mean()   if not fj.empty else pd.Series({k: float("nan") for k in dim_keys})

        n_c = len(fc.dropna(subset=dim_keys_c, how="all")) if not fc.empty else 0
        n_j = len(fj.dropna(subset=dim_keys, how="all"))  if not fj.empty else 0

        # Radar comparatif
        col_rad, col_ec = st.columns([1, 1])
        with col_rad:
          with MPL_LOCK:
            fig_r, ax_r = plt.subplots(figsize=(4.5, 4.5), subplot_kw=dict(polar=True), dpi=90)
            fig_r.patch.set_facecolor("#061A40"); ax_r.set_facecolor("#0E2B5E")
            N = len(dim_keys)
            angles = [n / float(N) * 2 * math.pi for n in range(N)] + [0]

            def _plot_radar(ax, vals, color, label, alpha_fill=0.2):
                v = [v if not (isinstance(v, float) and math.isnan(v)) else 0 for v in vals] + [vals[0] if vals else 0]
                ax.plot(angles, v, "o-", linewidth=2, color=color, label=label)
                ax.fill(angles, v, alpha=alpha_fill, color=color)

            if n_c > 0:
                _plot_radar(ax_r, moy_c.tolist(), "#1FA8E0", f"Coach (n={n_c})", 0.15)
            if n_j > 0:
                _plot_radar(ax_r, moy_j.tolist(), "#FFD700", f"Joueuse (n={n_j})", 0.15)

            ax_r.set_xticks(angles[:-1])
            ax_r.set_xticklabels(dim_labels, size=8, color="#C8D8E8")
            ax_r.set_ylim(0, 5); ax_r.set_yticks([1,2,3,4,5])
            ax_r.set_yticklabels(["1","2","3","4","5"], size=7, color="#9FB8D8")
            ax_r.spines["polar"].set_color("#2A4A7A"); ax_r.grid(color="#2A4A7A", linewidth=0.8)
            ax_r.legend(loc="upper right", bbox_to_anchor=(1.35, 1.15), fontsize=8,
                        facecolor="#0E2B5E", edgecolor="#2A4A7A", labelcolor="#C8D8E8")
            fig_r.tight_layout(); st.pyplot(fig_r, width="stretch"); plt.close(fig_r)

        with col_ec:
            st.markdown("**Écarts Coach − Joueuse par dimension**")
            for i, (k, c, lbl) in enumerate(_EVAL_DIMS):
                vc = moy_c.get(k+"_c", float("nan"))
                vj = moy_j.get(k, float("nan"))
                if math.isnan(vc) and math.isnan(vj):
                    continue
                ecart = (vc - vj) if not (math.isnan(vc) or math.isnan(vj)) else float("nan")
                c_coach  = f"{vc:.2f}" if not math.isnan(vc) else "—"
                c_joueur = f"{vj:.2f}" if not math.isnan(vj) else "—"
                if math.isnan(ecart):
                    c_ecart, c_color = "—", "#9FB8D8"
                elif ecart > 0.3:
                    c_ecart, c_color = f"−{abs(ecart):.1f}", "#EF4444"  # coach < joueuse → surestimation
                elif ecart < -0.3:
                    c_ecart, c_color = f"+{abs(ecart):.1f}", "#10B981"   # coach > joueuse → sous-estimation
                else:
                    c_ecart, c_color = f"≈{ecart:+.1f}", "#9FB8D8"
                st.markdown(
                    f"<div style='display:flex;align-items:center;justify-content:space-between;"
                    f"padding:6px 0;border-bottom:1px solid #2A4A7A;font-size:12px;'>"
                    f"<span style='color:#C8D8E8;width:110px;'>{lbl}</span>"
                    f"<span style='color:#1FA8E0;width:50px;text-align:center;'>C: {c_coach}</span>"
                    f"<span style='color:#FFD700;width:50px;text-align:center;'>J: {c_joueur}</span>"
                    f"<span style='color:{c_color};font-weight:700;width:50px;text-align:right;'>{c_ecart}</span>"
                    f"</div>", unsafe_allow_html=True)
            st.markdown("<div style='font-size:10px;color:#9FB8D8;margin-top:8px;'>"
                        "🔵 Coach · 🟡 Joueuse · Écart = Coach − Joueuse<br>"
                        "<span style='color:#10B981'>+</span> joueuse se sous-estime · "
                        "<span style='color:#EF4444'>−</span> joueuse se surestime</div>",
                        unsafe_allow_html=True)

        # Évolution temporelle avec écarts
        matches_c = fc.dropna(subset=dim_keys_c, how="all").sort_values("date") if not fc.empty else pd.DataFrame()
        if len(matches_c) > 0:
          with MPL_LOCK:
            st.markdown("#### 📈 Évolution des écarts par match")
            fig_ev, axes = plt.subplots(2, 1, figsize=(11, 6), dpi=90,
                                        gridspec_kw={"height_ratios": [2, 1]})
            fig_ev.patch.set_facecolor("#061A40")

            ax1, ax2 = axes
            for ax in axes: ax.set_facecolor("#061A40")

            colors_dim = ["#1FA8E0","#4db8e8","#FFD700","#38BDF8","#10B981","#F59E0B"]
            x = list(range(len(matches_c)))
            xlabels = (matches_c["date"].dt.strftime("%d/%m") + "\n" + matches_c["adversaire"]).tolist()

            # Plot coach + joueuse par dimension
            for i,(k,c,lbl) in enumerate(_EVAL_DIMS):
                kc = k+"_c"
                if kc in matches_c.columns:
                    ax1.plot(x, matches_c[kc].tolist(), "o-", color=colors_dim[i],
                             linewidth=1.5, markersize=5, label=lbl, alpha=0.85)
                    # Joueuse en pointillé (depuis Feuille 1 si dispo)
                    if k in matches_c.columns and matches_c[k].notna().any():
                        ax1.plot(x, matches_c[k].tolist(), "--", color=colors_dim[i],
                                 linewidth=1, markersize=3, alpha=0.5)

            ax1.set_ylim(0.5, 5.5); ax1.set_yticks([1,2,3,4,5])
            ax1.set_ylabel("Note /5", color="#9FB8D8", fontsize=9)
            ax1.yaxis.grid(True, color="#2A4A7A", linewidth=0.5, alpha=0.7)
            ax1.tick_params(colors="#9FB8D8", labelsize=8)
            ax1.set_xticks([]); ax1.set_axisbelow(True)
            for sp in ["top","right"]: ax1.spines[sp].set_visible(False)
            for sp in ["bottom","left"]: ax1.spines[sp].set_color("#2A4A7A")
            ax1.legend(fontsize=7, facecolor="#0E2B5E", edgecolor="#2A4A7A",
                       labelcolor="#C8D8E8", loc="upper right", ncol=3)
            ax1.set_title("— Coach  ·  -- Joueuse (Feuille 1)", color="#9FB8D8", fontsize=8, loc="left")

            # Écart global par match (score_global_c - score_global_j de Feuille 1)
            if "score_global_c" in matches_c.columns and "score_global" in matches_c.columns:
                ecarts = (matches_c["score_global_c"] - matches_c["score_global"]).tolist()
                bar_colors = ["#10B981" if e > 0.2 else "#EF4444" if e < -0.2 else "#9FB8D8" for e in ecarts]
                ax2.bar(x, ecarts, color=bar_colors, edgecolor="#061A40", linewidth=0.5)
                ax2.axhline(0, color="#C8D8E8", linewidth=0.8, alpha=0.5)
                ax2.set_ylabel("Écart moy.", color="#9FB8D8", fontsize=8)
                ax2.set_ylim(-2.5, 2.5)
            ax2.set_xticks(x); ax2.set_xticklabels(xlabels, rotation=0, ha="center", fontsize=7, color="#C8D8E8")
            ax2.tick_params(colors="#9FB8D8", labelsize=7)
            ax2.yaxis.grid(True, color="#2A4A7A", linewidth=0.5, alpha=0.7)
            ax2.set_axisbelow(True)
            for sp in ["top","right"]: ax2.spines[sp].set_visible(False)
            for sp in ["bottom","left"]: ax2.spines[sp].set_color("#2A4A7A")

            fig_ev.subplots_adjust(bottom=0.18, top=0.95, left=0.06, right=0.98, hspace=0.08)
            st.pyplot(fig_ev, width="stretch"); plt.close(fig_ev)

    # ══════════════════════════════════════════════════════════════════
    # VUE ÉQUIPE — heatmap écarts
    # ══════════════════════════════════════════════════════════════════
    st.divider()
    st.markdown("#### 👥 Vue équipe — Écarts Coach / Joueuse" +
                (f" · {sel_adv}" if sel_adv != "Tous" else "") +
                (f" · {sel_cat}" if sel_cat != "Toutes" else ""))

    if not fc.empty:
        grp_c = fc.groupby("joueur_label")[dim_keys_c + ["score_global_c"]].mean().round(2)

        # Notes joueuse : depuis fj (Sheet1) en priorité, sinon depuis Feuille 1
        joueur_in_c = [k for k in dim_keys if k in fc.columns and fc[k].notna().any()]
        if not fj.empty:
            grp_j = fj.groupby("joueur_label")[dim_keys].mean().round(2)
            # Ajouter score_global
            grp_j["score_global"] = grp_j[dim_keys].mean(axis=1).round(2)
        elif joueur_in_c:
            grp_j = fc.groupby("joueur_label")[joueur_in_c].mean().round(2)
            grp_j["score_global"] = grp_j[joueur_in_c].mean(axis=1).round(2)
        else:
            grp_j = pd.DataFrame()

        # Ne garder que les joueuses présentes dans les deux sources
        if not grp_j.empty:
            common_players = grp_c.index.intersection(grp_j.index)
            grp_c = grp_c.loc[common_players]
            grp_j = grp_j.loc[common_players]
        else:
            common_players = grp_c.index

        if len(common_players) == 0:
            st.info("Aucune joueuse avec les deux évaluations sur cette sélection.")
        else:
            # Matrice écarts
            ecart_mat = pd.DataFrame(index=common_players)
            for k, c, lbl in _EVAL_DIMS:
                kc = k + "_c"
                if kc in grp_c.columns and k in grp_j.columns:
                    ecart_mat[lbl] = (grp_c[kc] - grp_j[k]).round(2)
                else:
                    ecart_mat[lbl] = float("nan")
            ecart_mat["Score coach"]   = grp_c["score_global_c"].round(2)
            ecart_mat["Score joueuse"] = grp_j["score_global"].round(2) if "score_global" in grp_j.columns else float("nan")
            ecart_mat["Écart global"]  = (ecart_mat["Score coach"] - ecart_mat["Score joueuse"]).round(2)
            ecart_mat = ecart_mat.sort_values("Score coach", ascending=False)

            col_tab, col_hm = st.columns([1, 1])
            with col_tab:
                st.markdown("**Comparaison Coach / Joueuse**")
                disp_cols = {k+"_c": lbl+" C" for k,c,lbl in _EVAL_DIMS if k+"_c" in grp_c.columns}
                disp = grp_c.rename(columns=disp_cols).copy()
                if not grp_j.empty:
                    for k, c, lbl in _EVAL_DIMS:
                        if k in grp_j.columns:
                            disp[lbl+" J"] = grp_j[k]
                disp["Moy. coach"]   = grp_c["score_global_c"]
                disp["Moy. joueuse"] = grp_j["score_global"] if "score_global" in grp_j.columns else float("nan")
                disp["Écart"]        = ecart_mat["Écart global"]
                disp.index.name = "Joueuse"
                st.dataframe(
                    disp[["Moy. coach","Moy. joueuse","Écart"]].style
                    .background_gradient(subset=["Moy. coach"], cmap="Blues", vmin=1, vmax=5)
                    .background_gradient(subset=["Écart"], cmap="RdYlGn_r", vmin=-2, vmax=2),
                    width="stretch"
                )

            with col_hm:
                ec_cols = [lbl for k,c,lbl in _EVAL_DIMS if lbl in ecart_mat.columns and not ecart_mat[lbl].isna().all()]
                if ec_cols:
                  with MPL_LOCK:
                    st.markdown("**Heatmap des écarts (Coach − Joueuse)**")
                    fig_h, ax_h = plt.subplots(figsize=(5, max(3, len(ecart_mat)*0.45+1)), dpi=90)
                    fig_h.patch.set_facecolor("#061A40"); ax_h.set_facecolor("#061A40")
                    mat = ecart_mat[ec_cols].values.astype(float)
                    import matplotlib.colors as mcolors
                    cmap = plt.cm.RdYlGn
                    norm = mcolors.TwoSlopeNorm(vmin=-2, vcenter=0, vmax=2)
                    im = ax_h.imshow(mat, aspect="auto", cmap=cmap, norm=norm)
                    ax_h.set_xticks(range(len(ec_cols)))
                    ax_h.set_xticklabels(ec_cols, rotation=30, ha="right", fontsize=7, color="#C8D8E8")
                    ax_h.set_yticks(range(len(ecart_mat)))
                    ax_h.set_yticklabels(ecart_mat.index.tolist(), fontsize=8, color="#C8D8E8")
                    for i in range(mat.shape[0]):
                        for j in range(mat.shape[1]):
                            v = mat[i,j]
                            if not math.isnan(v):
                                ax_h.text(j, i, f"{v:+.1f}", ha="center", va="center",
                                          fontsize=7, color="#061A40", fontweight="bold")
                    cb = plt.colorbar(im, ax=ax_h, fraction=0.03, pad=0.04)
                    cb.ax.tick_params(colors="#9FB8D8", labelsize=7)
                    cb.set_label("Coach − Joueuse", color="#9FB8D8", fontsize=7)
                    fig_h.tight_layout(); st.pyplot(fig_h, width="stretch"); plt.close(fig_h)
                else:
                    st.info("Pas assez de paires Coach/Joueuse pour calculer les écarts.")

    # ── Détail ─────────────────────────────────────────────────────────────
    st.divider()
    with st.expander("📋 Détail toutes les lignes (Feuille entraîneurs)"):
        if not fc.empty:
            show_cols = ["date","joueur_label","adversaire"] + (["Catégorie"] if "Catégorie" in fc.columns else []) + dim_keys_c + ["score_global_c"]
            det = fc[[c for c in show_cols if c in fc.columns]].copy()
            det["date"] = det["date"].dt.strftime("%d/%m/%Y")
            rn = {"date":"Date","joueur_label":"Joueuse","adversaire":"Adversaire","score_global_c":"Moy. coach"}
            rn.update({k+"_c": lbl+" (C)" for k,c,lbl in _EVAL_DIMS})
            st.dataframe(det.rename(columns=rn), width="stretch", hide_index=True)

    if check_permission(user_profile, "all", permissions):
        if st.button("🔄 Recharger les évaluations", key="eval_reload_admin"):
            st.cache_data.clear(); st.rerun()

@st.cache_data(ttl=1800, show_spinner=False)
def load_tactical_files() -> list:
    """Charge tous les fichiers tactiques CSV depuis TACTICAL_FOLDER.
    Retourne une liste de dicts : {path, date, journee, adversaire, adv_norm, df}
    """
    import re
    results = []
    search_dirs = [TACTICAL_FOLDER, "data/tactical"]
    seen = set()

    # ── Pré-passe : dédoublonnage par match (date, journée, adversaire) ──
    # Un renommage de catégorie sur Drive (ex. "U19" -> "U19F") laisse
    # l'ancien fichier orphelin en local sans le supprimer — on ne garde
    # que le fichier le plus récent par match, sinon le rapport individuel
    # compile (et double) les données des deux fichiers du même match.
    _candidates = []
    for folder in search_dirs:
        if not os.path.exists(folder):
            continue
        for f in os.listdir(folder):
            if not f.lower().endswith(".csv"):
                continue
            if not is_tactical_file(f):
                continue
            full = os.path.join(folder, f)
            if full in seen:
                continue
            seen.add(full)
            _pinfo = parse_tactical_filename(f)
            # Même clé que le dédoublonnage des KPI (collect_data) : (journée, catégorie, date)
            # lues dans le nom PFC_VS_<…>_<J>_<cat>_<date>. L'ancienne clé (date, journée,
            # adversaire) laissait passer un même match sous deux graphies d'adversaire
            # (« AAS Sarcelles » / « Sarcelles ») → liste des matchs ≠ stats KPI.
            _parts = os.path.splitext(f)[0].split("_")
            if len(_parts) >= 6:
                _key = ("kpi", _parts[3], _parts[4], _parts[5])
            else:
                _key = (_pinfo.get("date"), _pinfo.get("journee"), _pinfo.get("adv_norm")) if _pinfo.get("date") is not None else full
            try:
                _mtime = os.path.getmtime(full)
            except OSError:
                continue
            _candidates.append((full, f, _key, _mtime))

    # Exception : un export collectif + un export individuel du même match sont complémentaires
    # → réunis (import_csv.paire_complementaire / fusionner_sportscode) au lieu d'en ignorer un.
    from import_csv import paire_complementaire, fusionner_sportscode
    _par_cle = {}
    for full, f, key, mtime in _candidates:
        _par_cle.setdefault(key, []).append((full, mtime))
    _files_to_keep, _complement = set(), {}
    for _lst in _par_cle.values():
        _paire = paire_complementaire([p for p, _ in _lst]) if len(_lst) > 1 else None
        if _paire:
            _files_to_keep.add(_paire[0])
            _complement[_paire[0]] = _paire[1]
        else:
            _files_to_keep.add(max(_lst, key=lambda x: x[1])[0])
    for full, f, key, mtime in _candidates:
        if full not in _files_to_keep and full not in _complement.values():
            _warn(f"Tactique: {f} ignoré — doublon d'un même match (fichier plus récent conservé)")

    for full, f, key, mtime in _candidates:
        if full not in _files_to_keep:
            continue
        try:
            df = nettoyer_tags_sportscode(read_csv_auto(full))
            if full in _complement:  # export individuel + export collectif du même match
                df = fusionner_sportscode(df, nettoyer_tags_sportscode(read_csv_auto(_complement[full])))
            # Vérification : doit avoir Timeline et Row (colonnes Sportscode).
            # "Action" n'existe que si des lignes joueuses ont été taguées : un
            # match taggé uniquement collectivement (PFC / adversaire / transitions,
            # ex. LOSC J3 26/27) n'a pas cette colonne mais doit rester visible.
            if "Timeline" not in df.columns or "Row" not in df.columns:
                continue
            if "Action" not in df.columns:
                df["Action"] = np.nan
            info = parse_tactical_filename(f)

            # ── Enrichissement depuis la colonne Timeline ──────────────────
            _tl = str(df["Timeline"].dropna().iloc[0]) if not df["Timeline"].dropna().empty else ""
            if _tl:
                _adv_m = re.search(r"paris\s*fc\s*[-–]\s*(.+)|(.+)\s*[-–]\s*paris\s*fc", _tl, re.IGNORECASE)
                if _adv_m:
                    _adv = (_adv_m.group(1) or _adv_m.group(2) or "").strip()
                    if _adv:
                        info["adversaire"] = _adv
                        info["adv_norm"]   = normalize_str(_adv)
                if not info["journee"]:
                    _pj = re.search(r'P\d+J(\d{1,2})', _tl, re.IGNORECASE)
                    _jm = re.search(r'\bJ(\d{1,2})\b', _tl, re.IGNORECASE)
                    if _pj:   info["journee"] = _pj.group(1).zfill(2)
                    elif _jm: info["journee"] = _jm.group(1).zfill(2)
                _comp_m = re.search(r'^([A-Za-z0-9]+(?:\s[A-Za-z0-9]+)?)\s+(?:P\d+)?J\d+', _tl, re.IGNORECASE)
                if _comp_m:
                    info["competition"] = _comp_m.group(1).strip()

            # ── Enrichissement prioritaire depuis colonnes CSV ─────────────
            # Les colonnes Compétition, Journée, Teamersaire sont dans les
            # lignes de l'adversaire (Row == nom_adversaire) — source fiable.
            _adv_rows = df[df["Row"].notna() & ~df["Row"].isin({"START","PFC",""})] if "Row" in df.columns else pd.DataFrame()

            # Valeurs les plus fréquentes, pas la 1re cellule : une ligne parasite recopiée
            # d'un autre projet Sportscode (Angers J5 : « Guingamp / J0 / Amical » sur 1 ligne
            # contre 312 « Angers sco / J5 / U19 Nat ») renommait tout le match.
            # Compétition depuis colonne CSV (ex: "U19 Nat")
            if "Compétition" in df.columns:
                _comp_vals = df["Compétition"].dropna().apply(lambda x: str(x).split(",")[0].strip())
                if not _comp_vals.empty:
                    info["competition"] = _comp_vals.mode().iloc[0]

            # Journée depuis colonne CSV (prioritaire sur Timeline/filename)
            if "Journée" in df.columns:
                _jour_vals = df["Journée"].dropna().apply(lambda x: str(x).split(",")[0].strip())
                if not _jour_vals.empty:
                    try:
                        info["journee"] = str(int(float(_jour_vals.mode().iloc[0]))).zfill(2)
                    except Exception:
                        info["journee"] = _jour_vals.mode().iloc[0].zfill(2)

            # Adversaire depuis Teamersaire (valeur exacte du nom de l'équipe adverse)
            if "Teamersaire" in df.columns:
                _team_vals = df["Teamersaire"].dropna().apply(lambda x: str(x).split(",")[0].strip())
                if not _team_vals.empty:
                    _adv_csv = _team_vals.mode().iloc[0]
                    if _adv_csv:
                        info["adversaire"] = _adv_csv
                        info["adv_norm"]   = normalize_str(_adv_csv)

            results.append({**info, "path": full, "filename": f, "df": df})
        except Exception as e:
            _warn(f"Tactique: impossible de lire {f} → {e}")
            continue

    return results


def get_tactical_files(force_reload: bool = False) -> list:
    """Charge les fichiers tactiques avec cache session_state.
    Évite les doubles chargements entre onglets.
    Invalidé par 'Mettre à jour la base' (force_reload=True).
    """
    _key = "_tactical_files_cache"
    if force_reload:
        st.session_state.pop(_key, None)
    if _key not in st.session_state or not st.session_state[_key]:
        st.session_state[_key] = load_tactical_files()
    return st.session_state[_key]


def filter_tactical_by_saison(tactical_files: list, selected_saison: str) -> list:
    """Filtre la liste des fichiers tactiques par saison sélectionnée."""
    if not selected_saison or selected_saison == "Toutes les saisons":
        return tactical_files
    filtered = []
    for tac in tactical_files:
        saison = tac.get("saison", "") or ""
        # Normaliser : "2526" matche "25/26" ou "2526" ou "2025/2026"
        saison_norm = saison.replace("/","").replace("20","")[:4]
        sel_norm = selected_saison.replace("/","").replace("20","")[:4]
        if saison_norm == sel_norm or selected_saison in saison or saison in selected_saison:
            filtered.append(tac)
    return filtered


def _saison_date_range(selected_saison: str):
    """Retourne (date_debut, date_fin) pour une saison donnée au format "YYZZ"
    (ex. "2627" → 1er juillet 2026 – 30 juin 2027). Générique : pas besoin de
    mettre à jour cette fonction à chaque nouvelle saison."""
    _m = re.match(r'^(\d{2})(\d{2})$', str(selected_saison or ""))
    if not _m:
        return None, None
    _a1, _a2 = int(_m.group(1)), int(_m.group(2))
    if _a2 != (_a1 + 1) % 100:
        return None, None
    _y1 = 2000 + _a1
    _y2 = _y1 + 1
    return pd.Timestamp(f"{_y1}-07-01"), pd.Timestamp(f"{_y2}-06-30")


def _filter_player_rows(df_tactic, player_name):
    if "Row" not in df_tactic.columns:
        return df_tactic.iloc[0:0]
    player_norm = normalize_str(player_name)
    mask = df_tactic["Row"].dropna().apply(
        lambda x: normalize_str(str(x)) == player_norm or
                  player_norm in normalize_str(str(x)) or
                  normalize_str(str(x)) in player_norm
    )
    d = df_tactic[mask].copy()
    if d.empty:
        for tok in [t for t in player_norm.split() if len(t) > 2]:
            m2 = df_tactic["Row"].dropna().apply(lambda x: tok in normalize_str(str(x)))
            if m2.sum() > 0:
                return df_tactic[m2].copy()
    return d


def compute_tactical_stats(df_tactic, player_name):
    """Calcule les stats technico-tactiques complètes pour une joueuse."""
    from collections import Counter
    d = _filter_player_rows(df_tactic, player_name)
    if d.empty:
        return {}
    stats = {"nom_row": d["Row"].iloc[0] if "Row" in d.columns else player_name}

    # PASSES
    pass_rows = d[d["Passe"].notna()].copy() if "Passe" in d.columns else d.iloc[0:0]
    all_pass = [a.strip() for cell in pass_rows["Passe"].dropna() for a in str(cell).split(",")] if "Passe" in pass_rows.columns else []
    p_ok = all_pass.count("Réussie")
    p_ko = all_pass.count("Ratée")
    c_ok = sum(1 for _, r in pass_rows.iterrows() if "Courte" in str(r.get("Passe","")) and "Réussie" in str(r.get("Passe","")))
    c_ko = sum(1 for _, r in pass_rows.iterrows() if "Courte" in str(r.get("Passe","")) and "Ratée"   in str(r.get("Passe","")))
    l_ok = sum(1 for _, r in pass_rows.iterrows() if "Longue" in str(r.get("Passe","")) and "Réussie" in str(r.get("Passe","")))
    l_ko = sum(1 for _, r in pass_rows.iterrows() if "Longue" in str(r.get("Passe","")) and "Ratée"   in str(r.get("Passe","")))
    stats.update({"passes_ok":p_ok,"passes_ko":p_ko,"courtes_ok":c_ok,"courtes_ko":c_ko,"longues_ok":l_ok,"longues_ko":l_ko})

    # Coordonnées Sportscode : 1-80 sur les deux axes
    # SVG viewBox : 0-100 (longueur) x 0-68 (largeur)
    _FIELD_MAX = 80.0
    _SVG_W, _SVG_H = 100.0, 68.0

    # Détecter les instances MT2 pour inverser X (changement de côté)
    _mt2_inst: set = set()
    if "Row" in df_tactic.columns and "Instance number" in df_tactic.columns and "Mi-temps" in df_tactic.columns:
        _pfc_mt = df_tactic[df_tactic["Row"] == "PFC"][["Instance number", "Mi-temps"]].copy()
        # Si aucune ligne "PFC" (fichier tagué uniquement joueuse par joueuse, cf. audit
        # Sarcelles J2 U23 26/27), _pfc_mt est vide : un masque booléen vide appliqué à un
        # DataFrame vide fait disparaître les colonnes côté pandas et lève un KeyError sur
        # "Instance number" ci-dessous. On garde alors _mt2_inst vide (pas d'inversion MT2
        # calculable sans ligne PFC de référence).
        if not _pfc_mt.empty:
            _mt2_inst = set(_pfc_mt[_pfc_mt["Mi-temps"].apply(lambda x: "MT2" in str(x))]["Instance number"].tolist())

    def _inst(r):
        try: return int(str(r.get("Instance number","")).split(",")[0].strip())
        except: return None

    def _norm_x(v, inst=None):
        # Coordonnée absente ("nan") : lever plutôt que renvoyer NaN, que le clamp
        # min/max transformait en coin du terrain (98.5, 66.5) — faux ballons touchés.
        if not np.isfinite(float(v)):
            raise ValueError("coordonnée X absente")
        raw = float(v) * _SVG_W / _FIELD_MAX
        if inst is not None and inst in _mt2_inst:
            raw = _SVG_W - raw  # inversion côté MT2
        # PFC attaque vers la droite : x grand Sportscode = BUT PFC (droite SVG)
        return round(max(1.5, min(98.5, raw)), 1)

    def _norm_y(v):
        if not np.isfinite(float(v)):
            raise ValueError("coordonnée Y absente")
        return round(max(1.5, min(66.5, _SVG_H - float(v) * _SVG_H / _FIELD_MAX)), 1)

    pass_map = []
    for _, r in pass_rows.iterrows():
        try:
            _i = _inst(r)
            x = _norm_x(str(r.get("X_localisation","")).split(",")[0].strip(), _i)
            y = _norm_y(str(r.get("Y_localisation","")).split(",")[0].strip())
            ok = "Réussie" in str(r.get("Passe",""))
            longue = "Longue" in str(r.get("Passe",""))
            pass_map.append({"x": x, "y": y, "ok": ok, "longue": longue})
        except Exception:
            pass
    stats["passes_map"] = pass_map

    # DRIBBLES
    drib_rows = d[d["Dribble"].notna()] if "Dribble" in d.columns else d.iloc[0:0]
    all_drib = [a.strip() for cell in drib_rows["Dribble"].dropna() for a in str(cell).split(",")] if "Dribble" in drib_rows.columns else []
    stats["drib_ok"] = all_drib.count("Réussi")
    stats["drib_ko"] = all_drib.count("Raté")

    # TIRS
    tir_rows = d[d["Tir"].notna()] if "Tir" in d.columns else d.iloc[0:0]
    all_tir = [a.strip() for cell in tir_rows["Tir"].dropna() for a in str(cell).split(",")] if "Tir" in tir_rows.columns else []
    stats["tirs_tot"]    = len(tir_rows)
    # Par action : « Tir Cadré, But » est UN tir cadré (avant : compté deux fois, d'où plus de
    # tirs cadrés que de tirs — ISHIZAKA Saki, Fontainebleau 10/10/2026)
    stats["tirs_cadres"] = int(tir_rows["Tir"].dropna().astype(str).apply(
        lambda c: bool({x.strip() for x in c.split(",")} & {"Tir Cadré", "But"})).sum()) if len(tir_rows) else 0
    stats["tirs_buts"]   = all_tir.count("But")

    # PERTES / BALLONS
    all_actions_flat = [a.strip() for cell in d["Action"].dropna() for a in str(cell).split(",")] if "Action" in d.columns else []
    stats["pertes"]        = sum(1 for a in all_actions_flat if "Perte" in a)
    stats["recuperations"] = sum(1 for a in all_actions_flat if "Interception" in a)
    # Ballons touchés/joués : séquences de la joueuse contenant au moins une passe (réussie
    # ou ratée), un tir, une interception, un dribble ou un duel gagné — et non plus toutes
    # ses lignes (réceptions, duels perdus, placements… comptés à tort, ex. Angers J5 :
    # 95 lignes pour YERRO Sharlie). Une séquence à plusieurs actions compte une fois.
    def _col_has(col, *tags):
        if col not in d.columns:
            return pd.Series(False, index=d.index)
        v = d[col].astype(str)
        if not tags:
            return d[col].notna() & v.str.strip().ne("") & v.str.lower().ne("nan")
        return v.apply(lambda x: any(t in [a.strip() for a in x.split(",")] for t in tags))
    _avec_ballon = (_col_has("Passe", "Réussie", "Ratée") | _col_has("Tir") | _col_has("Dribble")
                    | _col_has("Duel défensifs", "Gagné")
                    | (d["Action"].astype(str).str.contains("Interception", na=False) if "Action" in d.columns
                       else pd.Series(False, index=d.index)))
    stats["ballons"]       = int(_avec_ballon.sum())

    # DUELS
    duel_rows = d[d["Duel défensifs"].notna()] if "Duel défensifs" in d.columns else d.iloc[0:0]
    all_duels = [a.strip() for cell in duel_rows["Duel défensifs"].dropna() for a in str(cell).split(",")] if "Duel défensifs" in duel_rows.columns else []
    sol_list  = [r for _, r in duel_rows.iterrows() if "Sol"    in str(r.get("Duel défensifs",""))]
    aer_list  = [r for _, r in duel_rows.iterrows() if "Aérien" in str(r.get("Duel défensifs",""))]
    stats.update({
        "duels_gagnes": all_duels.count("Gagné"),
        "duels_perdus": all_duels.count("Perdu"),
        "sol_ok":  sum(1 for r in sol_list if "Gagné" in str(r.get("Duel défensifs",""))),
        "sol_ko":  sum(1 for r in sol_list if "Perdu" in str(r.get("Duel défensifs",""))),
        "aer_ok":  sum(1 for r in aer_list if "Gagné" in str(r.get("Duel défensifs",""))),
        "aer_ko":  sum(1 for r in aer_list if "Perdu" in str(r.get("Duel défensifs",""))),
        "interceptions": stats["recuperations"],
    })

    # LOCALISATION — normalisation coordonnées Sportscode (1-80) → SVG (0-100 × 0-68)
    locs = []
    # Mêmes séquences que « ballons joués » (_avec_ballon), sinon plus de ballons localisés
    # sous la heatmap que de ballons joués affichés en haut à gauche.
    for _, r in d[_avec_ballon].iterrows():
        try:
            _i = _inst(r)
            x = _norm_x(str(r.get("X_localisation","")).split(",")[0].strip(), _i)
            y = _norm_y(str(r.get("Y_localisation","")).split(",")[0].strip())
            locs.append({"x": x, "y": y})
        except Exception:
            pass
    stats["locs"] = locs

    # META
    stats["postes"]  = ", ".join(p for p in d["Poste"].dropna().apply(lambda x: str(x).split(",")[0].strip()).unique() if p and p.lower() not in ("nan","")) if "Poste" in d.columns else ""
    stats["systeme"] = d["Système de Jeu PFC"].dropna().apply(lambda x: str(x).split(",")[0].strip()).mode().iloc[0] if "Système de Jeu PFC" in d.columns and not d["Système de Jeu PFC"].dropna().empty else ""

    # Legacy
    stats["nb_actions"] = len(d); stats["nb_passes"] = p_ok+p_ko; stats["nb_tirs"] = stats["tirs_tot"]
    stats["nb_pertes"] = stats["pertes"]; stats["nb_dribbles"] = stats["drib_ok"]+stats["drib_ko"]
    stats["nb_duels_def"] = stats["duels_gagnes"]+stats["duels_perdus"]; stats["nb_interceptions"] = stats["interceptions"]
    return stats


def _get_match_context(df_tactic):
    """Extrait le contexte match depuis les lignes PFC du fichier tactique."""
    import re as _re
    if df_tactic is None or "Row" not in df_tactic.columns:
        return {}
    pfc = df_tactic[df_tactic["Row"] == "PFC"]
    tl  = str(df_tactic["Timeline"].dropna().iloc[0]) if "Timeline" in df_tactic.columns and not df_tactic["Timeline"].dropna().empty else ""
    adv_m = _re.search(r"paris\s*fc\s*[-–]\s*(.+)|(.+)\s*[-–]\s*paris\s*fc", tl, _re.IGNORECASE)
    ctx = {"timeline": tl, "pfc": "Paris FC",
           "adversaire": (adv_m.group(1) or adv_m.group(2) or "ADV").strip() if adv_m else "ADV"}
    if not pfc.empty:
        ctx["lieu"]         = pfc["Lieu"].dropna().apply(lambda x: x.split(",")[0].strip()).iloc[0] if "Lieu" in pfc.columns and not pfc["Lieu"].dropna().empty else ""
        ctx["journee"]      = re.sub(r"\.0$", "", str(pfc["Journée"].dropna().apply(lambda x: str(x).split(",")[0]).iloc[0]).strip()) if "Journée" in pfc.columns and not pfc["Journée"].dropna().empty else ""
        ctx["competition"]  = pfc["Compétition"].dropna().apply(lambda x: x.split(",")[0].strip()).iloc[0] if "Compétition" in pfc.columns and not pfc["Compétition"].dropna().empty else ""
        ctx["systeme"]      = pfc["Système de Jeu PFC"].dropna().apply(lambda x: x.split(",")[0].strip()).mode().iloc[0] if "Système de Jeu PFC" in pfc.columns and not pfc["Système de Jeu PFC"].dropna().empty else ""
        # Teamersaire est multi-valeurs (« Sarcelles, AAS SARCELLES, AAS SARCELLES ») : prendre
        # la valeur la plus fréquente, pas la première cellule venue — sinon nom affiché composite
        # et aucune ligne Row correspondante, donc 0 but adverse (Sarcelles R1 J2 : 9-0 au lieu de 9-1).
        adv_name = ctx["adversaire"]
        if "Teamersaire" in pfc.columns:
            _tv = pfc["Teamersaire"].dropna().astype(str).str.split(",").str[0].str.strip()
            _tv = _tv[_tv != ""]
            if not _tv.empty:
                adv_name = _tv.mode().iloc[0]
        _rows = [r for r in df_tactic["Row"].dropna().astype(str).unique() if r not in ("PFC", "START")]
        if adv_name not in _rows:
            _na = normalize_str(adv_name)
            _proches = [r for r in _rows if _na and (_na in normalize_str(r) or normalize_str(r) in _na)
                        and not any(k in r for k in ["Transition", "Carton", "def "])]
            if _proches:
                adv_name = max(_proches, key=lambda r: (df_tactic["Row"] == r).sum())
        ctx["adversaire"] = adv_name
        adv_rows = df_tactic[df_tactic["Row"] == adv_name]
        adv_seq = len(adv_rows)
        total = len(pfc) + adv_seq
        ctx["poss_pfc"] = round(len(pfc)/total*100, 1) if total > 0 else 50.0
        ctx["poss_adv"] = round(100 - ctx["poss_pfc"], 1)
        # Score : compté depuis les tags "But" (Issue d'action) plutôt que lu dans la
        # colonne "Score" — celle-ci peut être remise à 0-0 par le tagger au changement
        # de mi-temps (compteur par mi-temps, pas cumulé sur le match), ce qui faisait
        # afficher le score de la 2e mi-temps seule comme si c'était le score final.
        if "Issue d'action" in pfc.columns:
            ctx["score_pfc"] = str(int(pfc["Issue d'action"].apply(lambda v: _tag_contains(v, "But")).sum()))
        else:
            ctx["score_pfc"] = "?"
        if "Issue d'action" in adv_rows.columns:
            ctx["score_adv"] = str(int(adv_rows["Issue d'action"].apply(lambda v: _tag_contains(v, "But")).sum()))
        else:
            ctx["score_adv"] = "?"
    else:
        ctx.update({"score_pfc":"?","score_adv":"?","lieu":"","journee":"","competition":"","systeme":"","poss_pfc":50.0,"poss_adv":50.0})
    return ctx


def _clean_tag(v):
    """Nettoie une valeur de tag Sportscode ('X, X' -> 'X'), retourne None si vide."""
    if pd.isna(v):
        return None
    return str(v).split(",")[0].strip()


def _tag_contains(v, target):
    """Vérifie si `target` figure parmi les tags d'une valeur Sportscode potentiellement
    combinée (ex: 'Centre, Tir cadré' contient bien 'Tir cadré'), sans se limiter au premier tag."""
    if pd.isna(v):
        return False
    return target in [p.strip() for p in str(v).split(",")]


def compute_collective_report(df_tactic):
    """Calcule les indicateurs collectifs (comparaison équipes + répartitions PFC)
    à partir des lignes de séquence 'PFC' / adversaire d'un fichier tactique Sportscode.
    Retourne un dict prêt à afficher, ou {} si données insuffisantes.
    """
    if df_tactic is None or df_tactic.empty or "Row" not in df_tactic.columns:
        return {}

    ctx = _get_match_context(df_tactic)
    pfc_name = "PFC"
    adv_name = ctx.get("adversaire", "")

    if adv_name not in set(df_tactic["Row"].dropna().unique()):
        counts = df_tactic["Row"].value_counts()
        cands = [r for r in counts.index
                 if r != pfc_name and counts[r] > 20
                 and not any(k in str(r) for k in ["Transition", "Carton", "def "])]
        if cands:
            adv_name = cands[0]
        else:
            return {}

    seq = df_tactic[df_tactic["Row"].isin([pfc_name, adv_name])].copy()
    if seq.empty:
        return {}

    # Un fichier tagué uniquement joueuse par joueuse (aucune ligne collective "PFC")
    # n'a pas de séquence à comparer : sans ce garde-fou, le fallback ci-dessus peut
    # prendre une joueuse pour "l'adversaire" (comptage > 20 occurrences) et produire
    # un faux rapport collectif — et la section zones plus bas (filtre MT2 sur un
    # sous-DataFrame à 0 ligne) lève un KeyError côté pandas (le masque booléen vide
    # sur un DataFrame vide fait disparaître les colonnes). Cf. audit Sarcelles J2 U23
    # 26/27, tagué uniquement en individuel.
    if seq[seq["Row"] == pfc_name].empty:
        return {}

    for col in ["Issue d'action", "Type d'animation offensive", "Mode de circulation du ballon",
                "Entrée dernier 1/3", "Zone Départ action", "Lancement de Possession", "Mi-temps"]:
        seq[col + "_c"] = seq[col].apply(_clean_tag) if col in seq.columns else None

    def team_stats(team):
        t = seq[seq["Row"] == team]
        n_poss = len(t)
        dur_totale = pd.to_numeric(t["Duration"], errors="coerce").sum()
        dur_moy = pd.to_numeric(t["Duration"], errors="coerce").mean()
        _issue_raw = t["Issue d'action"] if "Issue d'action" in t.columns else pd.Series(dtype=object, index=t.index)
        tirs_cadres = int(_issue_raw.apply(lambda v: _tag_contains(v, "Tir cadré") or _tag_contains(v, "But")).sum())
        tirs_non_cadres = int(_issue_raw.apply(lambda v: _tag_contains(v, "Tir non cadré")).sum())
        buts = int(_issue_raw.apply(lambda v: _tag_contains(v, "But")).sum())
        tirs = tirs_cadres + tirs_non_cadres
        hors_jeu = int(_issue_raw.apply(lambda v: _tag_contains(v, "Hors-jeu")).sum())
        pertes = int(_issue_raw.apply(lambda v: _tag_contains(v, "Perte de balle")).sum())
        entrees_1_3 = int(t["Entrée dernier 1/3_c"].notna().sum())
        _issue_raw_seq = seq["Issue d'action"] if "Issue d'action" in seq.columns else pd.Series(dtype=object, index=seq.index)
        fautes = int(_issue_raw_seq.apply(lambda v: _tag_contains(v, f"Faute {team}")).sum())
        return {
            "possessions": n_poss,
            "duree_totale": float(dur_totale) if pd.notna(dur_totale) else 0.0,
            "duree_moyenne": float(dur_moy) if pd.notna(dur_moy) else 0.0,
            "tirs": tirs, "tirs_cadres": tirs_cadres, "tirs_non_cadres": tirs_non_cadres,
            "buts": buts, "hors_jeu": hors_jeu, "pertes": pertes,
            "pct_pertes": round(pertes / n_poss * 100, 1) if n_poss else 0.0,
            "pct_tirs_cadres": round(tirs_cadres / tirs * 100, 1) if tirs else 0.0,
            "entrees_1_3": entrees_1_3,
            "poss_par_entree": round(n_poss / entrees_1_3, 1) if entrees_1_3 else None,
            "entrees_par_tir": round(entrees_1_3 / tirs, 1) if tirs else None,
            "fautes": fautes,
        }

    stats = {pfc_name: team_stats(pfc_name), adv_name: team_stats(adv_name)}

    def dur_by_half(team, half):
        t = seq[seq["Row"] == team]
        if "Mi-temps_c" not in t.columns:
            return 0.0
        mask = t["Mi-temps_c"] == half
        v = pd.to_numeric(t.loc[mask, "Duration"], errors="coerce").sum()
        return float(v) if pd.notna(v) else 0.0

    temps_mt1_pfc, temps_mt1_adv = dur_by_half(pfc_name, "MT1"), dur_by_half(adv_name, "MT1")
    temps_mt2_pfc, temps_mt2_adv = dur_by_half(pfc_name, "MT2"), dur_by_half(adv_name, "MT2")

    def pct_poss(team, half=None):
        if half == "MT1":
            d_t, d_a = temps_mt1_pfc, temps_mt1_adv
        elif half == "MT2":
            d_t, d_a = temps_mt2_pfc, temps_mt2_adv
        else:
            d_t, d_a = stats[pfc_name]["duree_totale"], stats[adv_name]["duree_totale"]
        tot = d_t + d_a
        d = d_t if team == pfc_name else d_a
        return round(d / tot * 100, 1) if tot else 50.0

    pfc_seq = seq[seq["Row"] == pfc_name]

    def pct_counts(col_c, categories):
        vc = pfc_seq[col_c].value_counts()
        total = vc.sum()
        return {c: round(vc.get(c, 0) / total * 100, 1) if total else 0.0 for c in categories}

    animation = pct_counts("Type d'animation offensive_c",
                            ["Attaque Organisée", "Attaque Rapide", "Transition"])
    circulation = pct_counts("Mode de circulation du ballon_c",
                              ["Jeu par dessus", "Jeu en contournement", "À travers par le dribble",
                               "À travers par la passe", "Renversement"])
    entree_tiers = pct_counts("Entrée dernier 1/3_c",
                               ["Couloir Gauche", "Couloir Central", "Couloir Droit"])

    zone_rows = ["Def", "MDef", "MOf", "Off"]
    zone_cols = ["G", "C", "D"]

    # Zone de départ d'action : priorité au tag "Zone Départ action" quand il existe
    # (anciens exports) ; sinon calculée depuis X_localisation/Y_localisation (nouveau
    # format d'export, qui ne tague plus la zone en texte). Mêmes coordonnées Sportscode
    # (0-80) et même inversion MT2 que compute_tactical_stats, calibrées empiriquement
    # sur les rares lignes où zone tag ET x/y coexistaient dans les anciens fichiers.
    _ZONE_FIELD_MAX = 80.0
    _mt2_inst_zone = set()
    if "Instance number" in df_tactic.columns and "Mi-temps" in df_tactic.columns:
        _pfc_mt_zone = df_tactic[df_tactic["Row"] == pfc_name][["Instance number", "Mi-temps"]]
        # Garde-fou (voir compute_tactical_stats) : masque booléen vide sur DataFrame
        # vide -> KeyError côté pandas. Normalement déjà écarté par le retour anticipé
        # ci-dessus si aucune ligne pfc_name n'existe, mais on protège l'appel direct.
        if not _pfc_mt_zone.empty:
            _mt2_inst_zone = set(
                _pfc_mt_zone[_pfc_mt_zone["Mi-temps"].apply(lambda x: "MT2" in str(x))]["Instance number"].tolist()
            )

    def _zone_from_xy(r):
        try:
            _xraw = float(str(r.get("X_localisation", "")).split(",")[0].strip())
            _yraw = float(str(r.get("Y_localisation", "")).split(",")[0].strip())
        except (TypeError, ValueError):
            return None
        if pd.isna(_xraw) or pd.isna(_yraw):
            return None
        _x = _xraw * 100.0 / _ZONE_FIELD_MAX
        try:
            _i = int(str(r.get("Instance number", "")).split(",")[0].strip())
        except (TypeError, ValueError):
            _i = None
        if _i in _mt2_inst_zone:
            _x = 100.0 - _x
        _y = 68.0 - _yraw * 68.0 / _ZONE_FIELD_MAX
        _ri = min(3, max(0, int(_x // 25)))
        _ci = min(2, max(0, int(_y // (68.0 / 3))))
        return zone_rows[_ri] + zone_cols[_ci]

    def _row_zone(r):
        _z = r.get("Zone Départ action_c")
        return _z if _z else _zone_from_xy(r)

    recup_mask = pfc_seq["Lancement de Possession_c"].isin(["Pertes de balle Adv", "Duel gagné"])
    recup_zones = pfc_seq.loc[recup_mask].apply(_row_zone, axis=1).dropna().value_counts()
    recup_total = recup_zones.sum()

    perte_mask = pfc_seq["Issue d'action_c"] == "Perte de balle"
    perte_zones = pfc_seq.loc[perte_mask].apply(_row_zone, axis=1).dropna().value_counts()
    perte_total = perte_zones.sum()

    def zone_grid_pct(zone_counts, total):
        grid = []
        for r in zone_rows:
            row_vals = []
            for c in zone_cols:
                v = zone_counts.get(f"{r}{c}", 0)
                row_vals.append(round(v / total * 100, 1) if total else 0.0)
            grid.append(row_vals)
        return grid

    return {
        "pfc_name": pfc_name, "adv_name": adv_name,
        "stats": stats,
        "temps_total": temps_mt1_pfc + temps_mt1_adv + temps_mt2_pfc + temps_mt2_adv,
        "temps_mt1": temps_mt1_pfc + temps_mt1_adv,
        "temps_mt2": temps_mt2_pfc + temps_mt2_adv,
        "poss_total": {pfc_name: pct_poss(pfc_name), adv_name: pct_poss(adv_name)},
        "poss_mt1": {pfc_name: pct_poss(pfc_name, "MT1"), adv_name: pct_poss(adv_name, "MT1")},
        "poss_mt2": {pfc_name: pct_poss(pfc_name, "MT2"), adv_name: pct_poss(adv_name, "MT2")},
        "animation": animation,
        "circulation": circulation,
        "entree_tiers": entree_tiers,
        "grid_recup": zone_grid_pct(recup_zones, recup_total),
        "grid_perte": zone_grid_pct(perte_zones, perte_total),
        "zone_rows": zone_rows, "zone_cols": zone_cols,
    }


PFC_LOGO_URL = "https://i.postimg.cc/J4vyzjXG/Logo-Paris-FC.png"


def _team_logo_html(team_name: str, is_pfc: bool = False, size: int = 44) -> str:
    """Retourne le HTML <img>/fallback pour le logo d'une équipe, réutilisant l'index Drive des logos."""
    if is_pfc:
        return f'<img src="{PFC_LOGO_URL}" style="width:{size}px;height:{size}px;object-fit:contain;"/>'
    logo_url = ""
    try:
        _logos_idx = sync_logos_from_drive()
        _logo_path = find_logo_for_club(team_name, _logos_idx)
        if _logo_path:
            logo_url = logo_path_to_b64(_logo_path)
    except Exception:
        pass
    init = (team_name or "ADV")[:3].upper()
    if logo_url:
        return (
            f'<img src="{logo_url}" style="width:{size}px;height:{size}px;object-fit:contain;" '
            f'onerror="this.outerHTML=\'<div style=&quot;width:{size}px;height:{size}px;border-radius:50%;'
            f'background:#0A1520;border:1px solid #1A2E44;display:flex;align-items:center;'
            f'justify-content:center;font-size:11px;font-weight:700;color:#2A4060;'
            f'font-family:Barlow Condensed,sans-serif;&quot;>{init}</div>\'"/ >'
        )
    return (
        f'<div style="width:{size}px;height:{size}px;border-radius:50%;background:#0A1520;'
        f'border:1px solid #1A2E44;display:flex;align-items:center;justify-content:center;'
        f'font-family:Barlow Condensed,sans-serif;font-size:11px;font-weight:700;color:#2A4060;">{init}</div>'
    )


def _draw_collective_pitch(ax, half=False, light=False):
    """Dessine un terrain vertical simplifié (attaque vers le haut) sur l'axe donné.
    Si half=True, ne dessine que la moitié offensive (du rond central à la ligne de but adverse).
    light=True : fond blanc / lignes sombres (panneaux blancs des rapports charte v5)."""
    ax.set_facecolor("#FFFFFF" if light else "#061A40")
    line_c = "#1B1B1B" if light else "#1E2D40"
    y_min = 50 if half else 0
    ax.set_xlim(0, 68); ax.set_ylim(y_min, 100)
    ax.add_patch(plt.Rectangle((0, y_min), 68, 100 - y_min, fill=False, edgecolor=line_c, linewidth=1.2))
    ax.axhline(50, color=line_c, linewidth=1)
    ax.add_patch(plt.Circle((34, 50), 9, fill=False, edgecolor=line_c, linewidth=1))
    if not half:
        ax.add_patch(plt.Rectangle((14, 0), 40, 16, fill=False, edgecolor=line_c, linewidth=1))
    ax.add_patch(plt.Rectangle((14, 84), 40, 16, fill=False, edgecolor=line_c, linewidth=1))
    ax.set_xticks([]); ax.set_yticks([])
    for spine in ax.spines.values():
        spine.set_visible(False)


@_mpl_safe
def build_entree_tiers_figure(entree_tiers: dict, figsize=(3.4, 2.6), dpi=90, light=False, title=True):
    """Demi-terrain (moitié offensive) avec 3 flèches (Gauche/Central/Droit), épaisseur/opacité ∝ %."""
    _pg = entree_tiers.get("Couloir Gauche", 0.0)
    _pc = entree_tiers.get("Couloir Central", 0.0)
    _pd = entree_tiers.get("Couloir Droit", 0.0)
    _pmax = max(_pg, _pc, _pd, 0.0001)

    fig, ax = plt.subplots(figsize=figsize, dpi=dpi)
    fig.patch.set_facecolor("#FFFFFF" if light else "#061A40")
    _draw_collective_pitch(ax, half=True, light=light)
    _arrow_c = "#1FA8E0" if light else "#FFA06E"  # bleu charte en version claire (rapport collectif)

    for x, pct in [(12, _pg), (34, _pc), (56, _pd)]:
        lw = 1.5 + (pct / _pmax) * 7.5
        alpha = 0.35 + (pct / _pmax) * 0.65
        ax.annotate(
            "", xy=(x, 96), xytext=(x, 55),
            arrowprops=dict(arrowstyle="-|>", color=_arrow_c, lw=lw, alpha=alpha,
                            mutation_scale=18 + (pct / _pmax) * 12),
        )
        ax.text(x, 51.5, f"{pct:.1f} %", ha="center", va="bottom",
                color="#0B2A5C" if light else _arrow_c, fontsize=10, fontweight="bold")

    if title:
        ax.set_title("Couloir d'entrée dans le dernier 1/3", color="#0B2A5C" if light else "#C8D8E8", fontsize=9.5)
    fig.tight_layout()
    return fig


@_mpl_safe
def build_zone_heatmap_figure(grid, rows_lbl, cols_lbl, title, cmap_name, figsize=(4, 5.6), dpi=90, light=False):
    """Vraie carte de chaleur (dégradé lissé, sans grille de carrés) superposée à un terrain vertical."""
    fig, ax = plt.subplots(figsize=figsize, dpi=dpi)
    fig.patch.set_facecolor("#FFFFFF" if light else "#061A40")
    ax.set_facecolor("#FFFFFF" if light else "#061A40")

    arr = np.array(grid, dtype=float)
    vmax = max(arr.max(), 1)

    # Dégradé lissé (interpolation native matplotlib, sans dépendance externe type scipy)
    ax.imshow(
        arr, extent=(0, 68, 0, 100), origin="lower", cmap=cmap_name,
        vmin=0, vmax=vmax, interpolation="gaussian", alpha=0.9,
        aspect="auto", zorder=1,
    )

    # Lignes de terrain PAR-DESSUS le dégradé (sinon elles seraient recouvertes)
    _draw_collective_pitch(ax, light=light)
    for artist in ax.patches + ax.lines:
        artist.set_zorder(3)

    if title:
        ax.set_title(title, color="#0B2A5C" if light else "#C8D8E8", fontsize=11)
    if light and not title:
        fig.subplots_adjust(0.02, 0.01, 0.98, 0.99)  # terrain bord à bord (rapport collectif v5)
    else:
        fig.tight_layout()
    return fig


def render_collective_report(report: dict, gps_stats: dict = None, match_info: dict = None):
    """Affiche le rapport collectif (charte du rapport individuel v5) dans un iframe, avec
    export PDF A4 paysage ; le diagnostic GPS (fichiers sources, noms bruts) reste en dessous."""
    if not report:
        st.info("Données insuffisantes pour générer le rapport collectif sur ce match.")
        return

    _html = build_collective_report_html(report, gps_stats=gps_stats, match_info=match_info)
    _html_js = json.dumps(_html).replace('</script', '<\\/script')
    _pjs = ('<script>function prColl(){var w=window.open("","_blank","width=1200,height=900");'
            'var _h=' + _html_js + ';'
            'w.document.write(\'<!DOCTYPE html><html><head><meta charset="utf-8">\'+'
            '\'<style>@page{size:A4 landscape;margin:0}body{margin:0;background:#0A2453}</style>\'+'
            '\'</head><body>\'+_h+\'</body></html>\');'
            'w.document.close();setTimeout(()=>w.print(),800);}</script>'
            '<button onclick="prColl()" style="background:#1FA8E0;color:#061A40;border:none;'
            'border-radius:4px;padding:8px 18px;font-family:Oswald,sans-serif;'
            'font-size:13px;font-weight:700;cursor:pointer;margin-bottom:10px;">'
            '\U0001f5a8\ufe0f Exporter en PDF (A4 paysage)</button>')
    st.iframe(_pjs, height=55)
    st.iframe(_html, height=820)

    # Diagnostic GPS (conservé de la vue précédente) : utile quand le GPS n'est pas rattaché.
    _dbg = (gps_stats or {}).get("_debug", {})
    if not gps_stats or gps_stats.get("n_joueuses") is None:
        st.caption(
            "⚠️ Aucune donnée GPS trouvée pour ce match.  \n"
            f"Recherché : date = **{_dbg.get('searched_date') or '—'}**, "
            f"adversaire = **{_dbg.get('searched_adversaire') or '—'}**, "
            f"journée = **{_dbg.get('searched_journee') or '—'}**.  \n"
            f"({_dbg.get('reason', '')})"
        )
    else:
        with st.expander("🔍 Détail du diagnostic GPS (nombre de lignes, fichiers sources)"):
            st.write(f"Lignes brutes trouvées avant dédoublonnage : **{_dbg.get('n_lignes_brutes', '—')}**")
            st.write(f"Lignes après dédoublonnage (= joueuses) : **{_dbg.get('n_apres_dedup', '—')}**")
            _fs = _dbg.get("fichiers_sources", [])
            if _fs:
                st.write(f"Fichier(s) source(s) ({len(_fs)}) :")
                for _f in _fs:
                    st.caption(f"• {_f}")
            _nb = _dbg.get("noms_bruts", [])
            if _nb:
                st.write(f"Noms bruts distincts trouvés ({len(_nb)}) :")
                st.caption(", ".join(_nb))


def build_collective_report_html(report: dict, gps_stats: dict = None, match_info: dict = None) -> str:
    """Rapport collectif A4 paysage, charte du rapport individuel v5 (navy, plan de Paris,
    cartes arrondies, Unbounded/Inter, graphiques sur panneaux blancs). Même contenu que la
    vue précédente : 17 statistiques comparées, temps de jeu effectif, répartitions, GPS
    collectif, couloir d'entrée dans le dernier 1/3, zones de récupération / perte.
    `match_info` (optionnel) : score, date, journée, compétition, lieu pour l'en-tête."""
    if not report:
        return "<html><body style='background:#0A2453;color:#fff;font-family:sans-serif;'>Données insuffisantes.</body></html>"

    pfc_name, adv_name = report["pfc_name"], report["adv_name"]
    s_pfc, s_adv = report["stats"][pfc_name], report["stats"][adv_name]
    mi = match_info or {}
    CYAN, CORAIL = "#1FA8E0", "#FF6B6B"
    # Libellé affiché (le tagging nomme l'équipe « PFC ») — comme l'en-tête du rapport individuel.
    pfc_lbl = "Paris FC" if str(pfc_name).strip().upper() == "PFC" else pfc_name

    with MPL_LOCK:
        fig_e = build_entree_tiers_figure(report["entree_tiers"], figsize=(3.4, 3.0), dpi=140, light=True, title=False)
        b64_entree = fig_to_b64(fig_e); plt.close(fig_e)
        fig_r = build_zone_heatmap_figure(report["grid_recup"], report["zone_rows"], report["zone_cols"],
                                           "", "RdYlGn_r", figsize=(2.5, 3.5), dpi=140, light=True)
        b64_recup = fig_to_b64(fig_r); plt.close(fig_r)
        fig_p = build_zone_heatmap_figure(report["grid_perte"], report["zone_rows"], report["zone_cols"],
                                           "", "RdYlGn_r", figsize=(2.5, 3.5), dpi=140, light=True)
        b64_perte = fig_to_b64(fig_p); plt.close(fig_p)

    # ── En-tête (même construction que le rapport individuel v5) ─────────────
    _JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
    _MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
             "septembre", "octobre", "novembre", "décembre"]
    date_long = ""
    try:
        _d = pd.Timestamp(mi.get("date")) if mi.get("date") is not None else None
        if _d is not None and pd.notna(_d):
            date_long = f"{_JOURS[_d.weekday()]} {_d.day} {_MOIS[_d.month - 1]} {_d.year}"
    except Exception:
        pass
    _sp, _sa = mi.get("score_pfc"), mi.get("score_adv")
    if _sp in (None, "", "?"):
        _sp, _sa = s_pfc.get("buts"), s_adv.get("buts")
    _score_html = (f'<span class="sc">{_sp}</span> - <span class="sc">{_sa}</span>'
                   if _sp not in (None, "") and _sa not in (None, "") else "vs")
    _jr = str(mi.get("journee", "") or "").strip()
    _sub = " · ".join(p for p in [f"J{_jr.zfill(2)}" if _jr.isdigit() else _jr, mi.get("competition", "") or "",
                                  mi.get("lieu", "") or ""] if p)
    _adv_logo = _team_logo_html(adv_name, size=30)
    PFC_LOGO = "https://i.postimg.cc/J4vyzjXG/Logo-Paris-FC.png"
    _bg_uri = _report_background_uri()
    _bg_css = f"url('{_bg_uri}') center/cover no-repeat," if _bg_uri else ""

    # ── Statistiques comparées (barres miroir) ───────────────────────────────
    def _mirror(label, v1, v2, unit="", is_pct=False):
        if v1 is None and v2 is None:  # indisponible (Bepro sans l'adversaire : % possession)
            return ""
        try:
            f1 = float(v1) if v1 not in (None, "—") else 0.0
            f2 = float(v2) if v2 not in (None, "—") else 0.0
        except (TypeError, ValueError):
            f1, f2 = 0.0, 0.0
        m = max(f1, f2, 0.0001)
        p1, p2 = min(f1 / m * 100, 100), min(f2 / m * 100, 100)
        def _fmt(v):
            if v is None or v == "—":
                return "—"
            return f"{v}{' %' if is_pct else (' ' + unit if unit else '')}"
        return (f'<div class="mr"><div class="ml">{label}</div>'
                f'<div class="mb"><div class="mv" style="color:{CYAN};text-align:right;">{_fmt(v1)}</div>'
                f'<div class="mt l"><div style="width:{p1:.0f}%;background:{CYAN};"></div></div>'
                f'<div class="mt r"><div style="width:{p2:.0f}%;background:{CORAIL};"></div></div>'
                f'<div class="mv" style="color:{CORAIL};">{_fmt(v2)}</div></div></div>')

    _poss = "".join([
        _mirror("% Possession", report["poss_total"][pfc_name], report["poss_total"][adv_name], is_pct=True),
        _mirror("% Possession MT1", report["poss_mt1"][pfc_name], report["poss_mt1"][adv_name], is_pct=True),
        _mirror("% Possession MT2", report["poss_mt2"][pfc_name], report["poss_mt2"][adv_name], is_pct=True),
        _mirror("Nombre de possessions", s_pfc["possessions"], s_adv["possessions"]),
        _mirror("Durée moyenne possession", *[None if v is None else round(v, 1)
                                              for v in (s_pfc["duree_moyenne"], s_adv["duree_moyenne"])], unit="s"),
    ])
    _fin = "".join([
        _mirror("Tirs", s_pfc["tirs"], s_adv["tirs"]),
        _mirror("Tirs cadrés", s_pfc["tirs_cadres"], s_adv["tirs_cadres"]),
        _mirror("% tirs cadrés", s_pfc["pct_tirs_cadres"], s_adv["pct_tirs_cadres"], is_pct=True),
        _mirror("Tirs non cadrés", s_pfc["tirs_non_cadres"], s_adv["tirs_non_cadres"]),
        _mirror("Buts", s_pfc["buts"], s_adv["buts"]),
    ])
    _prog = "".join([
        _mirror("Pertes de balle", s_pfc["pertes"], s_adv["pertes"]),
        _mirror("% pertes de balle", s_pfc["pct_pertes"], s_adv["pct_pertes"], is_pct=True),
        _mirror("Entrées dans le dernier 1/3", s_pfc["entrees_1_3"], s_adv["entrees_1_3"]),
        _mirror("Possessions / entrée 1/3", s_pfc["poss_par_entree"], s_adv["poss_par_entree"]),
        _mirror("Entrées 1/3 / tir", s_pfc["entrees_par_tir"], s_adv["entrees_par_tir"]),
    ])
    _disc = "".join([
        _mirror("Fautes", s_pfc["fautes"], s_adv["fautes"]),
        _mirror("Hors-jeu", s_pfc["hors_jeu"], s_adv["hors_jeu"]),
    ])

    def card(title, body, grow=1):
        return (f'<div class="card" style="flex-grow:{grow};"><div class="ct">{title}</div>'
                f'<div class="rows">{body}</div></div>') if body else ""

    # ── Temps de jeu, répartitions, GPS ──────────────────────────────────────
    def _cell(lbl, val):
        return f'<div class="cell"><div class="cl">{lbl}</div><div class="cv">{val}</div></div>'

    def _mmss(sec):
        try:
            sec = int(round(float(sec)))
        except (TypeError, ValueError):
            return "—"
        return f"{sec // 60}'{sec % 60:02d}"

    if report["temps_total"] is None:  # Bepro sans les actions adverses
        temps_html = '<div class="note">Indisponible : l\'export Bepro ne contient que les actions du Paris FC.</div>'
    else:
        temps_html = ('<div class="cells c3">'
                      + _cell("Total", _mmss(report["temps_total"]))
                      + _cell("MT1", _mmss(report["temps_mt1"]))
                      + _cell("MT2", _mmss(report["temps_mt2"])) + '</div>')

    def _bar(label, val, color):
        try:
            pct = max(0.0, min(float(val), 100.0))
        except (TypeError, ValueError):
            pct = 0.0
        return (f'<div class="br"><div class="brl"><span>{label}</span><b style="color:{color};">{val} %</b></div>'
                f'<div class="brt"><div style="width:{pct:.0f}%;background:{color};"></div></div></div>')

    # « Type d'animation offensive » n'est plus tagué dans le nouveau format d'export :
    # bloc masqué plutôt que des barres à 0 % (même logique qu'avant).
    rep_html = ""
    if any(report["animation"].values()):
        rep_html += '<div class="sub">Type d\'animation offensive</div>' + "".join(
            _bar(l, v, CYAN) for l, v in report["animation"].items())
    if report["circulation"]:
        rep_html += '<div class="sub">Élimination des lignes adverses</div>' + "".join(
            _bar(l, v, "#9FA8FF") for l, v in report["circulation"].items())
    if report.get("passes"):  # rapport Bepro : pas de tag d'animation ni de circulation
        rep_html += (f'<div class="sub">Passes · {report.get("n_passes", 0)}</div>' + "".join(
            _bar(l, v, "#9FA8FF") for l, v in report["passes"].items()))

    def _n(v, fmt="{:,.0f}", unit=""):
        return "—" if v is None else fmt.format(v).replace(",", " ") + unit

    if gps_stats and gps_stats.get("n_joueuses") is not None:
        g = gps_stats
        _nj = g.get("n_joueuses") or 0

        def _tm(lbl, tot, unit=""):
            """Total cumulé + moyenne par joueuse trackée."""
            moy = (tot / _nj) if (tot is not None and _nj) else None
            return (f'<div class="cell"><div class="cl">{lbl}</div><div class="cv">{_n(tot, unit=unit)}</div>'
                    f'<div class="cs">moy. {_n(moy, unit=unit)} / joueuse</div></div>')
        gps_html = ('<div class="cells c4">'
                    + _cell("Joueuses trackées", _nj or "—")
                    + _tm("Distance", g.get("distance_totale"), " m")
                    + _tm("HID &gt;13 km/h", g.get("hid13_totale"), " m")
                    + _tm("HID &gt;19 km/h", g.get("hid19_totale"), " m")
                    + _cell("Vitesse max équipe", _n(g.get("vmax_equipe"), "{:.1f}", " km/h"))
                    + _tm("Sprints &gt;23 km/h", g.get("sprints23_totaux"))
                    + _tm("Acc/Déc", g.get("accdec_totaux")) + '</div>')
    else:
        gps_html = '<div class="note">Aucune donnée GPS rattachée à ce match.</div>'

    _footer = " · ".join(p for p in [f"{pfc_lbl} vs {adv_name}", _sub] if p)

    # Entrées dans le dernier 1/3 : total PFC + détail par couloir (attaque vers le haut :
    # couloir gauche à gauche du demi-terrain)
    try:
        _n_entrees = int(s_pfc.get("entrees_1_3") or 0)
    except (TypeError, ValueError):
        _n_entrees = 0
    _couloirs_html = ""
    for _lbl, _key in [("Gauche", "Couloir Gauche"), ("Axe", "Couloir Central"), ("Droite", "Couloir Droit")]:
        _pc = float(report["entree_tiers"].get(_key, 0.0) or 0.0)
        _nb = int(round(_pc * _n_entrees / 100)) if _n_entrees else 0
        _couloirs_html += _bar(f"{_lbl} · {_nb}", round(_pc, 1), CYAN)

    return f"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="UTF-8"/>
<link href="https://fonts.googleapis.com/css2?family=Unbounded:wght@500;700;800&family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet"/>
<style>
*{{margin:0;padding:0;box-sizing:border-box;}}
body{{background:#020B1F;-webkit-print-color-adjust:exact;print-color-adjust:exact;display:flex;justify-content:center;padding:6px;}}
.page{{width:297mm;height:210mm;overflow:hidden;display:flex;flex-direction:column;font-family:Inter,sans-serif;color:#E6EEF8;
  background:{_bg_css} #0A2453;}}
.hdr{{display:flex;align-items:center;gap:14px;padding:12px 22px;background:#061A40;border-bottom:2px solid #1FA8E0;flex-shrink:0;}}
.hdr .sep{{width:1px;height:30px;background:rgba(255,255,255,.25);}}
.name{{font-family:Unbounded,sans-serif;font-size:21px;font-weight:800;color:#FFF;letter-spacing:.2px;white-space:nowrap;}}
.pill{{font-size:11px;font-weight:700;padding:4px 12px;border-radius:999px;background:#1FA8E0;color:#061A40;white-space:nowrap;}}
.hctx{{margin-left:auto;text-align:right;}}
.hm{{font-size:13.5px;color:#FFF;font-weight:500;display:flex;align-items:center;gap:8px;justify-content:flex-end;}}
.hs{{font-size:10.5px;color:#9FB8D8;margin-top:2px;}}
.sc{{color:#E5322D;font-weight:800;}}
.body{{display:grid;grid-template-columns:36% 1fr;flex:1;min-height:0;}}
.left{{background:rgba(4,18,50,.15);padding:12px 14px 12px 22px;border-right:2px solid rgba(31,168,224,.35);display:flex;flex-direction:column;min-height:0;}}
.right{{padding:12px 22px 12px 18px;display:flex;flex-direction:column;min-height:0;}}
.sect{{font-size:12px;font-weight:700;letter-spacing:2.2px;color:#1FA8E0;margin-bottom:8px;display:flex;align-items:center;justify-content:space-between;}}
.leg{{font-size:10.5px;letter-spacing:.3px;font-weight:600;}}
.leg i{{display:inline-block;width:9px;height:9px;border-radius:2px;margin:0 4px 0 10px;vertical-align:-1px;}}
.col{{display:flex;flex-direction:column;gap:8px;flex:1;min-height:0;}}
.card{{background:rgba(16,46,100,.42);border:1px solid rgba(255,255,255,.16);border-radius:12px;padding:7px 12px;display:flex;flex-direction:column;flex-basis:0;min-height:0;}}
.rows{{flex:1;display:flex;flex-direction:column;justify-content:space-around;}}
.ct{{font-size:10.5px;font-weight:700;letter-spacing:1.4px;text-transform:uppercase;color:#1FA8E0;margin-bottom:3px;}}
.mr{{padding:1px 0;}}
.ml{{text-align:center;font-size:10px;color:#C5D4E8;letter-spacing:.2px;margin-bottom:1px;}}
.mb{{display:grid;grid-template-columns:62px 1fr 1fr 62px;align-items:center;gap:6px;}}
.mv{{font-family:Unbounded,sans-serif;font-size:12.5px;font-weight:700;white-space:nowrap;}}
.mt{{height:7px;background:rgba(255,255,255,.08);display:flex;}}
.mt.l{{justify-content:flex-end;border-radius:4px 0 0 4px;}} .mt.r{{border-radius:0 4px 4px 0;}}
.mt.l>div{{border-radius:4px 0 0 4px;}} .mt.r>div{{border-radius:0 4px 4px 0;}}
.graph{{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));grid-template-rows:auto minmax(0,1fr);gap:11px;flex:1;min-height:0;}}
.gcard{{background:rgba(12,40,92,.48);border:1px solid rgba(255,255,255,.16);border-top:3px solid #1FA8E0;border-radius:12px;padding:9px 12px;display:flex;flex-direction:column;min-height:0;min-width:0;overflow:hidden;}}
.gt{{font-size:12px;color:#FFF;margin-bottom:7px;}}
.gt b{{font-weight:700;}}
.cells{{display:grid;gap:7px 10px;}}
.cells.c3{{grid-template-columns:1fr 1fr 1fr;}} .cells.c2{{grid-template-columns:1fr 1fr;}}
.cell{{background:rgba(255,255,255,.06);border-radius:8px;padding:5px 8px;}}
.cl{{font-size:9.5px;color:#C5D4E8;line-height:1.2;}}
.cv{{font-family:Unbounded,sans-serif;font-size:14px;font-weight:700;color:#FFF;margin-top:2px;white-space:nowrap;}}
.cells.c3{{grid-template-columns:repeat(3,minmax(0,1fr));gap:7px;}} .c3 .cell{{display:flex;justify-content:space-between;align-items:baseline;padding:5px 10px;}} .c3 .cl{{font-size:11px;}} .c3 .cv{{font-size:15px;margin-top:0;}}
.cells.c4{{grid-template-columns:repeat(4,minmax(0,1fr));}} .c4 .cv{{font-size:13px;}}
.cs{{font-size:9px;color:#9FB8D8;margin-top:1px;white-space:nowrap;}}
.sub{{font-size:10.5px;font-weight:600;color:#9FD8F2;margin:2px 0 5px;}}
.br{{margin-bottom:6px;}}
.brl{{display:flex;justify-content:space-between;align-items:baseline;gap:8px;font-size:11px;margin-bottom:2px;}}
.brl b{{font-family:Unbounded,sans-serif;font-size:11.5px;white-space:nowrap;}}
.brt{{height:6px;background:rgba(255,255,255,.08);border-radius:3px;overflow:hidden;}}
.brt>div{{height:100%;border-radius:3px;}}
.panel{{background:#FFF;border-radius:6px;padding:5px;flex:1;min-height:0;display:flex;align-items:center;justify-content:center;}}
.panel img{{max-width:100%;max-height:100%;display:block;object-fit:contain;}}
.gn{{font-size:9.5px;color:#8FA9CC;margin-top:5px;}}
.note{{font-size:10px;color:#8FA9CC;font-style:italic;}}
.ftr{{height:20px;display:flex;align-items:center;justify-content:space-between;padding:0 22px;background:#061A40;flex-shrink:0;
  font-size:9px;letter-spacing:.8px;text-transform:uppercase;color:#6E88AE;}}
@media print{{body{{background:#0A2453!important;padding:0;}} .page{{page-break-inside:avoid;}} @page{{size:A4 landscape;margin:0;}}}}
</style></head>
<body><div class="page">

<div class="hdr">
  <img src="{PFC_LOGO}" alt="PFC" style="width:40px;height:40px;object-fit:contain;" onerror="this.style.display='none'"/>
  <div class="sep"></div>
  <div class="name">Rapport collectif</div>
  {f'<span class="pill">{mi.get("competition")}</span>' if mi.get("competition") else ''}
  <div class="hctx">
    <div class="hm"><span>{pfc_lbl} {_score_html} {adv_name}{" · " + date_long if date_long else ""}</span>{_adv_logo}</div>
    {f'<div class="hs">{_sub}</div>' if _sub else ''}
  </div>
</div>

<div class="body">
  <div class="left">
    <div class="sect"><span>STATISTIQUES</span>
      <span class="leg"><i style="background:{CYAN};"></i>{pfc_lbl}<i style="background:{CORAIL};"></i>{adv_name}</span></div>
    <div class="col">
      {card("Possession", _poss, 6)}
      {card("Finition", _fin, 6)}
      {card("Progression &amp; pertes", _prog, 6)}
      {card("Discipline", _disc, 3.2)}
    </div>
  </div>
  <div class="right">
    <div class="graph">
      <div class="gcard" style="grid-column:1 / span 2;grid-row:1;"><div class="gt"><b>Répartitions</b> · jeu offensif</div>{rep_html}</div>
      <div class="gcard" style="grid-column:3 / span 4;grid-row:1;"><div class="gt"><b>Temps de jeu effectif</b></div>{temps_html}
        <div class="gt" style="margin:10px 0 6px;"><b>GPS collectif</b></div>{gps_html}</div>
      <div class="gcard" style="grid-column:1 / span 2;grid-row:2;"><div class="gt"><b>Entrées dernier 1/3</b> · {_n_entrees}</div>
        <div style="margin:auto 0;"><div class="panel" style="flex:0 0 auto;"><img src="{b64_entree}"/></div>
        <div style="margin-top:10px;">{_couloirs_html}</div></div></div>
      <div class="gcard" style="grid-column:3 / span 2;grid-row:2;"><div class="gt"><b>Zones de récupération</b></div>
        <div class="panel" style="flex:0 1 auto;margin:auto 0;"><img src="{b64_recup}"/></div><div class="gn">Lancement de possession</div></div>
      <div class="gcard" style="grid-column:5 / span 2;grid-row:2;"><div class="gt"><b>Zones de perte</b></div>
        <div class="panel" style="flex:0 1 auto;margin:auto 0;"><img src="{b64_perte}"/></div><div class="gn">Issue d'action</div></div>
    </div>
  </div>
</div>

<div class="ftr">
  <span>Paris Football Club · Rapport collectif de match</span>
  <span style="overflow:hidden;white-space:nowrap;text-overflow:ellipsis;max-width:150mm;">{_footer}</span>
  <span style="color:#1FA8E0;font-weight:700;">Confidentiel</span>
</div>
</div>
<script>
(function(){{
  // Écran : ajuste la page paysage à la largeur de l'iframe Streamlit (pas d'effet à l'impression)
  function fit(){{var w=window.innerWidth||1135;var z=Math.min(1,(w-12)/1123);document.body.style.zoom=z;}}
  if(!window.matchMedia||!window.matchMedia('print').matches){{fit();window.addEventListener('resize',fit);}}
  window.addEventListener('beforeprint',function(){{document.body.style.zoom=1;}});
}})();
</script>
</body></html>"""


def compute_collective_gps_stats(gps_match_df, match_date=None, adversaire=None, journee=None):
    """Agrège les données GPS de TOUTES les joueuses PFC pour un match donné (vue collective).
    Retourne un dict de stats d'équipe (+ clé '_debug' avec les critères recherchés),
    ou {'_debug': {...}} seul si aucune donnée GPS ne correspond au match."""
    debug = {
        "searched_date": pd.Timestamp(match_date).strftime("%d/%m/%Y")
                          if match_date is not None and pd.notna(match_date) else None,
        "searched_adversaire": adversaire or None,
        "searched_journee": journee or None,
    }

    if gps_match_df is None or getattr(gps_match_df, "empty", True):
        debug["reason"] = "gps_match_df vide (aucune donnée GPS match chargée)"
        return {"_debug": debug}

    df = ensure_date_column(gps_match_df.copy())
    if "NOM" in df.columns:
        df = df[df["NOM"].notna() & (df["NOM"].astype(str).str.strip() != "")
                & (df["NOM"].astype(str).str.strip().str.lower() != "nan")]

    df_work = pd.DataFrame()
    md = pd.Timestamp(match_date).normalize() if match_date is not None and pd.notna(match_date) else None

    # ── Correspondance STRICTE par date (Activity Date du GPS vs date du fichier tactique) ──
    # C'est le critère prioritaire et le plus fiable : un adversaire peut apparaître deux fois
    # dans la saison (match aller / retour), donc matcher sur l'adversaire seul mélangerait les deux.
    if md is not None and "DATE" in df.columns:
        exact = df[df["DATE"].dt.normalize() == md]
        if not exact.empty:
            df_work = exact
        else:
            # Tolérance ±1 jour (décalage d'export), MAIS on exige en plus que l'adversaire
            # corresponde si on l'a, pour ne jamais mélanger aller/retour même à ±1 jour.
            pm1 = df[(df["DATE"].dt.normalize() >= md - pd.Timedelta(days=1)) &
                     (df["DATE"].dt.normalize() <= md + pd.Timedelta(days=1))]
            if adversaire and "__adversaire" in pm1.columns:
                _adv_norm = normalize_str(adversaire)
                pm1 = pm1[pm1["__adversaire"].astype(str).apply(
                    lambda a: _adv_norm in normalize_str(a) or normalize_str(a) in _adv_norm)]
            if not pm1.empty:
                df_work = pm1

    # ── Fallback UNIQUEMENT si aucune date n'est disponible du tout ──
    # Dans ce cas seulement : exiger adversaire ET journée ENSEMBLE (jamais l'un sans l'autre,
    # sinon on remélange aller/retour puisqu'ils partagent le même adversaire).
    if df_work.empty and md is None and adversaire and journee:
        mask = pd.Series(True, index=df.index)
        if "__journee" in df.columns:
            _j = re.sub(r"[^0-9]", "", str(journee)).zfill(2)
            mask &= df["__journee"].astype(str).apply(lambda x: re.sub(r"[^0-9]", "", str(x)).zfill(2) == _j)
        if "__adversaire" in df.columns:
            _adv_norm = normalize_str(adversaire)
            mask &= df["__adversaire"].astype(str).apply(
                lambda a: _adv_norm in normalize_str(a) or normalize_str(a) in _adv_norm)
        cand = df[mask]
        if not cand.empty:
            df_work = cand

    if df_work.empty:
        debug["reason"] = "aucune ligne GPS ne correspond aux critères ci-dessus"
        return {"_debug": debug}

    # Infos de diagnostic AVANT dédoublonnage (aide à distinguer un vrai doublon
    # d'une correspondance trop large qui aurait ramené un autre match/session)
    debug["n_lignes_brutes"] = int(len(df_work))
    if "__source_file" in df_work.columns:
        debug["fichiers_sources"] = sorted(set(df_work["__source_file"].dropna().astype(str).tolist()))
    if "NOM" in df_work.columns:
        debug["noms_bruts"] = sorted(set(df_work["NOM"].dropna().astype(str).str.strip().tolist()))

    # Dédoublonnage robuste : clé = tokens du nom triés (insensible à l'ordre "Nom Prénom"
    # vs "Prénom Nom", aux accents et à la casse) — plus fiable qu'une simple normalisation
    # texte qui aurait échoué si l'ordre des mots diffère entre deux exports du même fichier.
    if "Distance (m)" in df_work.columns:
        _name_col = "NOM" if "NOM" in df_work.columns else ("Player" if "Player" in df_work.columns else None)
        if _name_col is not None:
            df_work = df_work.copy()
            df_work["_dedup_key"] = df_work[_name_col].astype(str).apply(
                lambda v: " ".join(sorted(nom_tokens(v))))
            df_work = (df_work.sort_values("Distance (m)", ascending=False)
                              .drop_duplicates(subset=["_dedup_key"], keep="first"))

    debug["n_apres_dedup"] = int(len(df_work))

    def _sum(col):
        return float(pd.to_numeric(df_work[col], errors="coerce").sum()) if col in df_work.columns else None

    def _mean(col):
        v = pd.to_numeric(df_work[col], errors="coerce").mean() if col in df_work.columns else None
        return float(v) if v is not None and pd.notna(v) else None

    def _max(col):
        v = pd.to_numeric(df_work[col], errors="coerce").max() if col in df_work.columns else None
        return float(v) if v is not None and pd.notna(v) else None

    n_joueuses = int(df_work["_dedup_key"].nunique()) if "_dedup_key" in df_work.columns else (
        int(df_work["Player"].nunique()) if "Player" in df_work.columns else len(df_work))

    return {
        "n_joueuses": n_joueuses,
        "distance_totale": _sum("Distance (m)"),
        "distance_moyenne": _mean("Distance (m)"),
        "hid13_totale": _sum("Distance HID (>13 km/h)"),
        "hid19_totale": _sum("Distance HID (>19 km/h)"),
        "sprints23_totaux": _sum("Sprints_23"),
        "sprints25_totaux": _sum("Sprints_25"),
        "vmax_equipe": _max("Vitesse max (km/h)"),
        "accdec_totaux": _sum("#accel/decel"),
        "temps_jeu_moyen": _mean("Durée_min"),
        "_debug": debug,
    }


def get_gps_match_summary_for_player(gps_match_df: pd.DataFrame,
                                    player_name: str,
                                    match_date: Optional[pd.Timestamp] = None,
                                    match_label: Optional[str] = None) -> Optional[Dict[str, float]]:
    """Return a compact GPS summary for ONE player on ONE match (date/label based).

    Matching model:
    1) Prefer exact match on calendar day (DATE normalized).
    2) Fallback to ±1 day around the match date (timezone / midnight shifts).
    3) If match_date missing OR no rows found, try to extract a date from match_label / filename.
    4) If still none, pick the closest activity date (±3 days) with the largest duration/distance as a best-effort.
    """
    if gps_match_df is None or getattr(gps_match_df, "empty", True):
        return None

    df = gps_match_df.copy()
    df = ensure_date_column(df)

    if "Player" not in df.columns or "DATE" not in df.columns:
        return None

    p = nettoyer_nom_joueuse(player_name)
    p_tokens = nom_tokens(player_name)
    p_tokens_raw = set(normalize_name_raw(player_name).split())  # tokens sans tri

    # Filtrer d'abord les lignes agrégats (totaux équipe = NOM vide ou NaN)
    if "NOM" in df.columns:
        df = df[df["NOM"].notna() & (df["NOM"].astype(str).str.strip().str.lower() != "nan") & (df["NOM"].astype(str).str.strip() != "")].copy()

    def _match_player(val):
        v = str(val)
        # 1. Matching exact normalisé
        if nom_tokens(v) == p_tokens or nettoyer_nom_joueuse(v) == p:
            return True
        # 2. Matching via concordance manuelle GPS → canon
        v_mapped = apply_gps_name_map(v)
        if nettoyer_nom_joueuse(v_mapped) == p or nom_tokens(v_mapped) == p_tokens:
            return True
        # 3. Matching partiel : au moins 2 tokens communs ou un seul token si nom simple
        v_toks = set(normalize_name_raw(v).split())
        common = p_tokens_raw & v_toks
        if len(common) >= 2:
            return True
        if len(common) == 1 and (len(p_tokens_raw) == 1 or len(v_toks) == 1):
            return True
        return False

    # Essai 1 : colonne Player (issue de map_player_name)
    df_by_player = df[df["Player"].astype(str).apply(_match_player)].copy()
    # Essai 2 : colonne NOM brute (si map_player_name a mal mappé)
    df_by_nom = df[df["NOM"].astype(str).apply(_match_player)].copy() if "NOM" in df.columns else pd.DataFrame()
    # Prendre l'union (sans doublons) puis filtrer ensuite par match
    df = pd.concat([df_by_player, df_by_nom]).drop_duplicates().copy() if not df_by_player.empty or not df_by_nom.empty else pd.DataFrame()
    if df.empty:
        return None

    # ---- resolve match_date
    md = None
    if match_date is not None and pd.notna(match_date):
        md = pd.to_datetime(match_date, errors="coerce")
    if (md is None or pd.isna(md)) and match_label:
        md = extract_any_date_from_string(str(match_label))
    if md is not None and pd.notna(md):
        md = pd.Timestamp(md).normalize()

    # ---- Matching GPS : date exacte → ±1j → adversaire/journée → label
    df_work = pd.DataFrame()

    # 1) Par date exacte
    if md is not None and pd.notna(md):
        df_exact = df[df["DATE"].dt.normalize() == md].copy()
        if not df_exact.empty:
            df_work = df_exact
        else:
            # ±1 jour
            df_pm1 = df[(df["DATE"].dt.normalize() >= (md - pd.Timedelta(days=1))) &
                        (df["DATE"].dt.normalize() <= (md + pd.Timedelta(days=1)))].copy()
            if not df_pm1.empty:
                df_work = df_pm1

    # 2) Fallback par adversaire + journée dans __match_label / __adversaire / __journee
    # UNIQUEMENT si le match n'a pas de date : sinon un match sans GPS (ex. Sarcelles J2 U23
    # 19/09/2026) récupérait le GPS d'un autre match contre le même adversaire (U18 J09 Sarcelles
    # 17/01/2026) ou de même numéro de journée.
    if df_work.empty and match_label and (md is None or pd.isna(md)):
        ml_norm = normalize_str(str(match_label))
        # Chercher adversaire et journée extraits du label (ex: "25/26 · U19N · J02 · OL Lyonnes")
        _adv_tokens = set()
        _jrnee = ""
        _jm = re.search(r'\bJ(\d{1,2})\b', str(match_label), re.IGNORECASE)
        if _jm:
            _jrnee = _jm.group(1).zfill(2)
        # Tokens non-numériques non-génériques comme adversaire potentiel
        _generic = {'j', 'u19', 'u17', 'nat', 'u19n', 'u19f', 'pfc', 'paris', 'fc'}
        for tok in re.split(r'[\s·\-_]+', ml_norm):
            if tok and not tok.isdigit() and tok not in _generic and len(tok) >= 2:
                _adv_tokens.add(tok)

        if "__match_label" in df.columns:
            def _label_match(lbl):
                ln = normalize_str(str(lbl))
                # Match par journée
                if _jrnee:
                    lj = re.search(r'\bJ(\d{1,2})\b', ln, re.IGNORECASE)
                    if lj and lj.group(1).zfill(2) == _jrnee:
                        return True
                # Match par token adversaire
                return any(tok in ln for tok in _adv_tokens)
            df_lbl = df[df["__match_label"].astype(str).apply(_label_match)].copy()
            if not df_lbl.empty:
                df_work = df_lbl

        # Aussi essayer via __adversaire et __journee séparément
        if df_work.empty and ("__adversaire" in df.columns or "__journee" in df.columns):
            mask = pd.Series([True] * len(df), index=df.index)
            if _jrnee and "__journee" in df.columns:
                mask &= df["__journee"].astype(str).apply(
                    lambda j: re.sub(r'[^0-9]', '', str(j)).zfill(2) == _jrnee)
            if _adv_tokens and "__adversaire" in df.columns:
                mask &= df["__adversaire"].astype(str).apply(
                    lambda a: any(tok in normalize_str(a) for tok in _adv_tokens))
            df_adv = df[mask].copy()
            if not df_adv.empty:
                df_work = df_adv

    if df_work.empty:
        return None

    # ── Dédoublonnage : si plusieurs lignes pour la même joueuse sur le même match
    # (ex: 2 fichiers GPS exportés pour le même match : complet + par période),
    # garder UNIQUEMENT la ligne avec la plus grande distance (= session complète).
    if len(df_work) > 1 and "Distance (m)" in df_work.columns:
        dist_col = pd.to_numeric(df_work["Distance (m)"], errors="coerce")
        if dist_col.notna().any():
            best_idx = dist_col.idxmax()
            df_work = df_work.loc[[best_idx]].copy()

    def _num(col):
        if col not in df_work.columns:
            return np.array([np.nan])
        return pd.to_numeric(df_work[col], errors="coerce")

    out: Dict[str, float] = {}
    out["duration_min"] = float(np.nanmean(_num("Durée_min"))) if "Durée_min" in df_work.columns else (
        float(np.nanmean(_num("Durée"))) if "Durée" in df_work.columns else np.nan
    )
    out["distance_m"] = float(np.nansum(_num("Distance (m)"))) if "Distance (m)" in df_work.columns else np.nan
    out["hid13_m"] = float(np.nansum(_num("Distance HID (>13 km/h)"))) if "Distance HID (>13 km/h)" in df_work.columns else np.nan
    out["hid19_m"] = float(np.nansum(_num("Distance HID (>19 km/h)"))) if "Distance HID (>19 km/h)" in df_work.columns else np.nan
    out["d_13_19_m"] = float(np.nansum(_num("Distance 13-19 (m)"))) if "Distance 13-19 (m)" in df_work.columns else np.nan
    out["d_19_23_m"] = float(np.nansum(_num("Distance 19-23 (m)"))) if "Distance 19-23 (m)" in df_work.columns else np.nan
    out["d_23p_m"] = float(np.nansum(_num("Distance >23 (m)"))) if "Distance >23 (m)" in df_work.columns else np.nan
    out["acc_dec"] = float(np.nansum(_num("#accel/decel"))) if "#accel/decel" in df_work.columns else np.nan
    out["vmax_kmh"] = float(np.nanmax(_num("Vitesse max (km/h)"))) if "Vitesse max (km/h)" in df_work.columns else np.nan
    out["charge"] = float(np.nansum(_num("CHARGE"))) if "CHARGE" in df_work.columns else np.nan
    out["rpe"] = float(np.nanmean(_num("RPE"))) if "RPE" in df_work.columns else np.nan

    out["d_0_7"]     = float(np.nansum(_num("V_0_7")))      if "V_0_7"      in df_work.columns else np.nan
    out["d_7_13"]    = float(np.nansum(_num("V_7_13")))     if "V_7_13"     in df_work.columns else np.nan
    out["sprints_23"]= float(np.nansum(_num("Sprints_23"))) if "Sprints_23" in df_work.columns else np.nan
    out["sprints_25"]= float(np.nansum(_num("Sprints_25"))) if "Sprints_25" in df_work.columns else np.nan
    out["acc2"]      = float(np.nansum(_num("Acc_2")))            if "Acc_2"            in df_work.columns else np.nan
    out["acc3"]      = float(np.nansum(_num("Acc_3")))            if "Acc_3"            in df_work.columns else np.nan
    out["dec2"]      = float(np.nansum(_num("Dec_2")))            if "Dec_2"            in df_work.columns else np.nan
    out["dec3"]      = float(np.nansum(_num("Dec_3")))            if "Dec_3"            in df_work.columns else np.nan

    if all(pd.isna(v) for v in out.values()):
        return None
    return out

def nettoyer_tags_sportscode(df: pd.DataFrame) -> pd.DataFrame:
    """Valeurs multi-tags avec un premier tag vide (« , MT1 », « , Couloir Droit » : export
    Sportscode du 10/10/2026, Fontainebleau) → « MT1 ». Sans ça, tous les lecteurs qui prennent
    le premier tag (split(",")[0]) voient une valeur vide (possession par mi-temps à 0 %…)."""
    for c in df.columns:
        if df[c].dtype == object:
            s = df[c]
            m = s.astype(str).str.match(r"^\s*,")
            if m.any():
                df.loc[m, c] = s[m].astype(str).str.replace(r"^[\s,]+", "", regex=True).replace("", np.nan)
    return df


_GPS_GF1_EN_FR = {
    "Sensor": "Capteur", "Player No.": "Numéro de joueur", "Player Name": "Nom de joueur",
    "Time Played": "Temps joué", "HID Distance (>13 km/h)": "Distance HID (>13 km/h)",
    "HID Distance (>19 km/h)": "Distance HID (>19 km/h)", "Max Speed (km/h)": "Vitesse max (km/h)",
    "Max Acceleration (m/s²)": "Accélération maximale (m/s²)",
}


def traduire_colonnes_gps_en(df: pd.DataFrame) -> pd.DataFrame:
    """Exports GF1 en anglais (« Player Name », « Time Played »… : Game_Report U23, U23 Paris FC -
    EFPF 10/10/2026, certaines séances) → en-têtes français attendus par le reste de l'app."""
    if "Player Name" not in df.columns or "Activity Date" not in df.columns:
        return df
    ren = {}
    for c in df.columns:
        if c in _GPS_GF1_EN_FR:
            ren[c] = _GPS_GF1_EN_FR[c]
        elif str(c).startswith("Distance Speed Range ("):
            ren[c] = "Distance par plage de vitesse (" + str(c)[len("Distance Speed Range ("):]
        elif str(c).startswith("# of Decelerations ("):
            ren[c] = "# of Decélerations (" + str(c)[len("# of Decelerations ("):]   # orthographe du format FR
    return df.rename(columns=ren)


def read_csv_auto(path: str) -> pd.DataFrame:
    encodings = ["utf-8-sig", "utf-8", "latin1"]
    seps = [",", ";", "\t"]
    last_err = None
    for enc in encodings:
        for sep in seps:
            # Essai 1 : lecture stricte ; Essai 2 : on ignore les lignes malformées
            for bad_lines in ("error", "skip"):
                try:
                    df = pd.read_csv(path, encoding=enc, sep=sep, on_bad_lines=bad_lines)
                    if df.shape[1] == 1 and sep != "\t":
                        break  # mauvais séparateur, tenter le suivant
                    return traduire_colonnes_gps_en(df)
                except Exception as e:
                    last_err = e
                    if bad_lines == "error":
                        continue  # réessayer avec on_bad_lines='skip'
                    break  # passer à l'encodage/sep suivant
    raise last_err if last_err else ValueError(f"Impossible de lire le CSV: {path}")


def list_gps_files_local() -> List[str]:
    paths: List[str] = []

    gps_root = os.path.join(DATA_FOLDER, "gps")
    if os.path.exists(gps_root):
        for root, _, files in os.walk(gps_root):
            for f in files:
                if not f.lower().endswith(".csv"):
                    continue
                fn_norm = normalize_str(f)
                full = os.path.join(root, f)
                if ("gf1" in fn_norm) or ("seance" in fn_norm) or ("séance" in fn_norm) or ("gps" in fn_norm) or is_multisection_gps_v2_file(full):
                    paths.append(full)

    if os.path.exists(DATA_FOLDER):
        for f in os.listdir(DATA_FOLDER):
            if not f.lower().endswith(".csv"):
                continue
            fn_norm = normalize_str(f)
            full = os.path.join(DATA_FOLDER, f)
            if ("gf1" in fn_norm) or ("seance" in fn_norm) or ("séance" in fn_norm) or ("gps" in fn_norm) or is_multisection_gps_v2_file(full):
                paths.append(full)

    paths = sorted(list(dict.fromkeys(paths)))
    return paths


def standardize_gps_columns(df: pd.DataFrame, filename: str) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    if is_gf1_export_format(df):
        return standardize_gps_gf1_export(df, filename)

    colmap = {}
    for c in df.columns:
        nc = normalize_str(c)
        if nc in {"nom", "name", "joueur", "joueuse"}:
            colmap[c] = "NOM"
        elif nc == "date":
            colmap[c] = "DATE"
        elif "semaine" in nc or nc == "week":
            colmap[c] = "SEMAINE"
        elif "duree" in nc or "durée" in nc:
            colmap[c] = "Durée"
        elif "distance" in nc and "(m)" in nc:
            colmap[c] = "Distance (m)"
        elif "hid" in nc and "13" in nc:
            colmap[c] = "Distance HID (>13 km/h)"
        elif "hid" in nc and "19" in nc:
            colmap[c] = "Distance HID (>19 km/h)"
        elif "charge" in nc:
            colmap[c] = "CHARGE"
        elif "rpe" in nc:
            colmap[c] = "RPE"

    out = df.rename(columns=colmap).copy()

    if "DATE" not in out.columns:
        d = parse_date_from_gf1_filename(filename)
        if d:
            out["DATE"] = pd.Timestamp(d.date())

    if "SEMAINE" not in out.columns and "DATE" in out.columns:
        out["DATE"] = pd.to_datetime(out["DATE"], errors="coerce")
        out["SEMAINE"] = out["DATE"].dt.isocalendar().week.astype("Int64")

    out["__source_file"] = os.path.basename(filename)
    return out


@st.cache_data(ttl=1800, show_spinner=False)
def load_gps_raw(ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons) -> pd.DataFrame:
    files = list_gps_files_local()
    if not files:
        return pd.DataFrame()

    gf1_files = [p for p in files if normalize_str(os.path.basename(p)).startswith(normalize_str(GPS_GF1_PREFIX))]
    if not gf1_files:
        gf1_files = [p for p in files if "seance" in normalize_str(os.path.basename(p))]
    v2_files = [p for p in files if is_multisection_gps_v2_file(p)]
    gf1_files = list(dict.fromkeys(gf1_files + v2_files))
    if not gf1_files:
        return pd.DataFrame()

    gf1_files_sorted = []
    for p in gf1_files:
        d = parse_date_from_gf1_filename(os.path.basename(p))
        gf1_files_sorted.append((d or datetime.min, p))
    gf1_files_sorted.sort(key=lambda t: t[0])

    frames = []
    for _, p in gf1_files_sorted:
        try:
            fname = os.path.basename(p)
            if is_multisection_gps_v2_file(p):
                dfp = standardize_gps_v2_export(p, fname)
                if dfp.empty:
                    continue
            else:
                dfp = read_csv_auto(p)
                dfp = standardize_gps_columns(dfp, fname)
            dfp["__source_file"] = fname
            frames.append(dfp)
        except Exception as e:
            _warn(f"GPS: impossible de lire {os.path.basename(p)} → {e}")
            continue

    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if df.empty or "NOM" not in df.columns:
        return pd.DataFrame()

    mapped = []
    statuses = []
    for v in df["NOM"].astype(str).tolist():
        m, status, _ = map_player_name(v, ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons, cutoff_fuzzy=0.93)
        mapped.append(m)
        statuses.append(status)
    df["Player"] = mapped
    # Nettoyer les noms dupliqués type "NOM NOM" issus de concaténations GPS
    df["Player"] = df["Player"].apply(nettoyer_nom_joueuse)
    df["__name_status"] = statuses

    for c in [
        "Durée", "Durée_min",
        "Distance (m)",
        "Distance HID (>13 km/h)", "Distance HID (>19 km/h)",
        "Distance 13-19 (m)", "Distance 19-23 (m)", "Distance >23 (m)",
        "CHARGE", "RPE",
        "Sprints_23", "Sprints_25",
        "Vitesse max (km/h)",
    ]:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")

    if "Durée_min" not in df.columns and "Durée" in df.columns:
        df["Durée_min"] = pd.to_numeric(df["Durée"], errors="coerce")
    elif "Durée_min" in df.columns:
        df["Durée_min"] = pd.to_numeric(df["Durée_min"], errors="coerce")

    df["DATE"] = pd.to_datetime(df.get("DATE", pd.NaT), errors="coerce")
    return df


def compute_gps_weekly_metrics(df_gps: pd.DataFrame) -> pd.DataFrame:
    if df_gps is None or df_gps.empty:
        return pd.DataFrame()

    d = df_gps.copy()

    if "SEMAINE" not in d.columns:
        if "DATE" in d.columns:
            d["SEMAINE"] = pd.to_datetime(d["DATE"], errors="coerce").dt.isocalendar().week.astype("Int64")
        else:
            d["SEMAINE"] = pd.NA

    if "Durée_min" in d.columns:
        d["Durée_min"] = pd.to_numeric(d["Durée_min"], errors="coerce")
    elif "Durée" in d.columns:
        d["Durée_min"] = pd.to_numeric(d["Durée"], errors="coerce")
    else:
        d["Durée_min"] = np.nan

    if "CHARGE" not in d.columns and "RPE" in d.columns:
        d["CHARGE"] = pd.to_numeric(d["RPE"], errors="coerce").fillna(0) * d["Durée_min"].fillna(0)
    elif "CHARGE" in d.columns:
        d["CHARGE"] = pd.to_numeric(d["CHARGE"], errors="coerce")

    agg_map: Dict[str, str] = {}

    if "Distance (m)" in d.columns:
        d["Distance (m)"] = pd.to_numeric(d["Distance (m)"], errors="coerce")
        agg_map["Distance (m)"] = "sum"

    for col in ["Distance 13-19 (m)", "Distance 19-23 (m)", "Distance >23 (m)"]:
        if col in d.columns:
            d[col] = pd.to_numeric(d[col], errors="coerce")
            agg_map[col] = "sum"

    for col in ["Distance HID (>13 km/h)", "Distance HID (>19 km/h)"]:
        if col in d.columns and col not in agg_map:
            d[col] = pd.to_numeric(d[col], errors="coerce")
            agg_map[col] = "sum"

    if "Durée_min" in d.columns:
        agg_map["Durée_min"] = "sum"
    if "CHARGE" in d.columns:
        agg_map["CHARGE"] = "sum"

    if not agg_map:
        return pd.DataFrame()

    out = d.groupby(["Player", "SEMAINE"], as_index=False).agg(agg_map)

    if "CHARGE" in out.columns:
        out = out.sort_values(["Player", "SEMAINE"])
        out["Aigue"] = out["CHARGE"]
        out["Chronique"] = out.groupby("Player")["Aigue"].transform(lambda s: s.rolling(4, min_periods=1).mean())
        out["ACWR"] = np.where(out["Chronique"] > 0, out["Aigue"] / out["Chronique"], np.nan)
    else:
        out["ACWR"] = np.nan

    return out


def compute_acwr(gps_raw: pd.DataFrame, player_name: str, rpe: pd.DataFrame = None) -> pd.DataFrame:
    """Calcule l'ACWR hebdomadaire selon deux modèles pour une joueuse.

    Modèle 1 — Rolling Average (Gabbett 2016) :
        Aigu  = moyenne CHARGE sur les 7 derniers jours
        Chronique = moyenne CHARGE sur les 28 derniers jours
        ACWR_RA = Aigu / Chronique

    Modèle 2 — EWMA (Murray et al. 2016) :
        λ_a = 2 / (7 + 1)   → décroissance rapide (aigu)
        λ_c = 2 / (28 + 1)  → décroissance lente (chronique)
        EWMA_a(t) = CHARGE(t) × λ_a + EWMA_a(t-1) × (1 - λ_a)
        EWMA_c(t) = CHARGE(t) × λ_c + EWMA_c(t-1) × (1 - λ_c)
        ACWR_EWMA = EWMA_a(t) / EWMA_c(t)   (en fin de chaque semaine ISO)

    Retourne un DataFrame avec une ligne par semaine ISO et les colonnes :
        SEMAINE, DATE_FIN, CHARGE_semaine,
        Aigu_RA, Chronique_RA, ACWR_RA,
        Aigu_EWMA, Chronique_EWMA, ACWR_EWMA
    """
    if gps_raw is None or gps_raw.empty:
        return pd.DataFrame()

    df = gps_raw.copy()
    df = ensure_date_column(df)

    # Filtrer la joueuse
    _p = nettoyer_nom_joueuse(player_name)
    df = df[df["Player"].astype(str).apply(nettoyer_nom_joueuse) == _p].copy()
    if df.empty or "DATE" not in df.columns:
        return pd.DataFrame()

    df = df[df["DATE"].notna()].copy()
    df["DATE"] = pd.to_datetime(df["DATE"]).dt.normalize()

    if rpe is not None:
        # Charge interne (sRPE, Foster) : RPE saisie (Entraînement → RPE) × durée de la séance.
        # Durée = GPS de la joueuse ce jour-là ; à défaut (pas de balise), durée médiane de
        # l'équipe ce jour-là. Jour sans RPE = 0 (comme un jour de repos).
        if rpe.empty:
            return pd.DataFrame()
        _eq = ensure_date_column(gps_raw.copy())
        _eq = _eq[_eq["DATE"].notna()]
        _eq["DATE"] = pd.to_datetime(_eq["DATE"]).dt.normalize()
        _dur_eq = (_eq.assign(_d=pd.to_numeric(_eq.get("Durée_min"), errors="coerce"))
                   .groupby(["DATE", "Player"])["_d"].sum().groupby("DATE").median())
        _dur_j = df.assign(_d=pd.to_numeric(df.get("Durée_min"), errors="coerce")).groupby("DATE")["_d"].sum(min_count=1)
        r = rpe.groupby("DATE")["RPE"].mean().to_frame()
        r["DUREE"] = _dur_j.reindex(r.index)
        r["DUREE"] = r["DUREE"].fillna(_dur_eq.reindex(r.index))
        r = r[r["DUREE"].notna() & (r["DUREE"] > 0)]
        if r.empty:
            return pd.DataFrame()
        df = pd.DataFrame({"DATE": r.index, "CHARGE": (r["RPE"] * r["DUREE"]).values})
    elif "CHARGE" not in df.columns and "RPE" in df.columns and "Durée_min" in df.columns:
        df["CHARGE"] = (
            pd.to_numeric(df["RPE"], errors="coerce").fillna(0) *
            pd.to_numeric(df["Durée_min"], errors="coerce").fillna(0)
        )
    elif "CHARGE" in df.columns:
        df["CHARGE"] = pd.to_numeric(df["CHARGE"], errors="coerce").fillna(0)
    elif "Distance (m)" in df.columns:
        # Fallback : utiliser la distance comme proxy de charge
        df["CHARGE"] = pd.to_numeric(df["Distance (m)"], errors="coerce").fillna(0)
    else:
        return pd.DataFrame()

    # Agréger par jour (plusieurs sessions dans une journée → somme)
    daily = df.groupby("DATE")["CHARGE"].sum().reset_index()
    daily = daily.sort_values("DATE").reset_index(drop=True)

    # Créer une série continue jour par jour (combler les jours sans séance avec 0)
    if daily.empty:
        return pd.DataFrame()
    date_range = pd.date_range(daily["DATE"].min(), daily["DATE"].max(), freq="D")
    daily = daily.set_index("DATE").reindex(date_range, fill_value=0.0).rename_axis("DATE").reset_index()

    # ── Modèle 1 : Rolling Average ─────────────────────────────────────────────
    daily["Aigu_RA"]      = daily["CHARGE"].rolling(7,  min_periods=1).mean()
    daily["Chronique_RA"] = daily["CHARGE"].rolling(28, min_periods=1).mean()
    daily["ACWR_RA"]      = np.where(
        daily["Chronique_RA"] > 0,
        daily["Aigu_RA"] / daily["Chronique_RA"],
        np.nan
    )

    # ── Modèle 2 : EWMA (Murray et al. 2016) ───────────────────────────────────
    lam_a = 2 / (7  + 1)   # λ aigu
    lam_c = 2 / (28 + 1)   # λ chronique

    ewma_a = np.zeros(len(daily))
    ewma_c = np.zeros(len(daily))
    charges = daily["CHARGE"].values

    for i, c in enumerate(charges):
        if i == 0:
            ewma_a[i] = c
            ewma_c[i] = c
        else:
            ewma_a[i] = c * lam_a + ewma_a[i - 1] * (1 - lam_a)
            ewma_c[i] = c * lam_c + ewma_c[i - 1] * (1 - lam_c)

    daily["Aigu_EWMA"]      = ewma_a
    daily["Chronique_EWMA"] = ewma_c
    daily["ACWR_EWMA"]      = np.where(
        daily["Chronique_EWMA"] > 0,
        daily["Aigu_EWMA"] / daily["Chronique_EWMA"],
        np.nan
    )

    # ── Agréger par semaine ISO (fin de semaine = dimanche) ────────────────────
    daily["SEMAINE"] = daily["DATE"].dt.isocalendar().week.astype(int)
    daily["ANNEE"]   = daily["DATE"].dt.isocalendar().year.astype(int)

    # Fin de semaine = dernier jour de la semaine ISO (dimanche)
    weekly = (
        daily.groupby(["ANNEE", "SEMAINE"], sort=True)
        .agg(
            DATE_FIN        =("DATE",          "last"),
            CHARGE_semaine  =("CHARGE",        "sum"),
            Aigu_RA         =("Aigu_RA",       "last"),
            Chronique_RA    =("Chronique_RA",  "last"),
            ACWR_RA         =("ACWR_RA",       "last"),
            Aigu_EWMA       =("Aigu_EWMA",     "last"),
            Chronique_EWMA  =("Chronique_EWMA","last"),
            ACWR_EWMA       =("ACWR_EWMA",     "last"),
        )
        .reset_index()
    )

    weekly["Label_semaine"] = weekly.apply(
        lambda r: f"S{int(r['SEMAINE']):02d} ({r['DATE_FIN'].strftime('%d/%m')})", axis=1
    )

    return weekly


# =========================
# MÉTHODOLOGIE DE SUIVI DE LA CHARGE (classification GPS par catégorie)
# Reprise de la méthodologie de l'app d'Emma (paris-fc-charge/utils/metrics.py) :
# 4 catégories de métriques + heatmap de charge colorée par zone d'intensité.
# Adaptée aux colonnes GPS propres à cette app (format GF1 / Distance HID /
# plages de vitesse V_x_y). L'ACWR (Gabbett RA / Murray EWMA) ci-dessus reste
# le référentiel aigu/chronique de cette app et n'est pas remplacé.
# =========================

MONITORING_METRICS = {
    "Faible intensité & Volume": {
        "Distance (m)":               "Distance (m)",
        "Distance relative (m/min)":  "Volume (m/min)",
        "V_0_7":                      "Dist. 0-7 km/h (m)",
        "V_7_13":                     "Dist. 7-13 km/h (m)",
    },
    "Haute intensité": {
        "V_13_15":    "Dist. 13-15 km/h (m)",
        "V_15_19":    "Dist. 15-19 km/h (m)",
        "V_19_23":    "Dist. 19-23 km/h (m)",
        "Sprints_23": "Sprints >23 (nb)",
    },
    "Intensité max": {
        "Vitesse max (km/h)":            "Vit. max (km/h)",
        "V_23_25":                       "Dist. 23-25 km/h (m)",
        "V_sup25":                       "Dist. >25 km/h (m)",
        "Accélération maximale (m/s²)":  "Accél. max (m/s²)",
    },
    "Accélérations / Décélérations": {
        "Acc_2": "Acc. >2 m/s² (nb)",
        "Acc_3": "Acc. >3 m/s² (nb)",
        "Dec_2": "Déc. >2 m/s² (nb)",
        "Dec_3": "Déc. >3 m/s² (nb)",
    },
}

MONITORING_ALL_COLS   = [c for cat in MONITORING_METRICS.values() for c in cat.keys()]
MONITORING_ALL_LABELS = {c: lbl for cat in MONITORING_METRICS.values() for c, lbl in cat.items()}

MONITORING_CATEGORY_COLORS = {
    "Intensité max":                 "#BD3032",
    "Accélérations / Décélérations": "#F2A900",
    "Haute intensité":               "#0680BE",
    "Faible intensité & Volume":     "#007A7A",
}
MONITORING_METRIC_CATEGORY_COLOR = {
    c: MONITORING_CATEGORY_COLORS[cat]
    for cat, metrics in MONITORING_METRICS.items()
    for c in metrics
}

# Décimales à 1 chiffre pour les métriques de vitesse/accélération, 0 pour le reste.
_MONITORING_DECIMAL_COLS = {
    "Vitesse max (km/h)", "Accélération maximale (m/s²)", "Distance relative (m/min)",
}


def monitoring_metric_fmt(col_key: str) -> str:
    return ".1f" if col_key in _MONITORING_DECIMAL_COLS else ".0f"


# Couleur de base par zone (même palette que la méthodologie d'Emma) :
# violet = distance globale, vert→jaune→orange→rouge = intensité croissante,
# bleu Paris FC = tout le reste (vitesse max, accél/décél).
_MONITORING_HEAT_STD  = (6, 128, 190)
_MONITORING_HEAT_ZONE = {
    "Distance (m)":              (126, 87, 194),
    "Distance relative (m/min)": (126, 87, 194),
    "V_0_7":                     (18, 161, 80),
    "V_7_13":                    (18, 161, 80),
    "V_13_15":                   (232, 181, 0),
    "V_15_19":                   (232, 181, 0),
    "V_19_23":                   (234, 115, 23),
    "V_23_25":                   (189, 48, 50),
    "V_sup25":                   (189, 48, 50),
    "Sprints_23":                (189, 48, 50),
}
_MONITORING_HEAT_RGB = {
    MONITORING_ALL_LABELS[c]: _MONITORING_HEAT_ZONE.get(c, _MONITORING_HEAT_STD)
    for c in MONITORING_ALL_COLS
}


def monitoring_heatmap_styles(column):
    """Styles Pandas d'une colonne de heatmap de charge : couleur de base selon
    la zone d'intensité de la métrique, intensité de couleur = valeur (min→max
    de la colonne affichée), texte blanc/noir choisi pour rester lisible.
    Même logique que heatmap_styles() côté app d'Emma."""
    values = pd.to_numeric(column, errors="coerce")
    vmin, vmax = values.min(), values.max()
    r, g, b = _MONITORING_HEAT_RGB.get(column.name, _MONITORING_HEAT_STD)
    out = []
    for v in values:
        if pd.isna(v) or pd.isna(vmin) or pd.isna(vmax) or vmin == vmax:
            out.append("")
            continue
        ratio = (v - vmin) / (vmax - vmin)
        a = 0.12 + 0.80 * ratio
        lum = (0.2126 * (r * a + 255 * (1 - a))
               + 0.7152 * (g * a + 255 * (1 - a))
               + 0.0722 * (b * a + 255 * (1 - a)))
        fg = "white" if lum < 140 else "black"
        out.append(f"background-color: rgba({r},{g},{b},{a:.3f}); color: {fg}")
    return out


MONITORING_HEATMAP_LEGEND = (
    "<div style='display:flex;align-items:center;gap:14px;flex-wrap:wrap;"
    "margin:2px 0 6px 0;font-size:12px;color:#9FB8D8'>"
    "<span>Intensité couleur = valeur (clair → foncé)</span>"
    "<span><span style='color:#7E57C2'>■</span> distance/volume</span>"
    "<span><span style='color:#12A150'>■</span> 0-13 km/h</span>"
    "<span><span style='color:#E8B500'>■</span> 13-19 km/h</span>"
    "<span><span style='color:#EA7317'>■</span> 19-23 km/h</span>"
    "<span><span style='color:#BD3032'>■</span> sprint</span>"
    "<span><span style='color:#0680BE'>■</span> autres (vitesse max, accél/décél)</span></div>"
)


def monitoring_team_reference(gr_all: pd.DataFrame, ref_date) -> pd.Series:
    """Moyenne équipe (toutes joueuses) pour une date donnée — référence du
    profil, équivalent de team_df côté app d'Emma mais calculée localement
    sur les données GPS déjà chargées (pas de notion de poste côté GPS)."""
    if gr_all is None or gr_all.empty or "DATE" not in gr_all.columns or pd.isna(ref_date):
        return pd.Series(dtype=float)
    _same_day = gr_all[gr_all["DATE"].dt.normalize() == pd.Timestamp(ref_date).normalize()]
    if _same_day.empty:
        return pd.Series(dtype=float)
    return _same_day[[c for c in MONITORING_ALL_COLS if c in _same_day.columns]].mean(numeric_only=True)


def monitoring_profile_bars(row: pd.Series, ref: pd.Series, ref_label: str):
    """Graphique Plotly en barres : une barre par métrique GPS = % de la
    référence (moyenne équipe), colorée par catégorie, ligne à 100%, valeur
    brute affichée sur la barre. Port direct de _profile_bars() côté app
    d'Emma (paris-fc-charge/pages/1_Vue_individuelle.py), adapté aux colonnes
    MONITORING_ALL_COLS de cette app."""
    rows = []
    for col in MONITORING_ALL_COLS:
        pv  = pd.to_numeric(row.get(col, float("nan")), errors="coerce") if hasattr(row, "get") else float("nan")
        avg = pd.to_numeric(ref.get(col, float("nan")), errors="coerce") if hasattr(ref, "get") else float("nan")
        if pd.isna(pv) or pd.isna(avg) or avg == 0:
            continue
        pct = float(pv) / float(avg) * 100
        rows.append({
            "label": MONITORING_ALL_LABELS[col], "pct": round(pct, 1),
            "raw": f"{pv:{monitoring_metric_fmt(col)}}",
            "color": MONITORING_METRIC_CATEGORY_COLOR.get(col, "#0680BE"),
        })
    if not rows:
        return None
    d = pd.DataFrame(rows)
    fig = go.Figure(go.Bar(
        x=d["label"], y=d["pct"], text=d["raw"],
        textposition="inside", insidetextanchor="end",
        textfont=dict(size=14, color="white"),
        marker_color=d["color"],
        hovertemplate="%{x}<br>%{y:.1f}% de la référence<extra></extra>",
    ))
    fig.add_shape(
        type="line", x0=0, x1=1, xref="paper", y0=100, y1=100, yref="y",
        line=dict(color="rgba(200,216,232,0.5)", dash="dash", width=1.5),
    )
    fig.add_annotation(
        y=100, x=1.01, xref="paper", yref="y", text=ref_label,
        showarrow=False, xanchor="left", yanchor="middle",
        font=dict(size=11, color="rgba(200,216,232,0.8)"),
    )
    fig.update_layout(
        margin=dict(t=30, b=20, l=50, r=90),
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#C8D8E8"),
        xaxis=dict(showgrid=False, tickangle=-30),
        yaxis=dict(gridcolor="rgba(200,216,232,0.12)", zeroline=False, ticksuffix="%",
                   range=[0, max(float(d["pct"].max()) * 1.05, 115)]),
        showlegend=False, height=380,
    )
    return fig


# =========================
# GPS UI HELPERS
# =========================
def ensure_date_column(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    d = df.copy()

    # Combiner les colonnes candidates dans l'ordre de priorité : une ligne
    # sans "Activity Date" (ex. exports GF1 déjà standardisés) garde son DATE.
    s = pd.Series(pd.NaT, index=d.index, dtype="datetime64[ns]")
    for cand in ["Activity Date", "activity date", "DATE", "Date"]:
        if cand in d.columns:
            parsed = pd.to_datetime(d[cand], errors="coerce", utc=True)
            try:
                parsed = parsed.dt.tz_convert(None)
            except Exception:
                pass
            s = s.fillna(parsed)
    d["DATE"] = s

    if "__source_file" in d.columns:
        missing = d["DATE"].isna()
        if missing.any():
            extracted = (
                d.loc[missing, "__source_file"]
                .astype(str)
                .str.extract(r"(\d{2}[\./-]\d{2}[\./-]\d{2,4})", expand=False)
            )
            # Parsing élément par élément : les noms de fichiers mélangent
            # "28.07.25" et "01-08-2026", un format unique inféré en rate une partie.
            parsed = extracted.apply(
                lambda v: pd.to_datetime(v, dayfirst=True, errors="coerce") if isinstance(v, str) else pd.NaT
            )
            d.loc[missing, "DATE"] = pd.to_datetime(parsed, errors="coerce").values

    d["DATE"] = pd.to_datetime(d["DATE"], errors="coerce", utc=True)
    try:
        d["DATE"] = d["DATE"].dt.tz_convert(None)
    except Exception:
        pass

    return d

def _gps_get_numeric(d: pd.DataFrame, col: str) -> pd.Series:
    if d is None or d.empty or col not in d.columns:
        return pd.Series(dtype=float)
    return pd.to_numeric(d[col], errors="coerce")

def build_md_window_summary(d_player: pd.DataFrame, end_date, days: int = 7) -> pd.DataFrame:
    if d_player is None or d_player.empty or "DATE" not in d_player.columns:
        return pd.DataFrame()

    end_date = pd.Timestamp(end_date).normalize()
    start_date = end_date - pd.Timedelta(days=days - 1)

    d = d_player.copy()
    d["DATE"] = pd.to_datetime(d["DATE"], errors="coerce")
    d = d[d["DATE"].notna()].copy()
    d = d[(d["DATE"] >= start_date) & (d["DATE"] <= end_date)].copy()
    if d.empty:
        return pd.DataFrame()

    if "Distance relative (m/min)" not in d.columns:
        dist = _gps_get_numeric(d, "Distance (m)")
        dur = _gps_get_numeric(d, "Durée_min")
        d["Distance relative (m/min)"] = (dist / dur.replace(0, np.nan)).fillna(0)

    vars_map = {
        "Distance (m)": "Moyenne de Distance (m)",
        "Distance HID (>13 km/h)": "Moyenne de Distance HID (>13 km/h)",
        "Distance par plage de vitesse (15-19 km/h)": "Moyenne de Distance par plage de vitesse (15-19 km/h)",
        "Distance 13-19 (m)": "Moyenne de Distance 13-19 (m)",
        "Distance HID (>19 km/h)": "Moyenne de Distance HID (>19 km/h)",
        "Distance 19-23 (m)": "Moyenne de Distance 19-23 (m)",
        "Distance par plage de vitesse (>25 km/h)": "Moyenne de Distance par plage de vitesse (>25 km/h)",
        "Distance >23 (m)": "Moyenne de Distance >23 (m)",
        "Distance relative (m/min)": "Moyenne de Distance relative (m/min)",
        "#accel/decel": "Moyenne de # Acc/Dec",
    }

    agg_cols = [c for c in vars_map.keys() if c in d.columns]
    if not agg_cols:
        return pd.DataFrame()

    d["DATE_DAY"] = d["DATE"].dt.normalize()
    dd = d.groupby("DATE_DAY", as_index=False)[agg_cols].mean(numeric_only=True)

    dd["delta"] = (end_date - dd["DATE_DAY"]).dt.days.astype(int)
    dd = dd[(dd["delta"] >= 0) & (dd["delta"] <= (days - 1))].copy()
    dd["MD"] = dd["delta"].map(lambda k: "MD" if k == 0 else f"MD-{k}")

    out = dd.groupby("MD", as_index=False)[agg_cols].mean(numeric_only=True)

    order = [f"MD-{k}" for k in range(days - 1, 0, -1)] + ["MD"]
    out["__ord"] = out["MD"].map({lab: i for i, lab in enumerate(order)})
    out = out.sort_values("__ord").drop(columns="__ord")

    out = out.rename(columns=vars_map)
    return out

@_mpl_safe
def plot_gps_md_graph(summary: pd.DataFrame, selected_lines=None):
    if summary is None or summary.empty or "MD" not in summary.columns:
        return None

    import numpy as np

    d = summary.copy()

    md_order = [f"MD-{k}" for k in range(6, 0, -1)] + ["MD"]
    d["__ord"] = d["MD"].astype(str).map({lab: i for i, lab in enumerate(md_order)})
    d = d.sort_values("__ord").drop(columns="__ord")

    x_labels = d["MD"].astype(str).tolist()
    x = np.arange(len(x_labels))

    bar_col = "Moyenne de Distance (m)"
    candidates = [
        "Moyenne de Distance HID (>13 km/h)",
        "Moyenne de Distance 13-19 (m)",
        "Moyenne de Distance 19-23 (m)",
        "Moyenne de Distance >23 (m)",
        "Moyenne de # Acc/Dec",
        "Moyenne de Distance relative (m/min)",
        "Moyenne de Distance HID (>19 km/h)",
        "Moyenne de Distance par plage de vitesse (15-19 km/h)",
        "Moyenne de Distance par plage de vitesse (>25 km/h)",
    ]
    available_lines = [c for c in candidates if c in d.columns]

    if selected_lines:
        lines_to_plot = [c for c in selected_lines if c in available_lines]
    else:
        lines_to_plot = available_lines[:5]

    fig, ax1 = plt.subplots(figsize=(11.2, 5.6), dpi=170)
    fig.patch.set_facecolor("#061a2e")
    ax1.set_facecolor("#061a2e")

    ax1.grid(True, axis="y", linestyle="--", alpha=0.25)
    for sp in ax1.spines.values():
        sp.set_alpha(0.35)

    ax1.tick_params(axis="x", colors="white")
    ax1.tick_params(axis="y", colors="white")
    ax1.yaxis.label.set_color("white")

    if bar_col in d.columns:
        y_bar = pd.to_numeric(d[bar_col], errors="coerce").fillna(0.0).values
    else:
        y_bar = np.zeros(len(d))

    bar_width = 0.55
    bars = ax1.bar(
        x,
        y_bar,
        width=bar_width,
        alpha=0.45,
        edgecolor="white",
        linewidth=0.7,
        label=bar_col if bar_col in d.columns else "Distance (m)",
    )
    ax1.set_ylabel("Distance (m)")
    ax1.set_xticks(x)
    ax1.set_xticklabels(x_labels, rotation=0, ha="center", color="white")

    if len(y_bar) and np.nanmax(y_bar) > 0:
        ax1.set_ylim(0, float(np.nanmax(y_bar)) * 1.18)

    ax2 = ax1.twinx()
    ax2.set_facecolor("none")
    ax2.tick_params(axis="y", colors="white")
    ax2.yaxis.label.set_color("white")
    ax2.set_ylabel("Valeurs (axe droit)")

    palette = ["#2EC4B6", "#FF9F1C", "#E71D36", "#A06CD5", "#9BC53D", "#5BC0EB", "#FDE74C"]
    handles = []
    labels = []

    handles.append(bars)
    labels.append(bar_col if bar_col in d.columns else "Distance (m)")

    for i, col in enumerate(lines_to_plot):
        y = pd.to_numeric(d[col], errors="coerce").fillna(0.0).values
        color = palette[i % len(palette)]
        line, = ax2.plot(
            x,
            y,
            marker="o",
            markersize=5.0,
            linewidth=2.4,
            alpha=0.95,
            color=color,
            label=col,
        )
        handles.append(line)
        labels.append(col)

    try:
        y_all = []
        for col in lines_to_plot:
            y_all.extend(pd.to_numeric(d[col], errors="coerce").fillna(0.0).tolist())
        if y_all and np.nanmax(y_all) > 0:
            ax2.set_ylim(0, float(np.nanmax(y_all)) * 1.15)
    except Exception:
        pass

    leg = ax1.legend(
        handles,
        labels,
        loc="upper center",
        bbox_to_anchor=(0.5, -0.18),
        ncol=2,
        frameon=False,
        fontsize=9,
    )
    for txt in leg.get_texts():
        txt.set_color("white")

    ax1.set_title("Microcycle (MD-6 → MD)", color="white", pad=10, fontsize=13)

    fig.tight_layout()
    return fig

def gps_last_7_days_summary(gps_raw: pd.DataFrame, player_sel: str, end_date=None):
    if gps_raw is None or gps_raw.empty:
        return pd.DataFrame(), pd.DataFrame()

    d = gps_raw.copy()

    canon = nettoyer_nom_joueuse(player_sel)
    if "Player" in d.columns:
        d = d[d["Player"].astype(str).apply(nettoyer_nom_joueuse) == canon].copy()
    else:
        return pd.DataFrame(), pd.DataFrame()

    if d.empty:
        return pd.DataFrame(), pd.DataFrame()

    d = ensure_date_column(d)
    if "DATE" not in d.columns:
        return pd.DataFrame(), pd.DataFrame()

    d = d[d["DATE"].notna()].copy()
    if d.empty:
        return pd.DataFrame(), pd.DataFrame()

    d["DATE"] = pd.to_datetime(d["DATE"], errors="coerce")
    d = d[d["DATE"].notna()].copy()
    if d.empty:
        return pd.DataFrame(), pd.DataFrame()

    try:
        d["DATE"] = d["DATE"].dt.tz_localize(None)
    except Exception:
        pass

    if end_date is None:
        end_dt = pd.to_datetime(d["DATE"].max()).normalize()
    else:
        end_dt = pd.to_datetime(end_date).normalize()

    start_dt = end_dt - pd.Timedelta(days=6)
    end_inclusive = end_dt + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)

    df_7j = d[(d["DATE"] >= start_dt) & (d["DATE"] <= end_inclusive)].copy()
    if df_7j.empty:
        return pd.DataFrame(), pd.DataFrame()

    metric_cols = [c for c in [
        "Durée", "Durée_min",
        "Distance (m)",
        "Distance 13-19 (m)", "Distance 19-23 (m)", "Distance >23 (m)",
        "Distance HID (>13 km/h)", "Distance HID (>19 km/h)",
        "CHARGE", "RPE",
        "Sprints_23", "Sprints_25",
        "Vitesse max (km/h)", "#accel/decel",
    ] if c in df_7j.columns]

    for c in metric_cols:
        df_7j[c] = pd.to_numeric(df_7j[c], errors="coerce")

    means = df_7j[metric_cols].mean(numeric_only=True)
    sums = df_7j[metric_cols].sum(numeric_only=True)

    summary = pd.DataFrame([{
        "Player": canon,
        "Période": f"{start_dt.date()} → {end_dt.date()}",
        **{f"Moyenne 7j - {k}": (float(v) if pd.notna(v) else np.nan) for k, v in means.items()},
        **{f"Total 7j - {k}": (float(v) if pd.notna(v) else np.nan) for k, v in sums.items()},
        "Nb jours avec données (7j)": int(df_7j["DATE"].dt.date.nunique()),
        "Nb lignes": int(len(df_7j)),
    }])

    return df_7j, summary


def _warn(msg: str) -> None:
    """Accumule les avertissements système dans session_state sans les afficher."""
    try:
        buf = st.session_state.setdefault("_system_warnings", [])
        if msg not in buf:
            buf.append(msg)
    except Exception:
        pass  # hors contexte Streamlit (tests, import)



SYNC_INTERVALLE_MIN_S = 600   # pas plus d'une sync Drive automatique toutes les 10 min (toutes sessions)


@st.cache_resource(show_spinner=False)
def _sync_coordinateur() -> dict:
    """État de sync partagé par TOUTES les sessions du serveur (cache_resource survit aux
    reruns et à st.cache_data.clear()). Évite N syncs Drive simultanées qui écrivent dans
    le même data/ quand plusieurs personnes se connectent en même temps."""
    return {"lock": threading.Lock(), "en_cours": False, "debut": 0.0, "fin": 0.0}


def _run_initial_sync():
    """
    Télécharge depuis Drive et synchronise GPS + Photos.
    Exécutée UNE SEULE FOIS par session (guard _sync_done).
    Re-déclenchée par le bouton "Mettre à jour la base".
    Le spinner est géré par l'appelant (main()).
    """
    st.session_state["_system_warnings"] = []

    try:
        download_google_drive()
    except Exception as e:
        _warn(f"Drive: téléchargement principal échoué → {e}")

    try:
        sync_gps_from_drive_autonomous()
    except Exception as e:
        _warn(f"GPS: sync autonome échouée → {e}")

    try:
        sync_gps_match_from_drive()
    except Exception as e:
        _warn(f"GPS Match: sync échouée → {e}")

    try:
        sync_bepro_from_drive()
    except Exception as e:
        _warn(f"Bepro: sync échouée → {e}")

    try:
        sync_photos_from_drive()
    except Exception as e:
        _warn(f"Photos: sync échouée → {e}")

    # Index photos + concordance
    photos_index_local = build_photos_index_local()
    st.session_state["photos_index"] = photos_index_local
    ref_path = os.path.join(DATA_FOLDER, REFERENTIEL_FILENAME)
    if not os.path.exists(ref_path):
        ref_path = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME) or ""
    try:
        concordance = build_photo_concordance(ref_path, photos_index_local)
        st.session_state["photo_concordance"] = concordance
    except Exception as e:
        _warn(f"Photos: concordance échouée → {e}")
        st.session_state["photo_concordance"] = {}

    st.session_state["_sync_done"] = True
    st.cache_data.clear()


def filtrer_dates_saison(df, debut, fin, col="DATE"):
    """Lignes de `df` dont la date est dans [debut, fin] (df inchangé sans colonne date)."""
    if not isinstance(df, pd.DataFrame) or df.empty or col not in df.columns:
        return df
    d = pd.to_datetime(df[col], errors="coerce")
    return df[d.between(debut, fin)].copy()


@st.cache_data(ttl=1800, show_spinner=False)
def collect_data(selected_season=None):
    """
    Chargement principal des données PFC + EDF + GPS.
    Utilise un cache Parquet pour accélérer le chargement des nouvelles sessions.
    Les syncs Drive/GPS/Photos sont faits UNE SEULE FOIS au démarrage
    (voir _run_initial_sync) ou via le bouton "Mettre à jour".
    """
    # ── Cache Parquet — chargement rapide si les sources n'ont pas changé ──
    if selected_season is None and _parquet_cache_is_valid():
        _cached = _load_parquet_cache()
        if _cached is not None:
            return _cached
    ref_path = os.path.join(DATA_FOLDER, REFERENTIEL_FILENAME)
    if not os.path.exists(ref_path):
        ref_path = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME)
    if not ref_path or not os.path.exists(ref_path):
        return pd.DataFrame(), pd.DataFrame()

    ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons = build_referentiel_players(ref_path)
    name_report: List[dict] = []

    pfc_kpi, edf_kpi = pd.DataFrame(), pd.DataFrame()

    if not os.path.exists(DATA_FOLDER):
        return pd.DataFrame(), pd.DataFrame()

    fichiers = [
        f
        for f in os.listdir(DATA_FOLDER)
        if f.endswith((".csv", ".xlsx", ".xls")) and normalize_str(f) != normalize_str(PERMISSIONS_FILENAME)
    ]

    if selected_season and selected_season != "Toutes les saisons":
        keep_always_prefixes = ("EDF_",)
        keep_always_names = {EDF_JOUEUSES_FILENAME, REFERENTIEL_FILENAME, PASSERELLE_FILENAME}
        fichiers = [
            f for f in fichiers
            if (selected_season in f) or f.startswith(keep_always_prefixes) or (f in keep_always_names)
        ]

    gps_raw = load_gps_raw(ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons)
    gps_match = load_gps_match(ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons)
    # Saison choisie (« 2627 » = 01/07/2026 → 30/06/2027) : les GPS sont filtrés sur leurs
    # dates (les noms de fichiers GPS ne portent pas la saison).
    _s0, _s1 = _saison_date_range(selected_season)
    if _s0 is not None:
        _s1 = _s1 + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
        gps_raw, gps_match = (filtrer_dates_saison(d, _s0, _s1) for d in (gps_raw, gps_match))
    gps_week = compute_gps_weekly_metrics(gps_raw)

    # ======================================================
    # EDF (référentiel par poste)
    # ======================================================
    edf_path = os.path.join(DATA_FOLDER, EDF_JOUEUSES_FILENAME)
    if os.path.exists(edf_path):
        try:
            edf_joueuses = read_excel_auto(edf_path)
            if isinstance(edf_joueuses, dict):
                edf_joueuses = list(edf_joueuses.values())[0] if len(edf_joueuses) else pd.DataFrame()

            needed = {"Player", "Poste", "Temps de jeu"}
            if not needed.issubset(set(edf_joueuses.columns)):
                _warn(f"EDF_Joueuses.xlsx: colonnes manquantes → {edf_joueuses.columns.tolist()}")
            else:
                edf_j = edf_joueuses.copy()
                edf_j["Player_raw"] = edf_j["Player"].astype(str)

                canon_list = []
                for v in edf_j["Player_raw"].tolist():
                    canon, _, _ = map_player_name(v, ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons, cutoff_fuzzy=0.93)
                    canon_list.append(canon)
                edf_j["PlayerCanon"] = canon_list

                _tj = edf_j["Temps de jeu"] if "Temps de jeu" in edf_j.columns else pd.Series([0] * len(edf_j))
                edf_j["Temps de jeu"] = pd.Series(pd.to_numeric(_tj, errors="coerce"), index=edf_j.index).fillna(0)

                matchs_csv = [f for f in fichiers if f.startswith("EDF_U19_Match") and f.endswith(".csv")]
                all_edf_rows = []

                for csv_file in matchs_csv:
                    d = pd.read_csv(os.path.join(DATA_FOLDER, csv_file))
                    if "Row" not in d.columns:
                        continue

                    d = d.copy()
                    d["Player_raw"] = d["Row"].astype(str)

                    canon_d = []
                    for v in d["Player_raw"].tolist():
                        canon, _, _ = map_player_name(v, ref_set, alias_to_canon, tokenkey_to_canon, compact_to_canon, first_to_canons, last_to_canons, cutoff_fuzzy=0.93)
                        canon_d.append(canon)
                    d["PlayerCanon"] = canon_d

                    d = d.merge(edf_j[["PlayerCanon", "Poste", "Temps de jeu"]], on="PlayerCanon", how="left")

                    if "Poste" not in d.columns or d["Poste"].isna().mean() > 0.9:
                        _warn(f"EDF: merge faible sur {csv_file} (Poste NaN {d['Poste'].isna().mean():.0%})")
                        continue

                    df_duration = edf_j[["PlayerCanon", "Poste", "Temps de jeu"]].copy()
                    df_duration = df_duration.rename(columns={"PlayerCanon": "Player"})
                    df_duration["Temps de jeu (en minutes)"] = df_duration["Temps de jeu"]
                    df_duration = df_duration.drop(columns=["Temps de jeu"])

                    joueurs_edf = d.copy()
                    joueurs_edf["Row"] = joueurs_edf["PlayerCanon"]
                    joueurs_edf["Player"] = joueurs_edf["PlayerCanon"]

                    dfs = [df_duration]

                    for func in [
                        players_shots,
                        players_passes,
                        players_pass_directions,
                        players_dribbles,
                        players_defensive_duels,
                        players_interceptions,
                        players_ball_losses,
                    ]:
                        try:
                            res = func(joueurs_edf)
                            if res is not None and not res.empty:
                                dfs.append(res)
                        except Exception:
                            pass

                    df_edf = dfs[0]
                    for other in dfs[1:]:
                        df_edf = df_edf.merge(other, on="Player", how="outer")

                    df_edf.fillna(0, inplace=True)
                    df_edf = df_edf[df_edf["Temps de jeu (en minutes)"] >= 10].copy()

                    df_edf = create_metrics(df_edf)
                    df_edf = create_kpis(df_edf)
                    df_edf = create_poste(df_edf)

                    if not df_edf.empty and "Poste" in df_edf.columns:
                        all_edf_rows.append(df_edf)

                if all_edf_rows:
                    edf_full = pd.concat(all_edf_rows, ignore_index=True)
                    edf_kpi = edf_full.groupby("Poste").mean(numeric_only=True).reset_index()
                    edf_kpi["Poste"] = edf_kpi["Poste"].astype(str) + " moyenne (EDF)"

        except Exception as e:
            _warn(f"EDF: erreur chargement/calcul référentiel → {e}")

    # ── APL (Arkema Première Ligue) ──────────────────────────────────────
    try:
        df_apl_raw = load_apl_files()
        if not df_apl_raw.empty:
            df_apl = create_metrics(df_apl_raw)
            df_apl = create_kpis(df_apl)
            df_apl = create_poste(df_apl)
            # Renommer Poste pour l'affichage
            if "Poste" in df_apl.columns:
                df_apl["Poste"] = df_apl["Poste"].astype(str) + " moyenne (APL)"
            # Fusionner avec edf_kpi
            if edf_kpi is None or (isinstance(edf_kpi, pd.DataFrame) and edf_kpi.empty):
                edf_kpi = df_apl
            else:
                edf_kpi = pd.concat([edf_kpi, df_apl], ignore_index=True)
    except Exception as e:
        _warn(f"APL: erreur chargement → {e}")

    # ======================================================
    # PFC Matchs
    # ======================================================
    # Un même match peut être présent sous deux noms de fichier différents (ex.
    # "U19" et "U19F" pour le même export) — sans dédoublonnage, les stats de
    # chaque joueuse seraient comptées deux fois (cf. audit saison 2627, match
    # AAS Sarcelles J1). On ne peut pas se fier à un hash de contenu identique :
    # si Drive renvoie une version corrigée d'un seul des deux noms, les fichiers
    # divergent tout en représentant toujours le même match. On regroupe donc par
    # identité de match (journée, catégorie, date) et on ne garde que le fichier
    # le plus récemment modifié de chaque groupe.
    _pfc_candidates = []
    for filename in fichiers:
        if not (filename.endswith(".csv") and "PFC" in filename):
            continue
        parts = filename.split(".")[0].split("_")
        if len(parts) < 6:
            continue
        _match_key = (parts[3], parts[4], parts[5])
        _path = os.path.join(DATA_FOLDER, filename)
        try:
            _mtime = os.path.getmtime(_path)
        except OSError:
            continue
        _pfc_candidates.append((filename, _match_key, _mtime))

    # Exception : export collectif + export individuel du même match → réunis (cf. load_tactical_files).
    from import_csv import paire_complementaire, fusionner_sportscode
    _pfc_par_cle = {}
    for _filename, _key, _mtime in _pfc_candidates:
        _pfc_par_cle.setdefault(_key, []).append((_filename, _mtime))
    _pfc_files_to_process, _pfc_complement = set(), {}
    for _lst in _pfc_par_cle.values():
        _paire = (paire_complementaire([os.path.join(DATA_FOLDER, f) for f, _ in _lst])
                  if len(_lst) > 1 else None)
        if _paire:
            _ind, _col = os.path.basename(_paire[0]), os.path.basename(_paire[1])
            _pfc_files_to_process.add(_ind)
            _pfc_complement[_ind] = _col
        else:
            _pfc_files_to_process.add(max(_lst, key=lambda x: x[1])[0])
    for _filename, _key, _mtime in _pfc_candidates:
        if _filename not in _pfc_files_to_process and _filename not in _pfc_complement.values():
            _warn(f"Match: {_filename} ignoré — doublon d'un même match (fichier plus récent conservé)")

    for filename in fichiers:
        if filename not in _pfc_files_to_process:
            continue

        path = os.path.join(DATA_FOLDER, filename)

        try:
            parts = filename.split(".")[0].split("_")
            journee = parts[3]
            categorie = parts[4]
            date = parts[5]

            data = nettoyer_tags_sportscode(pd.read_csv(path))
            if filename in _pfc_complement:  # export individuel + export collectif du même match
                data = fusionner_sportscode(data, nettoyer_tags_sportscode(
                    pd.read_csv(os.path.join(DATA_FOLDER, _pfc_complement[filename]))))
            if "Row" not in data.columns:
                continue

            cols_to_fix = ["Row"] + [c for c in POST_COLS if c in data.columns]
            data = normalize_players_in_df(
                data,
                cols=cols_to_fix,
                ref_set=ref_set,
                alias_to_canon=alias_to_canon,
                tokenkey_to_canon=tokenkey_to_canon,
                compact_to_canon=compact_to_canon,
                first_to_canons=first_to_canons,
                last_to_canons=last_to_canons,
                filename=filename,
                report=name_report,
            )

            d2 = data.copy()
            d2["Row_clean"] = d2["Row"].astype(str).apply(nettoyer_nom_equipe)
            available_posts = [c for c in POST_COLS if c in d2.columns]

            if "Duration" in d2.columns and available_posts:
                mask_lineup = d2["Duration"].notna() & d2[available_posts].notna().any(axis=1)
            else:
                mask_lineup = pd.Series(False, index=d2.index)

            teams_found = d2.loc[mask_lineup, "Row_clean"].dropna().unique().tolist()

            if len(teams_found) < 2:
                candidates_team_like = []
                for v in d2["Row_clean"].dropna().unique().tolist():
                    if not looks_like_player(v) and v not in BAD_TOKENS and len(str(v).strip()) > 2:
                        candidates_team_like.append(v)
                if candidates_team_like:
                    vc = d2[d2["Row_clean"].isin(candidates_team_like)]["Row_clean"].value_counts()
                    teams_found = vc.index.tolist()

            if "PFC" in teams_found:
                equipe_pfc = "PFC"
                others = [t for t in teams_found if t != "PFC"]
                equipe_adv_team = others[0] if others else None
            else:
                equipe_pfc = teams_found[0] if len(teams_found) else str(parts[0]).strip()
                equipe_adv_team = teams_found[1] if len(teams_found) > 1 else None

            adv_label = infer_opponent_from_columns(data, equipe_pfc) or infer_opponent_from_filename(filename, equipe_pfc)
            if not adv_label:
                adv_label = "Adversaire inconnu"

            if not equipe_adv_team:
                equipe_adv_team = adv_label

            home_clean = nettoyer_nom_equipe(equipe_pfc)
            away_clean = nettoyer_nom_equipe(equipe_adv_team)

            match = d2[d2["Row_clean"].isin({home_clean, away_clean})].copy()

            _fallback_duration_df = None
            if match.empty:
                # Pas de ligne d'équipe ("PFC"/adversaire) dans ce CSV — calcul
                # du temps de jeu directement depuis les lignes joueuses plutôt
                # que d'abandonner silencieusement le fichier (cf. cas Sarcelles U18).
                _fallback_duration_df = players_duration_from_player_rows(d2, available_posts)
                if _fallback_duration_df.empty:
                    # Dernier recours : fichier de sauvetage temps de jeu (saisie
                    # manuelle staff) — certains exports n'ont ni ligne d'équipe
                    # ni poste renseigné sur aucune ligne (cf. audit saison 2526,
                    # ~12 matchs U18F).
                    _match_date = pd.to_datetime(date, format="%d-%m-%Y", errors="coerce")
                    _fallback_duration_df = get_temps_jeu_rescue_for_match(
                        load_temps_jeu_rescue(), _match_date, adv_label
                    )
                if _fallback_duration_df.empty:
                    _warn(f"Match: aucune ligne d'équipe ni donnée de temps de jeu exploitable dans {filename}")
                    continue
                _warn(f"Match: {filename} — pas de ligne d'équipe, temps de jeu calculé depuis les lignes joueuses ou le fichier de sauvetage")

            mask_joueurs = ~d2["Row_clean"].str.contains("CORNER|COUP-FRANC|COUP FRANC|PENALTY|CARTON", na=False)
            mask_joueurs &= ~d2.index.isin(match.index)
            joueurs = d2[mask_joueurs].copy()
            if joueurs.empty:
                joueurs = pd.DataFrame(columns=["Row", "Action"])

            df = create_data(match, joueurs, False, home_team=equipe_pfc, away_team=equipe_adv_team,
                              duration_df=_fallback_duration_df)
            if df.empty:
                continue

            if "Temps de jeu (en minutes)" in df.columns:
                num_cols = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c]) and c != "Temps de jeu (en minutes)"]
                # Cast int64 -> float64 avant scaling pour éviter "Invalid value X for dtype int64"
                df[num_cols] = df[num_cols].astype(float)
                for idx, r in df.iterrows():
                    tp = safe_float(r.get("Temps de jeu (en minutes)", np.nan), default=np.nan)
                    if np.isnan(tp) or tp <= 0:
                        continue
                    scale = 90.0 / tp
                    for col in num_cols:
                        if col == "Buts":
                            continue
                        if "Pourcentage" in col:
                            continue
                        df.loc[idx, col] = r[col] * scale

            df = create_metrics(df)
            df = create_kpis(df)
            df = create_poste(df)

            adversaire = adv_label
            saison = extract_season_from_filename(filename) or "Inconnue"
            df.insert(1, "Saison", saison)
            df.insert(2, "Adversaire", f"{journee} - {adversaire}")
            df.insert(3, "Journée", journee)
            df.insert(4, "Catégorie", categorie)
            df.insert(5, "Date", date)

            pfc_kpi = pd.concat([pfc_kpi, df], ignore_index=True)

        except Exception as e:
            _warn(f"Match: impossible de lire {filename} → {e}")
            continue

    _nr_df = pd.DataFrame(name_report).drop_duplicates() if name_report else pd.DataFrame()

    # ── Sauvegarder le cache Parquet pour accélérer les prochaines sessions ──
    if selected_season is None:
        _save_parquet_cache(pfc_kpi, edf_kpi, gps_raw, gps_week, gps_match, _nr_df)

    return pfc_kpi, edf_kpi, gps_raw, gps_week, gps_match, _nr_df


# =========================
# RADARS
# =========================
def fig_to_b64(fig) -> str:
    """Convertit une figure matplotlib en data URI base64 PNG."""
    import base64 as _b64
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=130, bbox_inches="tight",
                facecolor=fig.get_facecolor())
    buf.seek(0)
    return "data:image/png;base64," + _b64.b64encode(buf.read()).decode()


@st.cache_data(ttl=3600, show_spinner=False)
@_mpl_safe
def create_individual_radar(df: pd.DataFrame):
    if df is None or df.empty or "Player" not in df.columns:
        return None

    ordered_params = [
        "Timing", "Force physique",
        "Intelligence tactique",
        "Technique 1", "Technique 2", "Technique 3",
        "Explosivité", "Prise de risque",
        "Précision", "Sang-froid",
        "Créativité 1", "Créativité 2",
    ]

    available = [p for p in ordered_params if p in df.columns]
    if len(available) < 3:
        return None

    player = df.iloc[0].copy()

    FAMILY_COLOR = {
        "Timing": "#2FB8FF",
        "Force physique": "#2FB8FF",
        "Intelligence tactique": "#FFA06E",
        "Technique 1": "#FF6B6B",
        "Technique 2": "#FF6B6B",
        "Technique 3": "#FF6B6B",
        "Explosivité": "#7B84FF",
        "Prise de risque": "#7B84FF",
        "Précision": "#BFBFBF",
        "Sang-froid": "#BFBFBF",
        "Créativité 1": "#8E9BFF",
        "Créativité 2": "#8E9BFF",
    }
    slice_colors = [FAMILY_COLOR.get(p, "#9AA4B2") for p in available]

    values = [float(pd.to_numeric(player[p], errors="coerce")) if p in player else 0.0 for p in available]
    values = [0.0 if pd.isna(v) else max(0.0, min(100.0, v)) for v in values]
    values = [round(v) for v in values]  # entiers → pas de décimales dans le radar

    pizza = PyPizza(
        params=available,
        background_color="#061A40",
        straight_line_color="#2A4A7A",
        last_circle_color="#1FA8E0",
        straight_line_lw=0.8,
        last_circle_lw=1.5,
        other_circle_lw=0.6,
        other_circle_color="#2A4A7A",
    )

    fig, ax = pizza.make_pizza(
        values=values,
        figsize=(7, 7),
        slice_colors=slice_colors,
        value_colors=["#FFFFFF"] * len(available),
        kwargs_slices=dict(edgecolor="#061A40", linewidth=1.5),
        kwargs_params=dict(
            color="#C8D8E8",
            fontsize=7,
            fontfamily="sans-serif",
            fontweight="normal",
        ),
        kwargs_values=dict(
            color="#FFFFFF",
            fontsize=8,
            fontweight="bold",
            bbox=dict(
                edgecolor="#1FA8E0",
                facecolor="#0E2B5E",
                boxstyle="round,pad=0.25",
                lw=0.8,
            ),
        ),
    )

    import matplotlib.patches as patches

    zone_specs = [
        (40, "#FF6B6B", 0.07),
        (70, "#FFA06E", 0.06),
        (100, "#2ED47A", 0.04),
    ]

    for r, col, alpha in sorted(zone_specs, key=lambda x: x[0], reverse=True):
        circ = patches.Circle((0, 0), r, transform=ax.transData._b, color=col, alpha=alpha, zorder=0)
        ax.add_artist(circ)

    center = patches.Circle((0, 0), 4.0, transform=ax.transData._b, color="#061A40", zorder=10)
    ax.add_artist(center)

    fig.subplots_adjust(top=0.92, bottom=0.14, left=0.05, right=0.95)

    # Légende KPIs — 2 lignes de 3
    _families = [
        ("#2FB8FF", "Rigueur"),
        ("#FFA06E", "Récupération"),
        ("#FF6B6B", "Distribution"),
        ("#7B84FF", "Percussion"),
        ("#BFBFBF", "Finition"),
        ("#8E9BFF", "Créativité"),
    ]
    _x_positions = [0.05, 0.38, 0.68]
    for (_fc, _fl), _lx in zip(_families[:3], _x_positions):
        fig.text(_lx, 0.065, "●", color=_fc, fontsize=11, ha="left", va="bottom", transform=fig.transFigure)
        fig.text(_lx + 0.035, 0.065, _fl, color="#C8D8E8", fontsize=8.5, ha="left", va="bottom", transform=fig.transFigure)
    for (_fc, _fl), _lx in zip(_families[3:], _x_positions):
        fig.text(_lx, 0.03, "●", color=_fc, fontsize=11, ha="left", va="bottom", transform=fig.transFigure)
        fig.text(_lx + 0.035, 0.03, _fl, color="#C8D8E8", fontsize=8.5, ha="left", va="bottom", transform=fig.transFigure)

    fig.set_facecolor("#061A40")

    # Calculer forces/axes pour affichage externe (hors figure)
    vals = []
    for p in available:
        try:
            v = float(player.get(p, np.nan))
        except Exception:
            v = np.nan
        if not np.isnan(v):
            vals.append((p, v))

    vals_desc = sorted(vals, key=lambda t: t[1], reverse=True)
    vals_asc = sorted(vals, key=lambda t: t[1])
    top_n = vals_desc[:2]
    low_n = vals_asc[:2]
    top_txt = " • ".join([f"{k} ({v:.0f})" for k, v in top_n]) if top_n else "—"
    low_txt = " • ".join([f"{k} ({v:.0f})" for k, v in low_n]) if low_n else "—"

    return fig, top_txt, low_txt


@st.cache_data(ttl=3600, show_spinner=False)
@_mpl_safe
def create_comparison_radar(df, player1_name=None, player2_name=None, exclude_creativity: bool = False):
    if df is None or df.empty or len(df) < 2:
        return None

    metrics = [
        "Timing", "Force physique", "Intelligence tactique",
        "Technique 1", "Technique 2", "Technique 3",
        "Explosivité", "Prise de risque", "Précision", "Sang-froid",
    ]
    if not exclude_creativity:
        metrics += ["Créativité 1", "Créativité 2"]

    available = [m for m in metrics if m in df.columns]
    if len(available) < 3:
        # Fallback : utiliser toutes les colonnes numériques hors Player/Poste
        _skip = {"Player", "Poste", "Temps de jeu (en minutes)", "Buts"}
        available = [c for c in df.columns
                     if c not in _skip and pd.api.types.is_numeric_dtype(df[c])]
    if len(available) < 3:
        return None

    d = df.copy()

    for c in available:
        d[c] = pd.to_numeric(d[c], errors="coerce").clip(lower=0, upper=100).fillna(0.0)

    d2 = d.iloc[:2].copy()
    v1 = d2.iloc[0][available].values.astype(float)
    v2 = d2.iloc[1][available].values.astype(float)

    p1 = str(player1_name) if player1_name else str(d2.iloc[0].get("Player", "Joueuse A"))
    p2 = str(player2_name) if player2_name else str(d2.iloc[1].get("Player", "Joueuse B"))

    low, high = [0] * len(available), [100] * len(available)
    radar = Radar(available, low, high, num_rings=4, ring_width=1, center_circle_radius=1)


    fig = plt.figure(figsize=(8, 8))
    ax = fig.add_subplot(111)
    fig.patch.set_facecolor("#061A40")
    ax.set_facecolor("#061A40")

    radar.setup_axis(ax=ax, facecolor="None")
    radar.draw_circles(ax=ax, facecolor="#0E2B5E", edgecolor="#2A4A7A", lw=1.0)

    radar.draw_radar_compare(
        v1,
        v2,
        ax=ax,
        kwargs_radar={"facecolor": "#1FA8E0", "alpha": 0.50, "edgecolor": "#1FA8E0", "lw": 2.5},
        kwargs_compare={"facecolor": "#003189", "alpha": 0.55, "edgecolor": "#FFFFFF", "lw": 1.5},
    )

    radar.draw_range_labels(ax=ax, fontsize=10, color="#9FB8D8")
    radar.draw_param_labels(ax=ax, fontsize=12, color="#C8D8E8")

    # Titre discret centré tout en haut
    fig.text(0.5, 0.978, "COMPARAISON  ·  0 – 100", ha="center", va="top",
             fontsize=11, color="#9FB8D8", fontweight="normal")
    # Séparateur
    from matplotlib.lines import Line2D
    fig.add_artist(Line2D([0.03, 0.97], [0.960, 0.960], transform=fig.transFigure,
                          color="#2A4A7A", linewidth=0.8))
    # Noms bien espacés en dessous, plus petits pour éviter tout chevauchement
    fig.text(0.03, 0.955, f"\u25cf  {p1}", ha="left", va="top", fontsize=13, color="#1FA8E0", fontweight="bold")
    fig.text(0.97, 0.955, f"{p2}  \u25cf", ha="right", va="top", fontsize=13, color="#4A7FFF", fontweight="bold")

    delta = pd.Series(v1 - v2, index=available)

    top_pos = delta.sort_values(ascending=False).head(3)
    top_neg = delta.sort_values(ascending=True).head(3)

    def _fmt_series(s: pd.Series) -> str:
        parts = []
        for k, v in s.items():
            sign = "+" if v >= 0 else ""
            parts.append(f"{k} ({sign}{v:.0f})")
        return " • ".join(parts) if parts else "—"

    txt_pos = _fmt_series(top_pos)
    txt_neg = _fmt_series(top_neg)

    fig.subplots_adjust(top=0.90, bottom=0.18)

    fig.text(0.5, 0.11, f"✅ Avantages {p1} vs {p2} : {txt_pos}", ha="center", va="center", fontsize=11.5, color="#C8D8E8")
    fig.text(0.5, 0.075, f"⚠️ Axes d'amélioration {p1} vs {p2} : {txt_neg}", ha="center", va="center", fontsize=11.5, color="#C8D8E8")

    fig.text(0.98, 0.02, "Δ = (profil A - profil B)", ha="right", va="bottom", fontsize=9, color="#9FB8D8")
    fig.set_dpi(90)  # DPI réduit pour rendu plus rapide

    return fig


@_mpl_safe
def _make_match_bar_chart(labels, datasets, title, ylabel, figsize=(9,3.5), stacked=False):
    """Crée un graphique matplotlib barres groupées ou empilées."""
    fig, ax = plt.subplots(figsize=figsize, dpi=90)
    fig.patch.set_facecolor("#061A40")
    ax.set_facecolor("#061A40")

    n = len(labels)
    x = range(n)
    width = 0.8 / max(len(datasets), 1) if not stacked else 0.6

    bottom = [0.0] * n if stacked else None
    for i, (data, label, color) in enumerate(datasets):
        vals = [float(v) if v is not None and str(v) not in ("nan","") else 0.0 for v in data]
        if stacked:
            ax.bar(x, vals, width, label=label, color=color, bottom=bottom, edgecolor="#061A40", linewidth=0.5)
            bottom = [b + v for b, v in zip(bottom, vals)]
        else:
            offset = (i - len(datasets)/2 + 0.5) * width
            ax.bar([xi + offset for xi in x], vals, width, label=label, color=color, edgecolor="#061A40", linewidth=0.5)

    ax.set_xticks(list(x))
    ax.set_xticklabels(labels, rotation=30, ha="right", fontsize=9, color="#C8D8E8")
    ax.set_ylabel(ylabel, color="#9FB8D8", fontsize=9)
    ax.tick_params(colors="#9FB8D8", labelsize=9)
    ax.spines["bottom"].set_color("#2A4A7A")
    ax.spines["left"].set_color("#2A4A7A")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.yaxis.grid(True, color="#2A4A7A", linewidth=0.5, alpha=0.7)
    ax.set_axisbelow(True)
    if len(datasets) > 1:
        ax.legend(fontsize=8, facecolor="#0E2B5E", edgecolor="#2A4A7A", labelcolor="#C8D8E8", loc="upper right")
    fig.subplots_adjust(bottom=0.28, top=0.95, left=0.08, right=0.97)
    return fig


# ── Rapport de match individuel (v5) — helpers ────────────────────────────────

REPORT_SPIDER_KPIS = ["Rigueur", "Récupération", "Distribution", "Percussion", "Finition", "Créativité"]
REPORT_SPIDER_COLORS = {
    "Rigueur": "#2FB8FF", "Récupération": "#FFA06E", "Distribution": "#FF6B6B",
    "Percussion": "#7B84FF", "Finition": "#BFBFBF", "Créativité": "#8E9BFF",
}


def _report_pass_breakdown(d_rows) -> dict:
    """Passes d'une joueuse par plage de direction (tag Sportscode « Ungrouped » :
    Courte/Longue Avant, Arrière, Latérale G/D, Diago G/D) + passes vers le dernier tiers.
    Chaque entrée = [tentées, réussies]. Les diagonales sont comptées vers l'avant
    (et isolées dans "diago" pour l'affichage). Seules les passes avec un résultat
    (Réussie/Ratée) sont comptées, comme pour le total de passes."""
    out = {"avant": [0, 0], "arriere": [0, 0], "cotes": [0, 0], "dernier_tiers": [0, 0], "diago": 0}
    if d_rows is None or d_rows.empty or "Passe" not in d_rows.columns:
        return out
    _has_ung = "Ungrouped" in d_rows.columns
    for _, r in d_rows[d_rows["Passe"].notna()].iterrows():
        tags = [t.strip() for t in str(r.get("Passe", "")).split(",")]
        if "Réussie" not in tags and "Ratée" not in tags:
            continue
        ok = 1 if "Réussie" in tags else 0
        u = normalize_str(str(r.get("Ungrouped", ""))) if _has_ung else ""
        cat = None
        if "arriere" in u:
            cat = "arriere"
        elif "diago" in u:
            cat = "avant"
            out["diago"] += 1
        elif "laterale" in u:
            cat = "cotes"
        elif "avant" in u:
            cat = "avant"
        if cat:
            out[cat][0] += 1
            out[cat][1] += ok
        if "Passe dans dernier 1/3" in tags:
            out["dernier_tiers"][0] += 1
            out["dernier_tiers"][1] += ok
    return out


@st.cache_data(ttl=3600, show_spinner=False)
def _load_donnees_joueuses(path: str, _mtime: float) -> dict:
    """« Données joueuses.xlsx » (tout l'effectif) au même format que load_passerelle_data :
    {"NOM Prénom": {"Nom", "Prénom", "Date de naissance", "Pied Fort", "Poste 1", "Poste 2"}}.
    `_mtime` invalide le cache quand le fichier est resynchronisé."""
    out = {}
    try:
        df = read_excel_auto(path)
        if isinstance(df, dict):
            df = list(df.values())[0] if df else pd.DataFrame()
        if not isinstance(df, pd.DataFrame) or df.empty:
            return out
        col_nom = _find_col(df, "NOM", "Nom")
        col_prenom = _find_col(df, "Prénom", "Prenom")
        col_ddn = _find_col(df, "Née le", "Date de naissance", "Date de Naissance")
        col_pied = _find_col(df, "Latéralité", "Pied Fort", "Pied")
        col_p1 = _find_col(df, "Poste 1", "Poste1", "Poste principal")
        col_p2 = _find_col(df, "Poste 2", "Poste2", "Poste secondaire")
        for _, row in df.iterrows():
            nom = _passerelle_clean(row.get(col_nom)) if col_nom else ""
            if not nom:
                continue
            prenom = _passerelle_clean(row.get(col_prenom)) if col_prenom else ""
            out[f"{nom} {prenom}".strip()] = {
                "Nom": nom, "Prénom": prenom,
                "Date de naissance": _passerelle_fmt_date(row.get(col_ddn)) if col_ddn else "",
                "Pied Fort": _passerelle_clean(row.get(col_pied)) if col_pied else "",
                "Poste 1": _passerelle_clean(row.get(col_p1)) if col_p1 else "",
                "Poste 2": _passerelle_clean(row.get(col_p2)) if col_p2 else "",
            }
    except Exception as e:
        _warn(f"Données joueuses: erreur lecture → {e}")
    return out


def load_fiches_joueuses() -> dict:
    """Fiches saisies dans Gestion → Fiches joueuses : {"NOM Prénom": {"ddn", "pied", "poste1",
    "poste2"}}. Prioritaires sur « Données joueuses.xlsx » et sur les passerelles."""
    try:
        with open(FICHES_JOUEUSES_PATH, encoding="utf-8") as f:
            return json.load(f) or {}
    except Exception:
        return {}


def save_fiches_joueuses(fiches: dict) -> bool:
    try:
        os.makedirs(os.path.dirname(FICHES_JOUEUSES_PATH), exist_ok=True)
        with open(FICHES_JOUEUSES_PATH, "w", encoding="utf-8") as f:
            json.dump(fiches, f, ensure_ascii=False, indent=2)
        return True
    except Exception as e:
        _warn(f"Fiches joueuses : enregistrement impossible → {e}")
        return False


def _poste_canonique(v: str) -> str:
    """Ramène un poste saisi à la main au libellé de POSTES_JOUEUSES (« Défenseure Central
    Droit » → « Défenseure Centrale Droit ») ; "" si non reconnaissable (« Défen »)."""
    v = str(v or "").strip()
    if not v:
        return ""
    if v in POSTES_JOUEUSES:
        return v
    from difflib import get_close_matches
    _n = {normalize_str(p): p for p in POSTES_JOUEUSES}
    m_ = get_close_matches(normalize_str(v), list(_n), n=1, cutoff=0.88)
    return _n[m_[0]] if m_ else ""


def get_player_demographics(player: str) -> dict:
    """Date de naissance, pied fort, postes 1/2 de la joueuse.
    Source principale : « Données joueuses.xlsx » (tout l'effectif) ; complément : fichier
    des passerelles (load_passerelle_data, 6 joueuses seulement — c'était l'unique source
    jusqu'au 05/10/2026, d'où des « — » pour la plupart des joueuses).
    Correspondance exacte du nom nettoyé, sinon au moins 2 tokens communs (évite les homonymes de prénom)."""
    info = {"ddn": "", "pied": "", "poste1": "", "poste2": ""}
    data = {}
    try:
        data.update(load_passerelle_data() or {})
    except Exception:
        pass
    try:
        _dj = os.path.join(DATA_FOLDER, DONNEES_JOUEUSES_FILENAME)
        if not os.path.exists(_dj):
            _dj = find_local_file_by_normalized_name(DATA_FOLDER, DONNEES_JOUEUSES_FILENAME) or ""
        if _dj and os.path.exists(_dj):
            data.update(_load_donnees_joueuses(_dj, os.path.getmtime(_dj)))  # prioritaire
    except Exception:
        pass
    # Fiches modifiées dans l'app (Gestion → Fiches joueuses) : prioritaires sur les fichiers
    for _k, _f in load_fiches_joueuses().items():
        _vals = {"Date de naissance": _f.get("ddn", ""), "Pied Fort": _f.get("pied", ""),
                 "Poste 1": _f.get("poste1", ""), "Poste 2": _f.get("poste2", "")}
        _kn = nettoyer_nom_joueuse(_k)
        _hit = next((dk for dk, dv in data.items()
                     if nettoyer_nom_joueuse(f"{dv.get('Nom', '')} {dv.get('Prénom', '')}") == _kn
                     or nettoyer_nom_joueuse(dk) == _kn), None)
        if _hit:
            data[_hit] = {**data[_hit], **_vals}
        else:
            data[_k] = {"Nom": _k, "Prénom": "", **_vals}
    if not data:
        return info
    target = nettoyer_nom_joueuse(player or "")
    toks = nom_tokens(player or "")
    best, best_sc = None, 0
    for key, v in data.items():
        full = f"{v.get('Nom', '')} {v.get('Prénom', '')}".strip()
        if nettoyer_nom_joueuse(full) == target or nettoyer_nom_joueuse(key) == target:
            best, best_sc = v, 99
            break
        sc = len(toks & nom_tokens(full))
        if sc > best_sc:
            best, best_sc = v, sc
    if best is None or best_sc < 2:
        # Repli : orthographe différente selon la source (« GARBAA Dahlia » / « GARBAA DHALIA »,
        # nom composé partiel) — chaque mot du nom le plus court proche d'un mot de l'autre
        # (même règle que les noms GPS du Laboratoire), retenu seulement si une seule fiche correspond.
        from gps_compilation import sous_ensemble_flou
        _t = target.split()
        _cands = []
        for v in data.values():
            _f = nettoyer_nom_joueuse(f"{v.get('Nom', '')} {v.get('Prénom', '')}").split()
            if sous_ensemble_flou(_t, _f) or sous_ensemble_flou(_f, _t):
                _cands.append(v)
        _uniq = {id(v): v for v in _cands}
        if len(_uniq) != 1:
            return info
        best = next(iter(_uniq.values()))
    info.update({
        "ddn": best.get("Date de naissance", "") or "",
        "pied": best.get("Pied Fort", "") or "",
        "poste1": best.get("Poste 1", "") or "",
        "poste2": best.get("Poste 2", "") or "",
    })
    return info


def get_match_kpi_scores(pfc_kpi_all, player: str, match_rows: list) -> dict:
    """Scores KPI (Rigueur, Récupération, … — modèle create_metrics/create_kpis, percentiles
    calculés dans chaque match) de la joueuse sur les matchs sélectionnés, moyennés.
    Rattachement ligne pfc_kpi ↔ match par date (+ adversaire si plusieurs matchs le même jour).
    Retourne {kpi: score, "_n": nb matchs rattachés} ou {}."""
    if pfc_kpi_all is None or not isinstance(pfc_kpi_all, pd.DataFrame) or pfc_kpi_all.empty \
            or "Player" not in pfc_kpi_all.columns:
        return {}
    _names = pfc_kpi_all["Player"].astype(str)
    _target = nettoyer_nom_joueuse(player or "")
    df = pfc_kpi_all[_names.apply(nettoyer_nom_joueuse) == _target]
    if df.empty:
        _tk = nom_tokens(player or "")
        df = pfc_kpi_all[_names.apply(lambda n: len(nom_tokens(n) & _tk) >= 2)]
    if df.empty or "Date" not in df.columns:
        return {}
    _dts = pd.to_datetime(df["Date"], dayfirst=True, errors="coerce").dt.normalize()
    parts = []
    for r in match_rows:
        d = pd.to_datetime(r.get("date"), errors="coerce")
        if pd.isna(d):
            continue
        m = df[_dts == d.normalize()]
        if len(m) > 1 and r.get("adversaire") and "Adversaire" in m.columns:
            _an = normalize_str(r.get("adversaire"))
            m2 = m[m["Adversaire"].astype(str).apply(lambda a: _an in normalize_str(a) or normalize_str(a) in _an)]
            if not m2.empty:
                m = m2
        if not m.empty:
            parts.append(m.iloc[[0]])
    if not parts:
        return {}
    sub = pd.concat(parts, ignore_index=True)
    out = {}
    for k in REPORT_SPIDER_KPIS:
        if k in sub.columns:
            v = pd.to_numeric(sub[k], errors="coerce").mean()
            if pd.notna(v):
                out[k] = float(v)
    if out:
        out["_n"] = len(parts)
    return out


@_mpl_safe
def build_kpi_spider_b64(scores: dict) -> str:
    """Araignée 6 axes (indicateurs tactiques) sur panneau blanc (charte rapport v5) → data URI PNG."""
    params = [k for k in REPORT_SPIDER_KPIS if k in (scores or {})]
    if len(params) < 3:
        return ""
    values = [int(round(max(0.0, min(100.0, scores[k])))) for k in params]
    pizza = PyPizza(
        params=params, background_color="#FFFFFF",
        straight_line_color="#D5DCE8", last_circle_color="#0B2A5C",
        straight_line_lw=0.8, last_circle_lw=1.4, other_circle_lw=0.6, other_circle_color="#D5DCE8",
    )
    fig, ax = pizza.make_pizza(
        values=values, figsize=(4.4, 4.4),
        slice_colors=[REPORT_SPIDER_COLORS.get(p, "#9AA4B2") for p in params],
        value_colors=["#0B2A5C"] * len(params),
        kwargs_slices=dict(edgecolor="#FFFFFF", linewidth=1.5),
        kwargs_params=dict(color="#0B2A5C", fontsize=10, fontweight="bold"),
        kwargs_values=dict(color="#0B2A5C", fontsize=10, fontweight="bold",
                           bbox=dict(edgecolor="#0B2A5C", facecolor="#FFFFFF",
                                     boxstyle="round,pad=0.25", lw=0.8)),
    )
    fig.set_facecolor("#FFFFFF")
    try:
        return fig_to_b64(fig)
    finally:
        plt.close(fig)


@_mpl_safe
def build_touch_heatmap_b64(locs: list) -> str:
    """Heatmap lissée des ballons touchés, terrain horizontal blanc (attaque vers la droite).
    `locs` : coordonnées normalisées par compute_tactical_stats (x 0-100, y 0-68, y=0 en
    haut = couloir gauche, inversion MT2 appliquée). Densité = histogramme fin flouté par
    un noyau gaussien séparable (numpy seul, sans scipy) → data URI PNG."""
    from matplotlib.colors import LinearSegmentedColormap
    W, H, RES, SIGMA = 100.0, 68.0, 0.5, 4.5  # unités terrain (≈ m)
    nx, ny = int(W / RES), int(H / RES)
    xs, ys = [], []
    for l in locs or []:
        try:
            x, y = float(l["x"]), float(l["y"])
        except Exception:
            continue
        if np.isfinite(x) and np.isfinite(y):
            xs.append(x); ys.append(y)
    grid = np.zeros((ny, nx))
    if xs:
        hist, _, _ = np.histogram2d(ys, xs, bins=[ny, nx], range=[[0, H], [0, W]])
        s = SIGMA / RES
        k = np.arange(-int(3 * s), int(3 * s) + 1)
        ker = np.exp(-(k ** 2) / (2 * s ** 2)); ker /= ker.sum()
        grid = np.apply_along_axis(lambda r: np.convolve(r, ker, mode="same"), 1, hist)
        grid = np.apply_along_axis(lambda c: np.convolve(c, ker, mode="same"), 0, grid)
    vmax = grid.max() if grid.max() > 0 else 1.0
    cmap = LinearSegmentedColormap.from_list(
        "pfc_heat_v5", [(0.0, "#5D6FC2"), (0.25, "#8FA3DC"), (0.5, "#E9E2EE"),
                        (0.75, "#F0A07A"), (1.0, "#D23F37")])

    fig, ax = plt.subplots(figsize=(5.2, 3.7), dpi=160)
    fig.patch.set_facecolor("#FFFFFF")
    ax.set_facecolor("#FFFFFF")
    # y=0 (couloir gauche) affiché en haut
    ax.imshow(grid, extent=(0, W, H, 0), cmap=cmap, vmin=0, vmax=vmax,
              interpolation="bilinear", zorder=1)
    lc, lw = "#1B1B1B", 0.8
    for patch in [
        plt.Rectangle((0, 0), W, H, fill=False),
        plt.Rectangle((0, 13.84), 16.5, 40.32, fill=False),
        plt.Rectangle((0, 24.84), 5.5, 18.32, fill=False),
        plt.Rectangle((W - 16.5, 13.84), 16.5, 40.32, fill=False),
        plt.Rectangle((W - 5.5, 24.84), 5.5, 18.32, fill=False),
        plt.Rectangle((-1.8, H / 2 - 3.66), 1.8, 7.32, fill=False),
        plt.Rectangle((W, H / 2 - 3.66), 1.8, 7.32, fill=False),
        plt.Circle((W / 2, H / 2), 9.15, fill=False),
    ]:
        patch.set_edgecolor(lc); patch.set_linewidth(lw); patch.set_zorder(3)
        ax.add_patch(patch)
    ax.plot([W / 2, W / 2], [0, H], color=lc, lw=lw, zorder=3)
    ax.annotate("", xy=(62, H + 3.2), xytext=(38, H + 3.2),
                arrowprops=dict(arrowstyle="-|>", color="#0B2A5C", lw=1.2), annotation_clip=False)
    ax.text(W / 2, H + 5.6, "Sens du jeu", ha="center", va="top", fontsize=7, color="#0B2A5C")
    ax.set_xlim(-3, W + 3); ax.set_ylim(H + 8, -2)
    ax.set_xticks([]); ax.set_yticks([])
    for sp in ax.spines.values():
        sp.set_visible(False)
    fig.subplots_adjust(0, 0, 1, 1)
    try:
        return fig_to_b64(fig)
    finally:
        plt.close(fig)


REPORT_BACKGROUND_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets", "fond_rapport_match.jpg")


@functools.lru_cache(maxsize=1)
def _report_background_uri() -> str:
    """Fond du rapport de match (plan de Paris navy) en data URI, lu une seule fois.
    Fichier versionné dans assets/ (pas dans data/, qui n'est jamais commit)."""
    try:
        import base64 as _b64bg
        with open(REPORT_BACKGROUND_PATH, "rb") as f:
            return "data:image/jpeg;base64," + _b64bg.b64encode(f.read()).decode()
    except Exception:
        return ""


def build_tactical_report_html(
    df_tactic,
    player_canon: str,
    gps_summary=None,
    photo_b64: str = "",
    match_info: dict = None,
    pfc_kpi_row=None,
    radar_b64: str = "",
    gps_match_df=None,
    selected_indicators: set = None,
    player_info: dict = None,
    kpi_scores: dict = None,
    tactic_dfs: list = None,
    bepro_stats: dict = None,
    temps_compo: float = None,
    temps_saisi: float = None,
) -> str:
    """Rapport de match individuel A4 paysage (v5, charte navy) :
    1. Identité (nom, date de naissance, pied fort, postes 1/2) + contexte (adversaire/score
       sur un match, nombre de matchs analysés en compilation)
    2. Temps de jeu (GPS « Temps joué », cumulé si plusieurs matchs)
    3. Statistiques générales · techniques (distribution / offensif / défensif) · athlétiques
    4. Heatmap des ballons touchés + araignée des indicateurs tactiques (modèle de scoring KPI).
    `tactic_dfs` : liste des fichiers tactiques d'une compilation, pour calculer les
    localisations match par match (inversion MT2 propre à chaque fichier)."""
    _all = set(MATCH_REPORT_ALL_INDICATORS)
    _msel = _all if selected_indicators is None else (set(selected_indicators) & _all)
    if not _msel:  # ancien template (libellés v4) → tout afficher
        _msel = _all

    player_label = str(player_canon or "").strip()
    mi = match_info or {}
    pinfo = player_info or {}

    # ── GPS ───────────────────────────────────────────────────────────────────
    _gps = None
    if isinstance(gps_summary, dict) and gps_summary:
        _gps = gps_summary
    elif isinstance(gps_summary, pd.DataFrame) and not gps_summary.empty:
        _gps = gps_summary.iloc[0].to_dict()

    def _gf(key):
        if _gps is None:
            return None
        v = pd.to_numeric(_gps.get(key, None), errors="coerce")
        return None if pd.isna(v) else float(v)

    def _fmt_int(v, unit=""):
        return "—" if v is None else f"{int(round(v)):,}".replace(",", " ") + unit

    # ── Stats tactiques ────────────────────────────────────────────────────────
    s = compute_tactical_stats(df_tactic, player_canon) if df_tactic is not None and not df_tactic.empty else {}

    def _si(key):
        try:
            return int(float(s.get(key, 0) or 0))
        except Exception:
            return 0

    def _pct(ok, tot):
        return int(round(ok / tot * 100)) if tot else 0

    p_ok, p_ko = _si("passes_ok"), _si("passes_ko"); p_tot = p_ok + p_ko
    d_ok, d_ko = _si("drib_ok"), _si("drib_ko"); d_tot = d_ok + d_ko
    sol_ok, sol_ko = _si("sol_ok"), _si("sol_ko"); sol_tot = sol_ok + sol_ko
    aer_ok, aer_ko = _si("aer_ok"), _si("aer_ko"); aer_tot = aer_ok + aer_ko
    du_ok, du_ko = _si("duels_gagnes"), _si("duels_perdus"); du_tot = du_ok + du_ko
    t_tot, t_cad, t_but = _si("tirs_tot"), _si("tirs_cadres"), _si("tirs_buts")
    interc, pertes, ballons = _si("interceptions"), _si("pertes"), _si("ballons")

    d_rows = pd.DataFrame()
    if df_tactic is not None and not df_tactic.empty:
        try:
            d_rows = _filter_player_rows(df_tactic, player_canon)
        except Exception:
            d_rows = pd.DataFrame()
    pb = _report_pass_breakdown(d_rows)
    assists = 0
    if not d_rows.empty and "Passe" in d_rows.columns:
        assists = int(d_rows["Passe"].dropna().astype(str).str.count("Passe Décisive").sum())

    # Localisations (carte des zones) : match par match en compilation
    locs = []
    if tactic_dfs:
        for _dfi in tactic_dfs:
            try:
                if _dfi is not None and not _dfi.empty:
                    locs.extend(compute_tactical_stats(_dfi, player_canon).get("locs", []))
            except Exception:
                pass
    else:
        locs = s.get("locs", [])

    # Données Bepro (si l'export du/des match(s) est disponible et contient la joueuse) :
    # elles remplacent le tagging Sportscode pour les stats techniques et la heatmap —
    # tagging plus complet (direction / zone de chaque passe, coordonnées de chaque action)
    # et identique aux chiffres de la plateforme Bepro. Score, poste joué et GPS inchangés.
    _src_tech = "Sportscode"
    if bepro_stats:
        _b = bepro_stats
        p_ok, p_ko = int(_b.get("passes_ok", 0)), int(_b.get("passes_ko", 0)); p_tot = p_ok + p_ko
        d_ok, d_ko = int(_b.get("drib_ok", 0)), int(_b.get("drib_ko", 0)); d_tot = d_ok + d_ko
        sol_ok, sol_ko = int(_b.get("sol_ok", 0)), int(_b.get("sol_ko", 0)); sol_tot = sol_ok + sol_ko
        aer_ok, aer_ko = int(_b.get("aer_ok", 0)), int(_b.get("aer_ko", 0)); aer_tot = aer_ok + aer_ko
        du_ok, du_ko = int(_b.get("duels_gagnes", 0)), int(_b.get("duels_perdus", 0)); du_tot = du_ok + du_ko
        t_tot, t_cad, t_but = int(_b.get("tirs_tot", 0)), int(_b.get("tirs_cadres", 0)), int(_b.get("tirs_buts", 0))
        interc, pertes, ballons = int(_b.get("interceptions", 0)), int(_b.get("pertes", 0)), int(_b.get("ballons", 0))
        assists = int(_b.get("assists", 0))
        pb = _b.get("pass_breakdown") or pb
        locs = _b.get("locs") or locs
        _src_tech = "Bepro"

    # Poste joué (fallback du poste 1 si absent du fichier joueuses)
    _poste_tac = ""
    if not d_rows.empty and "Poste" in d_rows.columns:
        _pv = d_rows["Poste"].dropna().astype(str).str.split(",").str[0].str.strip()
        _pv = _pv[_pv.ne("") & _pv.str.lower().ne("nan")]
        if not _pv.empty:
            _poste_tac = _pv.mode().iloc[0]

    # ── Identité ──────────────────────────────────────────────────────────────
    n_matchs = int(mi.get("n_matchs", 1) or 1)
    _ref_date = None
    try:
        _ref_date = pd.Timestamp(mi.get("date")) if mi.get("date") else None
    except Exception:
        _ref_date = None
    ddn = str(pinfo.get("ddn", "") or "").strip()
    age_txt = ""
    if ddn:
        _dob = pd.to_datetime(ddn, dayfirst=True, errors="coerce")
        if pd.notna(_dob):
            _r = _ref_date if _ref_date is not None and pd.notna(_ref_date) else pd.Timestamp.today()
            _age = _r.year - _dob.year - ((_r.month, _r.day) < (_dob.month, _dob.day))
            age_txt = f"{_age} ans"
    pied = str(pinfo.get("pied", "") or "").strip()
    poste1 = str(pinfo.get("poste1", "") or "").strip() or _poste_tac
    poste2 = str(pinfo.get("poste2", "") or "").strip()

    # ── Temps de jeu (GPS) ────────────────────────────────────────────────────
    tps = _gf("duration_min")
    n_gps = int(_gps.get("_n_matchs_gps", 1)) if _gps and _gps.get("_n_matchs_gps") else (1 if tps else 0)
    tps_txt = _fmt_int(tps)
    tps_sub = "Temps joué · GPS"
    if n_matchs > 1:
        tps_sub = f"Cumul GPS · {n_gps}/{n_matchs} match{'s' if n_matchs > 1 else ''}"
        if tps and n_gps:
            tps_sub += f" · moy. {int(round(tps / n_gps))} min"
    # Matchs Bepro : temps joué Bepro (entrée → sortie d'après les actions), plus proche de
    # ce que les joueuses voient sur Bepro que le temps de présence GPS.
    _tps_compo = False
    if bepro_stats and bepro_stats.get("temps_jeu_min"):
        tps = float(bepro_stats["temps_jeu_min"])
        tps_txt = _fmt_int(tps)
        tps_sub = "Temps joué · Bepro" if n_matchs <= 1 else f"Cumul Bepro · {n_matchs} matchs · moy. {int(round(tps / n_matchs))} min"
    elif temps_saisi:
        # Joueuse suivie (Recrutement) : temps de jeu saisi à l'ajout du match.
        tps = float(temps_saisi)
        tps_txt = _fmt_int(tps)
        tps_sub = "Temps de jeu saisi" if n_matchs <= 1 else f"Cumul saisi · {n_matchs} matchs"
        _tps_compo = True
    elif (tps is None or not tps) and temps_compo:
        # Ni GPS ni Bepro : temps effectif d'après la composition Sportscode (méthode d'avant)
        tps = float(temps_compo)
        tps_txt = _fmt_int(tps)
        tps_sub = "Temps effectif · composition Sportscode"
        _tps_compo = True

    # ── Contexte match ────────────────────────────────────────────────────────
    adversaire = mi.get("adversaire", "") or ""
    score = mi.get("score", "") or ""
    competition = mi.get("competition", "") or ""
    journee = mi.get("journee", "") or ""
    match_date = ""
    if _ref_date is not None and pd.notna(_ref_date):
        match_date = _ref_date.strftime("%d/%m/%Y")


    # ── Présentation (charte v5 : navy, cartes arrondies, Unbounded/Inter) ─────
    _JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
    _MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
             "septembre", "octobre", "novembre", "décembre"]
    date_long = ""
    if _ref_date is not None and pd.notna(_ref_date):
        date_long = f"{_JOURS[_ref_date.weekday()]} {_ref_date.day} {_MOIS[_ref_date.month - 1]} {_ref_date.year}"

    PFC_LOGO = "https://i.postimg.cc/J4vyzjXG/Logo-Paris-FC.png"
    _bg_uri = _report_background_uri()
    _bg_css = f"url('{_bg_uri}') center/cover no-repeat," if _bg_uri else ""

    def _show(*labels):
        return any(l in _msel for l in labels)

    def _pct_txt(ok, tot):
        return f'<span class="pc">({_pct(ok, tot)}%)</span>' if tot else ""

    def row(lbl, val, extra=""):
        return f'<div class="r"><div class="rl">{lbl}</div><div class="rv">{val}{extra}</div></div>'

    def card(title, body, cls=""):
        if not body:
            return ""
        # flex-grow ∝ nombre de lignes : la colonne remplit la page avec un interligne homogène
        _n = body.count('class="r"') + 2 * body.count('class="cells"') + body.count('class="cell"') // 2 + body.count('class="tr"')
        return (f'<div class="card {cls}" style="flex-grow:{max(1, _n)};"><div class="ct">{title}</div>'
                f'<div class="rows">{body}</div></div>')

    # Identité — pastilles de poste
    pills = ""
    if poste1:
        pills += f'<span class="pill">{poste1}</span>'
    if poste2:
        pills += f'<span class="pill pill-o">{poste2}</span>'

    # Contexte (en-tête droite)
    if n_matchs > 1:
        _lines = [x for x in (mi.get("match_lines") or []) if x]
        _ml = " · ".join(_lines[:6]) + (f" · +{len(_lines) - 6}" if len(_lines) > 6 else "")
        ctx_html = (f'<div class="hm"><b>{n_matchs} matchs analysés</b></div>'
                    f'<div class="hs">{_ml}</div>')
    else:
        _sp = [p.strip() for p in re.split(r"[–-]", score)] if score else []
        if len(_sp) == 2 and all(x.isdigit() for x in _sp):  # « ? – ? » (score inconnu) → « vs »
            _score_html = f'<span class="sc">{_sp[0]}</span> - <span class="sc">{_sp[1]}</span>'
        else:
            _score_html = "vs"
        # Recrutement : pas de logo d'équipe (le rapprochement par nom d'adversaire donnait
        # le logo d'un autre club, ex. OL) — seul le logo Paris FC de l'en-tête reste.
        _adv_logo = _team_logo_html(adversaire, size=30) if adversaire and not mi.get("sans_logos") else ""
        _sub = " · ".join(p for p in [f"J{journee}" if journee else "", competition] if p)
        ctx_html = (f'<div class="hm" style="display:flex;align-items:center;gap:8px;justify-content:flex-end;">'
                    f'<span>{_esc(mi.get("equipe") or "Paris FC")} {_score_html} {adversaire or "Adversaire"}'
                    f'{" · " + date_long if date_long else ""}</span>{_adv_logo}</div>'
                    + (f'<div class="hs">{_sub}</div>' if _sub else ""))

    # ── Cartes STATISTIQUES ───────────────────────────────────────────────────
    gen = ""
    if True:
        gen += row("Temps de jeu", f"{tps_txt}'" if tps is not None else "—")
        if n_matchs > 1 or _tps_compo:
            gen += f'<div class="note">{tps_sub}</div>'
    if _show("Buts", "Passes décisives"):
        gen += row("Buts / Passes décisives", f"{t_but} / {assists}")
    if "Ballons joués" in _msel:
        gen += row("Ballons joués", ballons)
    if "Ballons perdus" in _msel:
        gen += row("Ballons perdus", pertes)

    passes = ""
    if "Passes" in _msel:
        passes += row("Total", p_tot, _pct_txt(p_ok, p_tot))
    if "Passes par direction" in _msel:
        passes += row("Vers l'avant" + (f'<span class="rs">dont {pb["diago"]} diag.</span>' if pb["diago"] else ""),
                      pb["avant"][0], _pct_txt(pb["avant"][1], pb["avant"][0]))
        passes += row("Vers les côtés", pb["cotes"][0], _pct_txt(pb["cotes"][1], pb["cotes"][0]))
        passes += row("Vers l'arrière", pb["arriere"][0], _pct_txt(pb["arriere"][1], pb["arriere"][0]))
    if "Passes dernier tiers" in _msel:
        passes += row("Vers le dernier tiers", pb["dernier_tiers"][0],
                      _pct_txt(pb["dernier_tiers"][1], pb["dernier_tiers"][0]))

    off = ""
    if "Dribbles" in _msel:
        off += row("Dribbles tentés", d_tot, _pct_txt(d_ok, d_tot))
    if "Tirs" in _msel:
        off += row("Tirs (cadrés)", f"{t_tot} ({t_cad})")

    def _cell(lbl, val, extra=""):
        return f'<div class="cell"><div class="cl">{lbl}</div><div class="cv">{val}{extra}</div></div>'

    dfn = ""
    _cells = []
    if "Interceptions" in _msel:
        _cells.append(_cell("Interceptions", interc))
    if _show("Duels au sol", "Duels aériens"):
        _cells.append(_cell("Duels joués", du_tot))
        _cells.append(_cell("Duels gagnés", du_ok, _pct_txt(du_ok, du_tot)))
    if "Duels au sol" in _msel:
        _cells.append(_cell("Duels au sol gagnés", f"{sol_ok}/{sol_tot}", _pct_txt(sol_ok, sol_tot)))
    if "Duels aériens" in _msel:
        _cells.append(_cell("Duels aériens gagnés", f"{aer_ok}/{aer_tot}", _pct_txt(aer_ok, aer_tot)))
    if _cells:
        dfn = f'<div class="cells">{"".join(_cells)}</div>'

    ath = ""
    if "Distance totale" in _msel:
        ath += row("Distance", _fmt_int(_gf("distance_m"), " m"))
    if "Distance par plage de vitesse" in _msel:
        for lbl, key in [("0-7 km/h", "d_0_7"), ("7-13 km/h", "d_7_13"), ("13-19 km/h", "d_13_19_m"),
                         ("19-23 km/h", "d_19_23_m"), ("Sprint <span class='rs'>&gt;23 km/h</span>", "d_23p_m")]:
            ath += row(lbl, _fmt_int(_gf(key), " m"))
    if "Accélérations" in _msel:
        ath += row("Accélérations <span class='rs'>&gt;2 m/s²</span>", _fmt_int(_gf("acc2")),
                   f'<span class="pc">(&gt;3 : {_fmt_int(_gf("acc3"))})</span>')
    if "Décélérations" in _msel:
        ath += row("Décélérations <span class='rs'>&gt;2 m/s²</span>", _fmt_int(_gf("dec2")),
                   f'<span class="pc">(&gt;3 : {_fmt_int(_gf("dec3"))})</span>')
    if ath and _gps is None:
        ath += '<div class="note">Aucune donnée GPS rattachée.</div>'

    col1 = card("Général", gen) + card("Passes <span class='ctl'>(% réussite)</span>", passes) + card("Offensif", off)
    col2 = card("Données athlétiques", ath) + card("Défensif", dfn)

    # ── Cartes GRAPH ──────────────────────────────────────────────────────────
    heat_card = ""
    if "Heatmap des touches" in _msel:
        _hm = ""
        try:
            _hm = build_touch_heatmap_b64(locs) if locs else ""
        except Exception:
            _hm = ""
        heat_card = (
            f'<div class="gcard g-heat"><div class="gt"><b>Heatmap</b> · avec ballon</div>'
            + (f'<div class="panel"><img src="{_hm}"/></div>'
               if _hm else '<div class="gn">Aucune localisation disponible.</div>')
            + '</div>'
        )

    initials = "".join(w[0].upper() for w in player_label.split()[:2]) if player_label else "??"
    photo = (f'<img src="{photo_b64}" class="photo"/>' if photo_b64 else
             f'<div class="photo ph">{initials}</div>')
    prof = (row("Date de naissance", ddn or "—", f'<span class="pc">({age_txt})</span>' if age_txt else "")
            + row("Pied fort", pied or "—") + row("Poste 1", poste1 or "—") + row("Poste 2", poste2 or "—"))
    prof_card = card("Profil", prof, "prof")

    spider_card, forces_cards = "", ""
    _ks = kpi_scores or {}
    if "Araignée tactique" in _msel:
        _sp_b64 = ""
        try:
            _sp_b64 = build_kpi_spider_b64(_ks) if _ks else ""
        except Exception:
            _sp_b64 = ""
        _n_k = int(_ks.get("_n", 1) or 1) if _ks else 0
        spider_card = (
            f'<div class="gcard g-spider"><div class="gt"><b>Indicateurs tactiques</b> · /100</div>'
            + (f'<div class="panel"><img src="{_sp_b64}"/></div>'
               f'<div class="gn">{_esc(mi.get("radar_note") or "Percentiles intra-match")}{f", moyenne de {_n_k} matchs" if _n_k > 1 else ""}{" · Bepro" if _ks.get("_source") == "Bepro" else ""}</div>'
               if _sp_b64 else '<div class="gn">Scores KPI non disponibles pour ce match.</div>')
            + '</div>'
        )
        # « Top 3 points forts / Top 2 axes de progression » retirés à la demande du staff
        # (07/10/2026 : un classement relatif faisait ressortir un 46 comme point fort).
        _kv = []
        if len(_kv) >= 4:
            _top = "".join(f'<div class="tr"><span class="tn">{i + 1}</span><span>{k}</span><b>{int(round(v))}</b></div>'
                           for i, (k, v) in enumerate(_kv[:3]))
            _low = "".join(f'<div class="tr"><span class="tn">{i + 1}</span><span>{k}</span><b>{int(round(v))}</b></div>'
                           for i, (k, v) in enumerate(reversed(_kv[-2:])))
            forces_cards = card("Top 3 points forts", _top) + card("Top 2 axes de progression", _low)

    _footer_lbl = " · ".join(x for x in [mi.get("label", "") or "", f"Données techniques : {_src_tech}"] if x)

    return f"""<!DOCTYPE html>
<html lang="fr"><head>
<meta charset="UTF-8"/>
<link href="https://fonts.googleapis.com/css2?family=Unbounded:wght@500;700;800&family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet"/>
<style>
*{{margin:0;padding:0;box-sizing:border-box;}}
body{{background:#020B1F;-webkit-print-color-adjust:exact;print-color-adjust:exact;display:flex;justify-content:center;padding:6px;}}
.page{{width:297mm;height:210mm;overflow:hidden;display:flex;flex-direction:column;font-family:Inter,sans-serif;color:#E6EEF8;
  background:
    {_bg_css}
    #0A2453;}}
.hdr{{display:flex;align-items:center;gap:14px;padding:12px 22px;background:#061A40;border-bottom:2px solid #1FA8E0;flex-shrink:0;}}
.hdr .sep{{width:1px;height:30px;background:rgba(255,255,255,.25);}}
.name{{font-family:Unbounded,sans-serif;font-size:23px;font-weight:800;color:#FFF;letter-spacing:.2px;white-space:nowrap;}}
.pill{{font-size:11px;font-weight:700;padding:4px 12px;border-radius:999px;background:#1FA8E0;color:#061A40;white-space:nowrap;}}
.pill-o{{background:transparent;color:#9FD8F2;border:1.5px solid #1FA8E0;}}
.hctx{{margin-left:auto;text-align:right;}}
.hm{{font-size:13.5px;color:#FFF;font-weight:500;}}
.hs{{font-size:10.5px;color:#9FB8D8;margin-top:2px;}}
.sc{{color:#E5322D;font-weight:800;}}
.body{{display:grid;grid-template-columns:41% 1fr;flex:1;min-height:0;}}
.left{{background:rgba(4,18,50,.15);padding:12px 14px 12px 22px;border-right:2px solid rgba(31,168,224,.35);display:flex;flex-direction:column;min-height:0;}}
.right{{padding:12px 22px 12px 18px;display:flex;flex-direction:column;min-height:0;}}
.sect{{font-size:12px;font-weight:700;letter-spacing:2.2px;color:#1FA8E0;margin-bottom:9px;}}
.cols{{display:grid;grid-template-columns:1fr 1fr;gap:10px;flex:1;min-height:0;}}
.col{{display:flex;flex-direction:column;gap:10px;min-height:0;}}
.card{{background:rgba(16,46,100,.42);border:1px solid rgba(255,255,255,.16);border-radius:12px;padding:10px 12px;display:flex;flex-direction:column;}}
.col>.card{{flex-basis:0;}}
.rows{{flex:1;display:flex;flex-direction:column;justify-content:space-around;}}
.ct{{font-size:10.5px;font-weight:700;letter-spacing:1.4px;text-transform:uppercase;color:#1FA8E0;margin-bottom:5px;}}
.ctl{{text-transform:none;letter-spacing:.3px;color:#9FD8F2;font-weight:500;}}
.r{{display:flex;justify-content:space-between;align-items:baseline;gap:8px;padding:5px 0;border-bottom:1px solid rgba(255,255,255,.10);}}
.r:last-child{{border-bottom:none;}}
.rl{{font-size:12.5px;color:#E6EEF8;}}
.rs{{font-size:9.5px;color:#8FA9CC;margin-left:4px;}}
.rv{{font-family:Unbounded,sans-serif;font-size:15.5px;font-weight:700;color:#FFF;white-space:nowrap;}}
.prof{{overflow:hidden;}} .prof .rv{{font-size:13px;white-space:normal;text-align:right;line-height:1.25;max-width:68%;}} .prof .pc{{white-space:nowrap;display:block;}}
.pc{{font-family:Inter,sans-serif;font-size:11px;font-weight:500;color:#9FD8F2;margin-left:4px;}}
.note{{font-size:9.5px;color:#8FA9CC;margin-top:3px;}}
.cells{{display:grid;grid-template-columns:1fr 1fr;gap:8px 10px;}}
.cl{{font-size:10.5px;color:#E6EEF8;line-height:1.25;min-height:26px;}}
.cv{{font-family:Unbounded,sans-serif;font-size:15px;font-weight:700;color:#FFF;margin-top:2px;}}
.graph{{display:grid;grid-template-columns:minmax(0,.72fr) minmax(0,1.08fr) minmax(0,1fr);grid-template-rows:minmax(0,.9fr) minmax(0,1.1fr);gap:12px;flex:1;min-height:0;}}
.gcol{{display:flex;flex-direction:column;gap:10px;min-height:0;}}
.gcard{{background:rgba(12,40,92,.48);border:1px solid rgba(255,255,255,.16);border-top:3px solid #1FA8E0;border-radius:12px;padding:10px 12px;display:flex;flex-direction:column;min-height:0;}}
.g-heat{{flex:1;}}
.g-heat .panel img{{position:static!important;width:100%!important;height:auto!important;}}
.g-heat .panel{{background:#FFF;padding:4px;}}
.g-heat .panel img{{position:absolute;top:0;left:0;width:100%;height:100%;object-fit:contain;border-radius:4px;}}
.gcol>.card{{flex-basis:0;}}
.g-spider{{flex:1;}} .g-spider .panel{{margin:auto 0;}}
.gt{{font-size:12.5px;color:#FFF;margin-bottom:8px;}}
.gt b{{font-weight:700;}}
.panel{{background:#FFF;border-radius:4px;padding:6px;}}
.panel img{{width:100%;display:block;}}
.gn{{font-size:9.5px;color:#8FA9CC;margin-top:5px;}}
.pcard{{background:linear-gradient(180deg,#F2F5FA,#C9D6E8);border-radius:12px;overflow:hidden;border:1px solid rgba(255,255,255,.2);min-height:0;}}
.photo{{width:100%;height:100%;object-fit:cover;object-position:top center;display:block;}}
.ph{{display:flex;align-items:center;justify-content:center;font-family:Unbounded,sans-serif;font-size:44px;font-weight:800;color:#6C84A8;}}
.tr{{display:grid;grid-template-columns:18px 1fr auto;align-items:center;padding:4px 0;font-size:11.5px;}}
.tn{{font-family:Unbounded,sans-serif;font-weight:800;color:#1FA8E0;}}
.tr b{{font-family:Unbounded,sans-serif;font-size:13px;}}
.ftr{{height:20px;display:flex;align-items:center;justify-content:space-between;padding:0 22px;background:#061A40;flex-shrink:0;
  font-size:9px;letter-spacing:.8px;text-transform:uppercase;color:#6E88AE;}}
@media print{{body{{background:#0A2453!important;padding:0;}} .page{{page-break-inside:avoid;}} @page{{size:A4 landscape;margin:0;}}}}
</style></head>
<body><div class="page">

<div class="hdr">
  <img src="{PFC_LOGO}" alt="PFC" style="width:40px;height:40px;object-fit:contain;" onerror="this.style.display='none'"/>
  <div class="sep"></div>
  <div class="name">{player_label}</div>
  {pills}
  <div class="hctx">{ctx_html}</div>
</div>

<div class="body">
  <div class="left">
    <div class="sect">STATISTIQUES</div>
    <div class="cols">
      <div class="col">{col1}</div>
      <div class="col">{col2}</div>
    </div>
  </div>
  <div class="right">
    <div class="graph">
      <div class="pcard" style="grid-column:1;grid-row:1;">{photo}</div>
      <div class="gcol" style="grid-column:2 / span 2;grid-row:1;">{prof_card}</div>
      <div style="grid-column:1 / span 2;grid-row:2;display:flex;min-height:0;">{heat_card}</div>
      <div class="gcol" style="grid-column:3;grid-row:2;">{forces_cards}{spider_card}</div>
    </div>
  </div>
</div>

<div class="ftr">
  <span>Paris Football Club · Rapport individuel de match</span>
  <span style="overflow:hidden;white-space:nowrap;text-overflow:ellipsis;max-width:150mm;">{_footer_lbl}</span>
  <span style="color:#1FA8E0;font-weight:700;">Confidentiel</span>
</div>
</div>
<script>
(function(){{
  // Écran : ajuste la page paysage à la largeur de l'iframe Streamlit (pas d'effet à l'impression)
  function fit(){{var w=window.innerWidth||1135;var z=Math.min(1,(w-12)/1123);document.body.style.zoom=z;}}
  if(!window.matchMedia||!window.matchMedia('print').matches){{fit();window.addEventListener('resize',fit);}}
  window.addEventListener('beforeprint',function(){{document.body.style.zoom=1;}});
}})();
</script>
</body></html>"""


# Clés numériques d'un résumé GPS match (get_gps_match_summary_for_player) —
# toutes sommées à l'agrégation multi-match, sauf vmax_kmh (pic, donc max).
_GPS_MATCH_SUMMARY_MAX_KEYS = {"vmax_kmh"}


def _aggregate_match_reports(selected_rows: list, player: str, gps_match_df) -> tuple:
    """Prépare les inputs d'un rapport combiné sur un ou plusieurs matchs
    (mêmes lignes que celles construites dans la section Rapport de match,
    un dict par match sélectionné avec au moins 'tac_obj'/'date'/'adversaire'/'journee').
    Retourne (df_tactic_concat, gps_summary_agg, match_info).
    Sur un seul match sélectionné : comportement strictement identique à avant
    (contexte du match tel quel, pas de logique de compilation)."""
    _dfs = [r["tac_obj"].get("df") for r in selected_rows if r.get("tac_obj", {}).get("df") is not None]
    df_tactic_concat = pd.concat(_dfs, ignore_index=True) if _dfs else pd.DataFrame()

    _gps_summaries = []
    for r in selected_rows:
        _gs = get_gps_match_summary_for_player(
            gps_match_df, player,
            match_date=pd.to_datetime(r.get("date"), errors="coerce"),
            match_label=r.get("gps_label") or r.get("display", ""),
        )
        if _gs:
            _gps_summaries.append(_gs)

    gps_summary_agg = None
    if _gps_summaries:
        gps_summary_agg = {}
        _all_keys = set().union(*[g.keys() for g in _gps_summaries])
        for k in _all_keys:
            _vals = [g[k] for g in _gps_summaries if k in g and pd.notna(g[k])]
            if not _vals:
                continue
            gps_summary_agg[k] = max(_vals) if k in _GPS_MATCH_SUMMARY_MAX_KEYS else sum(_vals)
        gps_summary_agg["_n_matchs_gps"] = len(_gps_summaries)

    if len(selected_rows) == 1:
        _r = selected_rows[0]
        _ctx = _get_match_context(_r["tac_obj"].get("df"))
        match_info = {
            "adversaire": _r.get("adversaire") or _ctx.get("adversaire", ""),
            "journee": _r.get("journee") or _ctx.get("journee", ""),
            "saison": _r.get("saison", ""),
            # Score saisi (matchs Bepro sans Sportscode), sinon buts tagués dans Sportscode
            "score": (_r["tac_obj"].get("score") or "").replace("-", " – ")
                     or f"{_ctx.get('score_pfc', '?')} – {_ctx.get('score_adv', '?')}",
            "lieu": _ctx.get("lieu", ""),
            "competition": _ctx.get("competition", ""),
            "date": _r.get("date"),
            "label": _r.get("display", ""),
            "n_matchs": 1,
        }
    else:
        _parts, _lines = [], []
        for r in selected_rows:
            _j = r.get("journee", "")
            _adv = r.get("adversaire", "")
            _d = pd.to_datetime(r.get("date"), errors="coerce")
            _d_str = _d.strftime("%d/%m") if pd.notna(_d) else ""
            _parts.append(" ".join(p for p in [f"J{_j}" if _j else "", _adv, _d_str] if p))
            _sc = ""
            try:
                _c = _get_match_context(r["tac_obj"].get("df"))
                if _c.get("score_pfc") not in (None, "?"):
                    _sc = f"{_c.get('score_pfc')}–{_c.get('score_adv')}"
            except Exception:
                pass
            _lines.append(" ".join(p for p in [f"J{_j}" if _j else "", _adv, _sc] if p))
        match_info = {
            "adversaire": f"{len(selected_rows)} matchs",
            "journee": "", "score": "", "lieu": "",
            "competition": "Compilation",
            "date": None,
            "label": " | ".join(_parts),
            "n_matchs": len(selected_rows),
            "match_lines": _lines,
        }

    return df_tactic_concat, gps_summary_agg, match_info


def _render_gps_match_tab(gps_match: "pd.DataFrame", player_name: str, permissions: dict, user_profile: str, tactical_files: list = None):
    """Affiche l'onglet GPS Match dans la page Données Physiques."""

    if gps_match is None or (hasattr(gps_match, "empty") and gps_match.empty):
        st.info("Aucun fichier GPS match détecté.")
        st.markdown(
            "<div style='background:#0E2B5E;border:1px solid rgba(0,163,224,0.2);border-radius:4px;padding:16px;'>"
            "<div style='font-family:Oswald,sans-serif;font-size:13px;color:#9FB8D8;text-transform:uppercase;letter-spacing:.1em;margin-bottom:8px;'>Comment ajouter des matchs ?</div>"
            "<div style='font-family:Inter,sans-serif;font-size:13px;color:#C8D8E8;line-height:1.7;'>"
            "Placez vos fichiers CSV GPS match dans le dossier Drive GPS.<br>"
            "Format attendu : <code style='color:#1FA8E0;'>U19_2_J02_Paris_FC_-_OL_Lyonnes_25_01_26.csv</code>"
            "</div></div>",
            unsafe_allow_html=True,
        )
        return

    all_players_m = liste_effectif(gps_match["Player"].dropna().astype(str).unique().tolist()) if "Player" in gps_match.columns else []
    is_admin = check_permission(user_profile, "all", permissions) or check_permission(user_profile, "update_data", permissions)

    # ── Sélection joueuse ──────────────────────────────────────────
    if player_name and any(nettoyer_nom_joueuse(player_name) == nettoyer_nom_joueuse(p) for p in all_players_m):
        selected_player = player_name
        st.caption(f"Joueuse : **{selected_player}**")
    elif player_name:
        # Profil joueuse sans données GPS match : ne pas proposer les autres joueuses
        st.info("Aucune donnée GPS match trouvée pour ton profil.")
        return
    else:
        selected_player = st.selectbox("Joueuse", ["Toutes"] + all_players_m, key="gps_match_player_sel")

    dm = gps_match[gps_match["Player"].astype(str).apply(nettoyer_nom_joueuse) == nettoyer_nom_joueuse(selected_player)].copy() \
        if selected_player and selected_player != "Toutes" else gps_match.copy()

    if dm.empty:
        st.info("Aucune donnée match pour cette joueuse.")
        return

    if "DATE" in dm.columns:
        dm = dm.sort_values("DATE")
    labels = dm["__match_label"].fillna("?").astype(str).tolist() if "__match_label" in dm.columns else [str(i) for i in range(len(dm))]

    # ── Métriques clés ─────────────────────────────────────────────
    nb_matchs   = dm["__match_label"].nunique() if "__match_label" in dm.columns else len(dm)
    dist_moy    = dm["Distance (m)"].mean() if "Distance (m)" in dm.columns else None
    vmax_max    = dm["Vitesse max (km/h)"].max() if "Vitesse max (km/h)" in dm.columns else None
    sprints_moy = dm["Sprints_23"].mean() if "Sprints_23" in dm.columns else None
    temps_moy   = dm["Durée_min"].mean() if "Durée_min" in dm.columns else None

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Matchs", f"{nb_matchs}")
    c2.metric("Distance moy.", f"{dist_moy/1000:.2f} km" if dist_moy else "—")
    c3.metric("Vitesse max", f"{vmax_max:.1f} km/h" if vmax_max else "—")
    c4.metric("Sprints moy. (>23)", f"{sprints_moy:.1f}" if sprints_moy else "—")
    c5.metric("Temps moy.", f"{temps_moy:.0f} min" if temps_moy else "—")

    st.divider()

    def _col(key): return dm[key].fillna(0).tolist() if key in dm.columns else [0]*len(labels)

    # ── Distance par match ─────────────────────────────────────────
    col_l, col_r = st.columns(2)
    with col_l:
      with MPL_LOCK:
        st.markdown("#### 📏 Distance par match")

        dist_vals  = _col("Distance (m)")
        hid13_vals = _col("Distance HID (>13 km/h)")
        hid19_vals = _col("Distance HID (>19 km/h)")

        fig, ax1 = plt.subplots(figsize=(9, 3.8), dpi=90)
        fig.patch.set_facecolor("#061A40")
        ax1.set_facecolor("#061A40")

        x = list(range(len(labels)))
        w_tot  = 0.55   # barre Distance totale (large, en fond)
        w_hid  = 0.22   # barres HID (fines, groupées à droite)

        # Distance totale — axe gauche
        ax1.bar(x, dist_vals, w_tot, label="Distance totale", color="#1E3A5F",
                edgecolor="#061A40", linewidth=0.5, zorder=2)

        # Axe droit pour HID
        ax2 = ax1.twinx()
        ax2.bar([xi + w_hid*0.6 for xi in x], hid13_vals, w_hid,
                label="HID >13", color="#4db8e8", edgecolor="#061A40", linewidth=0.5, zorder=3)
        ax2.bar([xi + w_hid*0.6 + w_hid for xi in x], hid19_vals, w_hid,
                label="HID >19", color="#1FA8E0", edgecolor="#061A40", linewidth=0.5, zorder=3)

        # Ligne % HID>13 sur axe gauche (en %)
        ax3 = ax1.twinx()
        ax3.spines["right"].set_position(("axes", 1.08))
        pct_hid = [h/d*100 if d and d > 0 else 0 for h, d in zip(hid13_vals, dist_vals)]
        ax3.plot(x, pct_hid, "o--", color="#FFD700", linewidth=1.5, markersize=4,
                 label="% HID >13", zorder=4, alpha=0.85)
        ax3.set_ylabel("% HID >13", color="#FFD700", fontsize=8)
        ax3.tick_params(axis="y", colors="#FFD700", labelsize=8)
        ax3.spines["right"].set_color("#FFD700")
        ax3.set_ylim(0, max(max(pct_hid)*1.5, 30) if pct_hid else 30)

        # Styling axes
        for spine in ["bottom","left","top"]:
            ax1.spines[spine].set_color("#2A4A7A")
        ax1.spines["right"].set_visible(False)
        ax1.spines["top"].set_visible(False)
        ax2.spines["right"].set_color("#2A4A7A")
        ax2.spines["top"].set_visible(False)
        ax2.spines["left"].set_visible(False)
        ax2.spines["bottom"].set_visible(False)

        ax1.set_xticks(x)
        ax1.set_xticklabels(labels, rotation=30, ha="right", fontsize=9, color="#C8D8E8")
        ax1.set_ylabel("Distance totale (m)", color="#9FB8D8", fontsize=9)
        ax2.set_ylabel("Distance HID (m)", color="#4db8e8", fontsize=9)
        ax1.tick_params(colors="#9FB8D8", labelsize=9)
        ax2.tick_params(axis="y", colors="#4db8e8", labelsize=9)
        ax1.yaxis.grid(True, color="#2A4A7A", linewidth=0.5, alpha=0.7)
        ax1.set_axisbelow(True)

        # Légende combinée
        h1, l1 = ax1.get_legend_handles_labels()
        h2, l2 = ax2.get_legend_handles_labels()
        h3, l3 = ax3.get_legend_handles_labels()
        ax1.legend(h1+h2+h3, l1+l2+l3, fontsize=7, facecolor="#0E2B5E",
                   edgecolor="#2A4A7A", labelcolor="#C8D8E8", loc="upper left")

        fig.subplots_adjust(bottom=0.28, top=0.95, left=0.10, right=0.86)
        st.pyplot(fig, width="stretch")
        plt.close(fig)

    # ── Sprints & vitesse max ──────────────────────────────────────
    with col_r:
      with MPL_LOCK:
        st.markdown("#### ⚡ Sprints & Vitesse max")
        fig2, ax2 = plt.subplots(figsize=(9, 3.5))
        fig2.patch.set_facecolor("#061A40")
        ax2.set_facecolor("#061A40")
        fig2.set_dpi(90)
        x = list(range(len(labels)))
        w = 0.35
        if "Sprints_23" in dm.columns:
            ax2.bar([xi - w/2 for xi in x], _col("Sprints_23"), w, label="Sprints >23", color="#1FA8E0", edgecolor="#061A40")
        if "Sprints_25" in dm.columns:
            ax2.bar([xi + w/2 for xi in x], _col("Sprints_25"), w, label="Sprints >25", color="#FFFFFF", edgecolor="#061A40")
        ax2b = ax2.twinx()
        if "Vitesse max (km/h)" in dm.columns:
            vmax_vals = dm["Vitesse max (km/h)"].fillna(0).tolist()
            ax2b.plot(x, vmax_vals, "o--", color="#FFD700", linewidth=2, markersize=6, label="Vmax")
            for xi, v in zip(x, vmax_vals):
                ax2b.annotate(f"{v:.1f}", (xi, v), textcoords="offset points", xytext=(0,7),
                              ha="center", fontsize=8, color="#FFD700")
            ax2b.set_ylabel("km/h", color="#FFD700", fontsize=9)
            ax2b.tick_params(colors="#9FB8D8")
            ax2b.spines["right"].set_color("#2A4A7A")
        for spine in ["bottom","left","top","right"]:
            ax2.spines[spine].set_color("#2A4A7A")
        ax2.spines["top"].set_visible(False)
        ax2.set_xticks(x); ax2.set_xticklabels(labels, rotation=30, ha="right", fontsize=9, color="#C8D8E8")
        ax2.set_ylabel("Nb sprints", color="#9FB8D8", fontsize=9)
        ax2.tick_params(colors="#9FB8D8")
        ax2.yaxis.grid(True, color="#2A4A7A", linewidth=0.5, alpha=0.7)
        ax2.set_axisbelow(True)
        lines1, labs1 = ax2.get_legend_handles_labels()
        lines2, labs2 = ax2b.get_legend_handles_labels()
        ax2.legend(lines1+lines2, labs1+labs2, fontsize=8, facecolor="#0E2B5E", edgecolor="#2A4A7A", labelcolor="#C8D8E8")
        fig2.subplots_adjust(bottom=0.28, top=0.95, left=0.08, right=0.93)
        st.pyplot(fig2, width="stretch")
        plt.close(fig2)

    # ── Plages de vitesse (stacked) ────────────────────────────────
    st.markdown("#### 🏃 Répartition des plages de vitesse")
    speed_data = [
        ("V_0_7",   "0-7 km/h",    "#2A4A7A"),
        ("V_7_13",  "7-13 km/h",   "#1E3A5F"),
        ("V_13_15", "13-15 km/h",  "#2A5A8F"),
        ("V_15_19", "15-19 km/h",  "#3A80C0"),
        ("V_19_23", "19-23 km/h",  "#50A0D8"),
        ("V_23_25", "23-25 km/h",  "#1FA8E0"),
        ("V_sup25", ">25 km/h",    "#FFFFFF"),
    ]
    avail_speed = [(k,l,c) for k,l,c in speed_data if k in dm.columns]
    if avail_speed:
      with MPL_LOCK:
        fig3 = _make_match_bar_chart(labels,
            [(_col(k), l, c) for k,l,c in avail_speed],
            "Distance (m)", "m", figsize=(12, 3.5), stacked=True)
        st.pyplot(fig3, width="stretch")
        plt.close(fig3)

    # ── Accélérations / Décélérations ─────────────────────────────
    st.markdown("#### 🔀 Accélérations & Décélérations")
    ad_data = [
        ("Acc_2", "Acc >2 m/s²", "#1A6090"),
        ("Acc_3", "Acc >3 m/s²", "#1FA8E0"),
        ("Acc_4", "Acc >4 m/s²", "#80D4F0"),
        ("Dec_2", "Déc >2 m/s²", "#902020"),
        ("Dec_3", "Déc >3 m/s²", "#D04040"),
        ("Dec_4", "Déc >4 m/s²", "#F08080"),
    ]
    avail_ad = [(k,l,c) for k,l,c in ad_data if k in dm.columns]
    if avail_ad:
      with MPL_LOCK:
        fig4 = _make_match_bar_chart(labels,
            [(_col(k), l, c) for k,l,c in avail_ad],
            "Nombre", "nb", figsize=(12, 3.5))
        st.pyplot(fig4, width="stretch")
        plt.close(fig4)

    # ── Tableau détaillé ──────────────────────────────────────────
    with st.expander("📋 Tableau détaillé", expanded=False):
        show_cols_m = [c for c in [
            "__match_label","__journee","__adversaire","DATE","Player","Durée_min",
            "Distance (m)","Distance HID (>13 km/h)","Distance HID (>19 km/h)",
            "V_0_7","V_7_13","V_13_15","V_15_19","V_19_23","V_23_25","V_sup25",
            "Sprints_23","Sprints_25","Vitesse max (km/h)","Acc_max",
            "Acc_2","Acc_3","Dec_2","Dec_3","#accel/decel",
        ] if c in dm.columns]
        rename_display = {
            "__match_label":"Match","__journee":"J.","__adversaire":"Adversaire",
            "Durée_min":"Tps(min)","V_0_7":"0-7km/h","V_7_13":"7-13km/h",
            "V_13_15":"13-15km/h","V_15_19":"15-19km/h","V_19_23":"19-23km/h",
            "V_23_25":"23-25km/h","V_sup25":">25km/h","Sprints_23":"Spr.23",
            "Sprints_25":"Spr.25","Acc_max":"Acc.max","Acc_2":"Acc>2",
            "Acc_3":"Acc>3","Dec_2":"Déc>2","Dec_3":"Déc>3",
        }
        disp = dm[show_cols_m].rename(columns=rename_display)
        if "DATE" in disp.columns:
            disp = disp.sort_values("DATE", ascending=False)
        st.dataframe(disp, width="stretch")

    # ── Section Technico-Tactique ──────────────────────────────────
    if tactical_files:
        st.divider()
        st.markdown("#### 🎯 Rapport Technico-Tactique")

        # Construire la liste des matchs depuis les fichiers tactiques (source primaire)
        # enrichie par les infos GPS quand disponibles
        match_rows = []
        gps_match_df_ref = st.session_state.get("gps_match_df", pd.DataFrame())
        _saison_sel = st.session_state.get("selected_saison", "Toutes les saisons")
        tactical_files_filtered = filter_tactical_by_saison(tactical_files, _saison_sel)

        for tac in tactical_files_filtered:
            tac_date        = tac.get("date")
            tac_adv         = tac.get("adversaire", "")
            tac_jrnee       = tac.get("journee", "")
            tac_label       = tac.get("filename", tac.get("label", ""))
            # competition et saison déjà enrichis dans load_tactical_files

            # Enrichir avec GPS si dispo
            gps_label = ""
            if not gps_match_df_ref.empty and "__match_label" in gps_match_df_ref.columns:
                # Chercher un match GPS proche en date ou adversaire
                for _, gps_row_r in gps_match_df_ref.drop_duplicates(subset=["__match_label"]).iterrows():
                    _gl = str(gps_row_r.get("__match_label", ""))
                    _gd = gps_row_r.get("DATE")
                    _ga = str(gps_row_r.get("__adversaire", ""))
                    date_match = (tac_date is not None and pd.notna(_gd) and
                                  abs((pd.Timestamp(tac_date) - pd.Timestamp(_gd).normalize()).days) <= 2)
                    adv_match  = (tac_adv and _ga and
                                  normalize_str(tac_adv)[:4] in normalize_str(_ga) or
                                  normalize_str(_ga)[:4] in normalize_str(tac_adv)) if tac_adv and _ga else False
                    if date_match or adv_match:
                        gps_label = _gl
                        if not tac_adv and _ga:
                            tac_adv = _ga
                        if not tac_jrnee and gps_row_r.get("__journee"):
                            tac_jrnee = str(gps_row_r.get("__journee", "")).lstrip("J")
                        break

            # Construire le libellé : "25/26 · U19N · J10 · HAC"
            parts = []
            saison = tac.get("saison", "")
            if saison:
                saison_court = re.sub(r"20(\d{2})/20(\d{2})", r"\1/\2", saison)
                parts.append(saison_court)
            competition = tac.get("competition", "")
            if competition:
                parts.append(competition)
            if tac_jrnee:
                parts.append(f"J{tac_jrnee}")
            if tac_adv:
                parts.append(tac_adv)
            display_label = " · ".join(parts) if parts else tac_label

            match_rows.append({
                "label":         tac_label,
                "display":       display_label,
                "date":          tac_date,
                "adversaire":    tac_adv,
                "journee":       tac_jrnee,
                "gps_label":     gps_label,
                "tac_obj":       tac,
            })

        # Trier : Compétition → Journée (numérique) → Adversaire
        def _sort_key(m):
            comp = (m.get("tac_obj") or {}).get("competition", "") or ""
            jrnee = m.get("journee", "") or ""
            try:    j_num = int(jrnee)
            except: j_num = 999
            adv = m.get("adversaire", "") or ""
            return (comp.lower(), j_num, adv.lower())

        match_rows.sort(key=_sort_key)

        if not match_rows:
            st.info("Aucun fichier tactique trouvé.")
        else:
            display_labels = [m["display"] for m in match_rows]
            sel_display = st.selectbox("Match", display_labels, key="tactical_match_sel")
            sel_row = next((m for m in match_rows if m["display"] == sel_display), match_rows[0])
            sel_match = sel_row["label"]

            # Le fichier tactique est directement dans sel_row["tac_obj"]
            df_tactic = sel_row["tac_obj"].get("df") if sel_row.get("tac_obj") else None

            if df_tactic is None:
                st.info(f"Aucun fichier tactique associé trouvé pour **{sel_match}**.")
                st.caption("Vérifiez que le fichier CSV tactique est bien dans le dossier `data/` avec le format `PFC_VS__...csv`")
            else:
                # Lister les joueuses présentes dans ce fichier tactique
                skip_rows = {"START", "PFC", "HAC", ""}
                tac_players = [
                    r for r in df_tactic["Row"].dropna().unique()
                    if r not in skip_rows
                    and not any(k in str(r) for k in ["Transition", "Carton", "def "])
                ] if "Row" in df_tactic.columns else []

                if not tac_players:
                    st.warning("Aucune joueuse trouvée dans ce fichier tactique.")
                else:
                    # Sélecteur de joueuse — pré-sélectionner si contexte joueuse
                    default_idx = 0
                    if selected_player and selected_player != "Toutes":
                        _pnorm = normalize_str(selected_player)
                        for _i, _p in enumerate(tac_players):
                            if normalize_str(_p) == _pnorm or _pnorm in normalize_str(_p) or normalize_str(_p) in _pnorm:
                                default_idx = _i
                                break
                    sel_tac_player = st.selectbox(
                        "Joueuse", tac_players,
                        index=default_idx,
                        key="tactical_player_sel"
                    )

                    # Générer et afficher le rapport HTML pour la joueuse sélectionnée
                    gps_match_df = st.session_state.get("gps_match_df", pd.DataFrame())
                    gps_summary = get_gps_match_summary_for_player(
                        gps_match_df,
                        sel_tac_player,
                        match_date=pd.to_datetime(sel_row.get("date", None), errors="coerce") if isinstance(sel_row, dict) else None,
                        match_label=sel_row.get("gps_label") or sel_row.get("display", "") or sel_match,
                    )

                    # Score + contexte depuis le fichier tactique (source fiable)
                    _tac_ctx = _get_match_context(df_tactic)
                    _tac_match_info = dict(sel_row)  # copie pour ne pas muter l'original
                    _tac_match_info["score"] = f"{_tac_ctx.get('score_pfc','?')} – {_tac_ctx.get('score_adv','?')}"
                    if not _tac_match_info.get("adversaire"):
                        _tac_match_info["adversaire"] = _tac_ctx.get("adversaire", "")
                    if not _tac_match_info.get("lieu"):
                        _tac_match_info["lieu"] = _tac_ctx.get("lieu", "")
                    if not _tac_match_info.get("journee"):
                        _tac_match_info["journee"] = _tac_ctx.get("journee", "")
                    _tac_match_info["competition"] = _tac_ctx.get("competition", _tac_match_info.get("competition", ""))

                    # Photo joueuse — via concordance passerelle (même logique que l'onglet Passerelles)
                    _tac_photo_b64 = ''
                    try:
                        # Repli si la session n'a pas l'index : il est construit par la sync Drive,
                        # qui tourne en arrière-plan (thread sans contexte → session non écrite).
                        _pi = st.session_state.get('photos_index') or build_photos_index_local()
                        _cc = st.session_state.get('photo_concordance') or get_photo_concordance()
                        # Essayer d'abord avec le nom canonique du fichier tactique
                        _pp = find_photo_for_player(sel_tac_player, concordance=_cc, photos_index=_pi)
                        # Fallback : chercher dans la passerelle_data par correspondance de nom
                        if not _pp:
                            _pass_data = load_passerelle_data()
                            _pnorm = nettoyer_nom_joueuse(sel_tac_player)
                            for _pk, _pv in _pass_data.items():
                                _full = f"{_pv.get('Nom','')} {_pv.get('Prénom','')}".strip()
                                if nettoyer_nom_joueuse(_full) == _pnorm or nettoyer_nom_joueuse(_pk) == _pnorm:
                                    _src = _pv.get("Photo", "")
                                    if _src and os.path.exists(str(_src)):
                                        _pp = str(_src)
                                    break
                        if _pp and os.path.exists(str(_pp)):
                            import base64 as _b64r
                            _pb = load_photo_bytes(str(_pp))
                            if _pb:
                                _tac_photo_b64 = 'data:image/jpeg;base64,' + _b64r.b64encode(_pb).decode()
                    except Exception:
                        pass

                    # KPI joueuse
                    _tac_kpi_row = None
                    try:
                        _kpi_all = st.session_state.get('pfc_kpi_all', pd.DataFrame())
                        if not _kpi_all.empty and 'Player' in _kpi_all.columns:
                            _nm = nettoyer_nom_joueuse(sel_tac_player)
                            _kdf = _kpi_all[_kpi_all['Player'].astype(str).apply(nettoyer_nom_joueuse) == _nm]
                            if not _kdf.empty:
                                _tac_kpi_row = _kdf.iloc[0]
                    except Exception:
                        pass

                    # Radar du match — même logique que l'onglet Radar
                    _tac_radar_b64 = ""
                    try:
                        _kpi_all_r = st.session_state.get('pfc_kpi_all', pd.DataFrame())
                        if not _kpi_all_r.empty and 'Player' in _kpi_all_r.columns:
                            _nm_r = nettoyer_nom_joueuse(sel_tac_player)
                            _kdf_r = _kpi_all_r[_kpi_all_r['Player'].astype(str).apply(nettoyer_nom_joueuse) == _nm_r]
                            if not _kdf_r.empty:
                                _radar_result = create_individual_radar(_kdf_r.iloc[[0]])
                                if _radar_result is not None:
                                  with MPL_LOCK:
                                    _fig_r = _radar_result[0] if isinstance(_radar_result, tuple) else _radar_result
                                    _tac_radar_b64 = fig_to_b64(_fig_r)
                                    import matplotlib.pyplot as _plt_r
                                    _plt_r.close(_fig_r)
                    except Exception:
                        pass

                    html_report = build_tactical_report_html(
                        df_tactic, sel_tac_player,
                        gps_summary=gps_summary,
                        photo_b64=_tac_photo_b64,
                        match_info=_tac_match_info,
                        pfc_kpi_row=_tac_kpi_row,
                        radar_b64=_tac_radar_b64,
                        gps_match_df=gps_match_df,
                        player_info=get_player_demographics(sel_tac_player),
                        kpi_scores=report_kpi_scores(st.session_state.get("pfc_kpi_all"), sel_tac_player, [sel_row], gps_match_df),
                        temps_compo=get_compo_minutes(st.session_state.get("pfc_kpi_all"), sel_tac_player, [sel_row]),
                        bepro_stats=_bepro_ok(get_bepro_stats_for_matches([sel_row], sel_tac_player)),
                    )
                    st.iframe(html_report, height=820)

                # Données brutes en expander (optionnel)
                with st.expander("📋 Données tactiques brutes", expanded=False):
                    show_tac_cols = [c for c in ["Row", "Action", "Poste", "Zone Départ action",
                                                  "Mi-temps", "Start time", "Passe", "Tir", "Dribble",
                                                  "Système de Jeu PFC", "Score", "Lieu"] if c in df_tactic.columns]
                    df_disp = df_tactic[show_tac_cols] if show_tac_cols else df_tactic
                    if selected_player and selected_player != "Toutes":
                        _pnorm = normalize_str(selected_player)
                        _mask  = df_tactic["Row"].dropna().apply(
                            lambda x: normalize_str(str(x)) == _pnorm or _pnorm in normalize_str(str(x)))
                        df_disp = df_tactic[_mask][show_tac_cols] if show_tac_cols else df_tactic[_mask]
                    st.dataframe(df_disp, width="stretch")

    if is_admin and DRIVE_GPS_MATCH_FOLDER_ID:
        st.divider()
        if st.button("🔄 Synchroniser GPS Match depuis Drive", key="sync_gps_match_btn"):
            with st.spinner("Synchronisation…"):
                ok, fail = sync_gps_match_from_drive()
                st.cache_data.clear()
                st.success(f"✅ {ok} fichier(s) OK — {fail} échec(s)")
                st.rerun()



def build_fiche_bilan_html(player_name: str,
                           pfc_kpi_all: pd.DataFrame,
                           gps_match_df: pd.DataFrame,
                           photo_b64: str = None,
                           player_info: dict = None,
                           selected_indicators: set = None,
                           taux_presence: float = None,
                           medical_visits_total: int = 0,
                           medical_prof_counts: tuple = (),
                           medical_zone_counts: tuple = (),
                           health_measures: tuple = (),
                           periode: str = "",
                           objectifs: list = None,
                           objectifs_commentaire: str = "",
                           objectifs_vue: str = "staff") -> str:
    """Fiche bilan périodique HTML d'une joueuse — A4 paysage, charte du rapport de
    match individuel (build_tactical_report_html) :
    - en-tête navy (logo, nom, postes, période)
    - gauche « Statistiques » : technique, offensif, défensif (moyennes sur la période)
    - droite : photo + profil, données athlétiques GPS + objectifs au poste, araignée
      tactique (build_kpi_spider_b64)
    - page « Espace santé » si l'indicateur est coché (visites, zones, mesures).
    - page « Bilan des objectifs » si l'indicateur est coché : début / fin / évolution de chaque
      indicateur suivi sur la période (`objectifs`), auto-évaluation, bilan écrit du staff.
    `periode` : libellé affiché dans l'en-tête (ex. « Toute la saison »)."""
    import math as _mf

    # None = tout afficher (rétrocompatible) ; sinon set des libellés
    # d'indicateurs à inclure (FICHE_BILAN_ALL_INDICATORS).
    _sel = set(FICHE_BILAN_ALL_INDICATORS) if selected_indicators is None else set(selected_indicators)

    def _n(v):
        try:
            r = float(v)
            return None if _mf.isnan(r) else r
        except: return None

    def _pct(num, den):
        n, d = _n(num), _n(den)
        return round(n/d*100, 1) if (n is not None and d and d > 0) else None

    def _fmt(v, dec=0, unit=""):
        if v is None: return "—"
        return f"{v:,.{dec}f}{' '+unit if unit else ''}".replace(",", " ")

    # ── Filtrer les données de la joueuse ──────────────────────────────────
    _pn = nettoyer_nom_joueuse(player_name)

    df_p = pd.DataFrame()
    if pfc_kpi_all is not None and not pfc_kpi_all.empty and "Player" in pfc_kpi_all.columns:
        df_p = pfc_kpi_all[
            pfc_kpi_all["Player"].astype(str).apply(nettoyer_nom_joueuse) == _pn
        ].copy()

    gps_p = pd.DataFrame()
    if gps_match_df is not None and not gps_match_df.empty and "Player" in gps_match_df.columns:
        gps_p = gps_match_df[
            gps_match_df["Player"].astype(str).apply(nettoyer_nom_joueuse) == _pn
        ].copy()

    # ── Agrégation tactique ────────────────────────────────────────────────
    def _mean(col):
        if col in df_p.columns:
            return pd.to_numeric(df_p[col], errors="coerce").mean()
        return None

    def _sum(col):
        if col in df_p.columns:
            return pd.to_numeric(df_p[col], errors="coerce").sum()
        return None

    def _minmax(col):
        if col in df_p.columns:
            s = pd.to_numeric(df_p[col], errors="coerce").dropna()
            return (s.min(), s.mean(), s.max()) if len(s) else (None, None, None)
        return (None, None, None)

    n_matchs = len(df_p)
    tps_moy = _mean("Temps de jeu (en minutes)")

    # KPIs radar
    rigueur    = _n(_mean("Rigueur"))
    recuper    = _n(_mean("Récupération"))
    distribut  = _n(_mean("Distribution"))
    percussion = _n(_mean("Percussion"))
    finition   = _n(_mean("Finition"))
    creativite = _n(_mean("Créativité"))

    # Indicateurs techniques
    passes_ok_pct  = _n(_mean("Passes réussies"))
    dribbles_ok_pct= _n(_mean("Explosivité"))
    tirs_cadres_pct= _n(_mean("Précision"))
    buts_tot       = _n(_sum("Buts")) or 0
    passes_dec     = _n(_sum("__assists")) or 0
    passes_1t      = _n(_sum("__last_third")) or 0

    # Indicateurs défensifs
    d_min, d_moy, d_max = _minmax("Duels défensifs")
    i_min, i_moy, i_max = _minmax("Interceptions")
    duels_ok_pct   = _n(_mean("Force physique"))
    timing_val     = _n(_mean("Timing"))
    fautes_moy     = _n(_mean("Fautes")) if "Fautes" in df_p.columns else None

    # GPS agrégé
    def _gps_mean(col):
        if col in gps_p.columns:
            return pd.to_numeric(gps_p[col], errors="coerce").mean()
        return None
    def _gps_sum(col):
        if col in gps_p.columns:
            return pd.to_numeric(gps_p[col], errors="coerce").sum()
        return None

    dist_moy    = _n(_gps_mean("Distance (m)"))
    hid_moy     = _n(_gps_mean("Distance HID (>13 km/h)"))
    spr_moy     = _n(_gps_mean("Sprints_23"))
    vmax_max    = _n(gps_p["Vitesse max (km/h)"].apply(pd.to_numeric, errors="coerce").max()) if "Vitesse max (km/h)" in gps_p.columns else None
    tps_gps     = _n(_gps_mean("Durée_min"))
    freq_moy    = round(dist_moy / tps_gps, 1) if (dist_moy and tps_gps and tps_gps > 0) else None

    # ── Présentation : charte du rapport de match (v5) — A4 paysage, navy, cartes
    # arrondies, Unbounded/Inter, araignée tactique sur panneau blanc ──────────
    _radar_all_labels = ["Rigueur", "Récupération", "Distribution",
                         "Percussion", "Finition", "Créativité"]
    _radar_all_vals = [rigueur, recuper, distribut, percussion, finition, creativite]
    _spider_scores = {l: v for l, v in zip(_radar_all_labels, _radar_all_vals) if l in _sel and v is not None}
    spider_b64 = ""
    try:
        spider_b64 = build_kpi_spider_b64(_spider_scores) if _spider_scores else ""
    except Exception:
        spider_b64 = ""

    # ── Registre des données personnelles (repli si la fiche Effectif est vide) ──
    _PLAYER_REGISTRY = {
        "AMMAR PARMENTIER": {"ddn": "15/01/2008", "lateralite": "Gauchère",  "poste1": "Défenseure Centrale Gauche", "poste2": "Latérale Gauche"},
        "BARADJI":          {"ddn": "11/06/2010", "lateralite": "Droitière", "poste1": "Attaquante",                 "poste2": "Attaquante Excentrée Droit"},
        "BELKOUCHE":        {"ddn": "31/07/2008", "lateralite": "Gauchère",  "poste1": "Latérale Gauche",            "poste2": "Milieu Offensive Gauche"},
        "BENYOUB":          {"ddn": "20/02/2009", "lateralite": "Droitière", "poste1": "Attaquante Excentrée Gauche","poste2": "Attaquante"},
        "BOUDINE FAERBER":  {"ddn": "07/11/2007", "lateralite": "Droitière", "poste1": "Défenseure Centrale Droit",  "poste2": "Milieu Défensif"},
        "BUISSON":          {"ddn": "18/05/2008", "lateralite": "Droitière", "poste1": "Gardienne de But",           "poste2": ""},
        "CHERIF":           {"ddn": "10/03/2010", "lateralite": "Droitière", "poste1": "Défenseure Centrale Droit",  "poste2": "Latérale Droit"},
        "DESMAREST POUPLET":{"ddn": "09/09/2010", "lateralite": "Droitière", "poste1": "Gardienne de But",           "poste2": ""},
        "DIARRA":           {"ddn": "13/11/2008", "lateralite": "Droitière", "poste1": "Attaquante Excentrée Droit", "poste2": "Attaquante Excentrée Gauche"},
        "DIAWARA":          {"ddn": "12/09/2007", "lateralite": "Gauchère",  "poste1": "Défenseure Centrale Gauche", "poste2": "Latérale Gauche"},
        "DUMANS":           {"ddn": "08/07/2008", "lateralite": "Droitière", "poste1": "Milieu Offensive Droit",     "poste2": "Milieu Offensive Gauche"},
        "EDOBOR":           {"ddn": "13/12/2010", "lateralite": "Droitière", "poste1": "Attaquante Excentrée Droit", "poste2": "Attaquante Excentrée Gauche"},
        "EXILIE LASCARIES": {"ddn": "16/07/2008", "lateralite": "Gauchère",  "poste1": "Attaquante Excentrée Gauche","poste2": "Milieu Offensive Gauche"},
        "GANE BERNARDINO":  {"ddn": "15/09/2010", "lateralite": "Droitière", "poste1": "Milieu Offensive Droit",     "poste2": "Attaquante"},
        "GARBAA":           {"ddn": "13/04/2008", "lateralite": "Droitière", "poste1": "Défenseure Centrale Droit",  "poste2": "Latérale Droit"},
        "KANDEM":           {"ddn": "16/02/2010", "lateralite": "Droitière", "poste1": "Gardienne de But",           "poste2": ""},
        "KAPINGA MUYA":     {"ddn": "31/07/2010", "lateralite": "Droitière", "poste1": "Attaquante Excentrée Droit", "poste2": "Attaquante Excentrée Gauche"},
        "LE FLOCH DOUHI":   {"ddn": "16/02/2010", "lateralite": "Droitière", "poste1": "Milieu Offensive Droit",     "poste2": "Milieu Défensif"},
        "MANE":             {"ddn": "22/04/2010", "lateralite": "Droitière", "poste1": "Défenseure Centrale Droit",  "poste2": "Défenseure Centrale Gauche"},
        "MEGEVAND":         {"ddn": "19/05/2009", "lateralite": "Droitière", "poste1": "Milieu Défensif",            "poste2": "Milieu Offensive Droit"},
        "MINYEMECK":        {"ddn": "21/07/2009", "lateralite": "Droitière", "poste1": "Milieu Défensif",            "poste2": "Milieu Offensive Droit"},
        "MUPFASONI":        {"ddn": "12/06/2010", "lateralite": "Droitière", "poste1": "Attaquante",                 "poste2": "Attaquante Excentrée Droit"},
        "MUSTIERE":         {"ddn": "29/02/2008", "lateralite": "Droitière", "poste1": "Attaquante",                 "poste2": "Attaquante Excentrée Droit"},
        "NIAKHATE":         {"ddn": "07/07/2008", "lateralite": "Droitière", "poste1": "Attaquante",                 "poste2": "Attaquante Excentrée Droit"},
        "PLANCHEZ":         {"ddn": "11/01/2009", "lateralite": "Droitière", "poste1": "Gardienne de But",           "poste2": ""},
        "RENAI":            {"ddn": "26/05/2009", "lateralite": "Gauchère",  "poste1": "Latérale Gauche",            "poste2": "Attaquante Excentrée Gauche"},
        "RUFFIEN":          {"ddn": "22/10/2008", "lateralite": "Droitière", "poste1": "Milieu Offensive Droit",     "poste2": "Attaquante"},
        "SAMOUN":           {"ddn": "08/06/2008", "lateralite": "Gauchère",  "poste1": "Attaquante Excentrée Gauche","poste2": "Attaquante"},
        "SEGUIN":           {"ddn": "30/03/2010", "lateralite": "Droitière", "poste1": "Milieu Défensif",            "poste2": "Défenseure Centrale Droit"},
        "SIDIBE":           {"ddn": "04/01/2008", "lateralite": "Droitière", "poste1": "Latérale Droit",             "poste2": "Attaquante Excentrée Droit"},
        "SINANI":           {"ddn": "08/02/2009", "lateralite": "Droitière", "poste1": "Milieu Offensive Droit",     "poste2": "Milieu Défensif"},
        "TAE":              {"ddn": "23/12/2009", "lateralite": "Droitière", "poste1": "Milieu Défensif",            "poste2": ""},
        "WAPELABWEBE":      {"ddn": "20/05/2009", "lateralite": "Gauchère",  "poste1": "Attaquante",                 "poste2": "Attaquante Excentrée Gauche"},
        "YERRO":            {"ddn": "07/02/2009", "lateralite": "Droitière", "poste1": "Milieu Offensive Droit",     "poste2": "Attaquante Excentrée Droit"},
    }

    def _lookup_player(name: str) -> dict:
        """Cherche les infos par nom de famille (insensible à la casse)."""
        name_up = name.upper().strip()
        for key, data in _PLAYER_REGISTRY.items():
            if key.upper() in name_up or name_up.startswith(key.upper().split()[0]):
                return data
        for key, data in _PLAYER_REGISTRY.items():
            if any(part in name_up for part in key.upper().split()):
                return data
        return {}

    # Fiche Effectif (ddn, pied, postes) en priorité, registre en repli champ par champ
    _reg = _lookup_player(player_name)
    _pi = player_info or {}
    def _champ(*cles):
        for src in (_pi, _reg):
            for c in cles:
                v = str(src.get(c, "") or "").strip()
                if v and v not in ("—", "nan"):
                    return v
        return ""
    ddn = _champ("ddn")
    pied = _champ("pied", "lateralite")
    poste1 = _champ("poste1")
    poste2 = _champ("poste2")
    age_txt = ""
    if ddn:
        _dob = pd.to_datetime(ddn, dayfirst=True, errors="coerce")
        if pd.notna(_dob):
            _t = pd.Timestamp.today()
            age_txt = f"{_t.year - _dob.year - ((_t.month, _t.day) < (_dob.month, _dob.day))} ans"

    # ── Briques HTML (classes du rapport de match) ────────────────────────
    def _num(v, dec=0, unit=""):
        return _fmt(_n(v), dec, unit) if _n(v) is not None else "—"

    def row(lbl, val, extra="", barre=None):
        _b = ""
        if barre is not None:
            _b = f'<div class="bar"><i style="width:{max(0, min(100, barre)):.0f}%"></i></div>'
        _r = f'<div class="r"><div class="rl">{lbl}</div><div class="rv">{val}{extra}</div></div>'
        return f'<div class="rb">{_r}{_b}</div>' if _b else _r

    def row_pct(lbl, v):
        v = _n(v)
        return row(lbl, "—" if v is None else f"{v:.0f}<span class='u'>%</span>", barre=v)

    def row_mm(lbl, mn, my, mx):
        _ex = (f'<span class="pc mm">min {_fmt(_n(mn), 0)} · max {_fmt(_n(mx), 0)}</span>'
               if _n(mx) is not None else "")
        return row(lbl, _num(my, 1), _ex)

    def card(title, body, cls=""):
        if not body:
            return ""
        _k = body.count('class="r"') + body.count('class="obj"')
        return (f'<div class="card {cls}" style="flex-grow:{max(1, _k)};"><div class="ct">{title}</div>'
                f'<div class="rows">{body}</div></div>')

    def _cell(lbl, val, couleur="#FFFFFF"):
        return f'<div class="cell"><div class="cl">{lbl}</div><div class="cv" style="color:{couleur}">{val}</div></div>'

    # ── Cartes STATISTIQUES ───────────────────────────────────────────────
    tech = ""
    if "Passes réussies" in _sel:
        tech += row_pct("Passes réussies", passes_ok_pct)
    if "Passes courtes" in _sel:
        tech += row_pct("Passes courtes réussies", _mean("Technique 2"))
    if "Passes longues" in _sel:
        tech += row_pct("Passes longues réussies", _mean("Technique 3"))
    if "Dribbles réussis" in _sel:
        tech += row_pct("Dribbles réussis", dribbles_ok_pct)
    if "Tirs cadrés" in _sel:
        tech += row_pct("Tirs cadrés", tirs_cadres_pct)

    off = ""
    if "Buts" in _sel or "Passes déc." in _sel:
        off += row("Buts / Passes décisives", f"{int(buts_tot)} / {int(passes_dec)}")
    if "Passe 1/3" in _sel:
        off += row("Passes vers le dernier tiers", int(passes_1t))

    dfn = ""
    if "Duels défensifs / match" in _sel:
        dfn += row_mm("Duels défensifs <span class='rs'>/ match</span>", d_min, d_moy, d_max)
    if "Duels gagnés %" in _sel:
        dfn += row_pct("Duels gagnés", duels_ok_pct)
    if "Timing (sans faute %)" in _sel:
        dfn += row_pct("Timing <span class='rs'>sans faute</span>", timing_val)
    if "Interceptions / match" in _sel:
        dfn += row_mm("Interceptions <span class='rs'>/ match</span>", i_min, i_moy, i_max)
    if "Fautes / match" in _sel and fautes_moy is not None:
        dfn += row("Fautes <span class='rs'>/ match</span>", _num(fautes_moy, 1))

    col1 = card("Technique <span class='ctl'>(% réussite)</span>", tech) + card("Offensif", off)
    col2 = card("Défensif", dfn)

    # ── Profil (en-tête droite, à côté de la photo) ───────────────────────
    prof = (row("Date de naissance", ddn or "—", f'<span class="pc">({age_txt})</span>' if age_txt else "")
            + row("Pied fort", pied or "—") + row("Poste 1", poste1 or "—") + row("Poste 2", poste2 or "—")
            + row("Matchs analysés", n_matchs,
                  f'<span class="pc">(moy. {_fmt(_n(tps_gps or tps_moy), 0)} min)</span>' if _n(tps_gps or tps_moy) else ""))
    if "Taux de présence" in _sel:
        prof += row("Taux de présence", "—" if _n(taux_presence) is None else f"{_n(taux_presence):.0f}<span class='u'>%</span>")
    prof_card = card("Profil", prof, "prof")

    # ── Données athlétiques (moyennes par match) + objectifs au poste ─────
    _ath_cells = []
    if "Endurance (m)" in _sel:
        _ath_cells.append(_cell("Distance <span class='rs'>m</span>", _num(dist_moy), "#5DCAA5"))
    if "Intensité (m)" in _sel:
        _ath_cells.append(_cell("Intensité <span class='rs'>m &gt;13 km/h</span>", _num(hid_moy), "#5DCAA5"))
    if "Sprint (nb)" in _sel:
        _ath_cells.append(_cell("Sprints <span class='rs'>&gt;23 km/h</span>", _num(spr_moy, 1), "#EF9F27"))
    if "Vitesse max (km/h)" in _sel:
        _ath_cells.append(_cell("Vitesse max <span class='rs'>km/h</span>", _num(vmax_max, 1), "#FF6B6B"))
    if "Fréquence (m/min)" in _sel:
        _ath_cells.append(_cell("Fréquence <span class='rs'>m/min</span>", _num(freq_moy, 1), "#9FD8F2"))
    _objectifs = [("Endurance (m)", "Distance", 10000, dist_moy, " m"),
                  ("Intensité (m)", "Intensité", 800, hid_moy, " m"),
                  ("Sprint (nb)", "Sprints", 10, spr_moy, ""),
                  ("Fréquence (m/min)", "Fréquence", 110, freq_moy, " m/min")]
    _obj_html = "".join(
        f'<div class="obj"><div class="ol"><span>{lib}</span><b>{_num(val)}<span class="pc">/ {_fmt(obj, 0)}{unit}</span></b></div>'
        f'<div class="bar"><i style="width:{min(100, (_n(val) or 0) / obj * 100):.0f}%"></i></div></div>'
        for cle, lib, obj, val, unit in _objectifs if cle in _sel)
    ath_card = ""
    if _ath_cells or _obj_html:
        ath_card = (
            '<div class="gcard g-ath"><div class="gt"><b>Données athlétiques</b> · moyenne par match (GPS)</div>'
            + (f'<div class="cells c3">{"".join(_ath_cells)}</div>' if _ath_cells else "")
            + (f'<div class="sub">Objectifs au poste</div>{_obj_html}' if _obj_html else "")
            + ('' if not gps_p.empty else '<div class="gn">Aucune donnée GPS match sur la période.</div>')
            + '</div>')

    spider_card = ""
    if any(l in _sel for l in _radar_all_labels):
        spider_card = (
            '<div class="gcard g-spider"><div class="gt"><b>Indicateurs tactiques</b> · /100</div>'
            + (f'<div class="panel"><img src="{spider_b64}"/></div>'
               f'<div class="gn">Moyenne sur {n_matchs} match{"s" if n_matchs > 1 else ""}</div>'
               if spider_b64 else '<div class="gn">Scores KPI non disponibles sur la période.</div>')
            + '</div>')

    initials = "".join(w[0].upper() for w in player_name.split()[:2]) if player_name else "??"
    photo = (f'<img src="{photo_b64}" class="photo"/>' if photo_b64 else f'<div class="photo ph">{initials}</div>')
    pills = (f'<span class="pill">{_esc(poste1)}</span>' if poste1 else "") + (
             f'<span class="pill pill-o">{_esc(poste2)}</span>' if poste2 else "")
    _ctx_sub = " · ".join(x for x in [periode or "", f"{n_matchs} match{'s' if n_matchs > 1 else ''} analysé{'s' if n_matchs > 1 else ''}"] if x)

    PFC_LOGO = "https://i.postimg.cc/J4vyzjXG/Logo-Paris-FC.png"
    _bg_uri = _report_background_uri()
    _bg_css = f"url('{_bg_uri}') center/cover no-repeat," if _bg_uri else ""

    def _entete(sous_titre):
        return (f'<div class="hdr"><img src="{PFC_LOGO}" alt="PFC" style="width:40px;height:40px;object-fit:contain;" '
                f'onerror="this.style.display=\'none\'"/><div class="sep"></div>'
                f'<div class="name">{_esc(player_name)}</div>{pills}'
                f'<div class="hctx"><div class="hm"><b>{sous_titre}</b></div><div class="hs">{_esc(_ctx_sub)}</div></div></div>')

    _pied = ('<div class="ftr"><span>Paris Football Club · Fiche bilan joueuse</span>'
             '<span>Données tactiques + GPS</span><span style="color:#1FA8E0;font-weight:700;">Confidentiel</span></div>')

    # ── Page 2 facultative : Espace Santé ─────────────────────────────────
    page_sante = ""
    if "Espace Santé" in _sel:
        _donut = render_medical_donut_png(medical_prof_counts) if (medical_visits_total and medical_prof_counts) else None
        _heat = render_medical_heatmap_png(medical_zone_counts) if (medical_visits_total and medical_zone_counts) else None
        _courbe = render_health_curves_png(health_measures) if health_measures else None
        def _gimg(titre, src):
            return (f'<div class="gcard"><div class="gt"><b>{titre}</b></div>'
                    + (f'<div class="gimg"><img src="{src}"/></div>' if src else '<div class="gn">Aucune donnée.</div>')
                    + '</div>')
        if medical_visits_total or _courbe:
            _sante_corps = (f'<div class="sante">{_gimg(f"Visites médicales · {int(medical_visits_total or 0)}", _donut)}'
                            f'{_gimg("Zones concernées", _heat)}{_gimg("Poids et masse grasse", _courbe)}</div>')
        else:
            _sante_corps = '<div class="gn" style="padding:22px;">Aucune donnée de santé enregistrée.</div>'
        page_sante = (f'<div class="page">{_entete("Espace santé")}'
                      f'<div class="right" style="flex:1;min-height:0;"><div class="sect">ESPACE SANTÉ</div>{_sante_corps}</div>'
                      f'{_pied}</div>')

    # ── Page facultative : Bilan des objectifs ────────────────────────────
    # `objectifs` : liste de {categorie, objectif, coach: [(date iso, note)], joueuse: [...]}
    # déjà bornée à la période. objectifs_vue="joueuse" : fiche vue par la joueuse, seules
    # ses auto-évaluations apparaissent.
    page_objectifs = ""
    if "Bilan des objectifs" in _sel:
        _OCOUL = {1: "#EF4444", 2: "#F4830A", 3: "#FFD700", 4: "#84CC16", 5: "#22C55E"}
        _vue_j = objectifs_vue == "joueuse"
        _src = "joueuse" if _vue_j else "coach"
        _objs = list(objectifs or [])

        def _nb(v, plein=True):
            if v is None:
                return '<span class="on">—</span>'
            _c = _OCOUL.get(int(round(v)), "#9FB8D8")
            _t = f"{v:.0f}" if float(v).is_integer() else f"{v:.1f}"
            return (f'<span class="ob" style="color:{_c};border:1px {"solid" if plein else "dashed"} {_c};'
                    f'background:{_c + "26" if plein else "transparent"};">{_t}</span>')

        def _spark(pts, couleur="#1FA8E0", tirets=False):
            if len(pts) < 2:
                return ""
            _w, _hh = 92, 24
            _xs = [i * (_w - 6) / (len(pts) - 1) + 3 for i in range(len(pts))]
            _ys = [_hh - 3 - (float(n) - 1) / 4 * (_hh - 6) for _, n in pts]
            _p = " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(_xs, _ys))
            _da = 'stroke-dasharray="3 2"' if tirets else ""
            return (f'<svg width="{_w}" height="{_hh}" viewBox="0 0 {_w} {_hh}"><polyline points="{_p}" fill="none" '
                    f'stroke="{couleur}" stroke-width="1.8" {_da}/>'
                    + "".join(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="1.8" fill="{couleur}"/>' for x, y in zip(_xs, _ys))
                    + '</svg>')

        _lignes, _n_prog, _n_eval, _deb_all, _fin_all = [], 0, 0, [], []
        _dates_src, _dates_j = set(), set()
        _fams = [("incontournable", "Incontournables"), ("technique_tactique", "Techniques / tactiques"),
                 ("physique", "Physiques / athlétiques")]
        for _cat, _lib in _fams:
            _co = [o for o in _objs if o.get("categorie") == _cat]
            if not _co:
                continue
            _lignes.append(f'<tr class="of"><td colspan="7">{_lib}</td></tr>')
            for o in _co:
                _ns = sorted(o.get(_src) or [])
                _nj = sorted(o.get("joueuse") or [])
                _dates_src |= {d for d, _ in _ns}
                _dates_j |= {d for d, _ in _nj}
                _deb = _ns[0][1] if _ns else None
                _fin = _ns[-1][1] if _ns else None
                _moy = sum(n for _, n in _ns) / len(_ns) if _ns else None
                if _deb is not None:
                    _deb_all.append(_deb); _fin_all.append(_fin); _n_eval += 1
                if len(_ns) >= 2:
                    _dv = _fin - _deb
                    if _dv > 0:
                        _n_prog += 1
                    _evo = (f'<span style="color:#22C55E;">▲ +{_dv:g}</span>' if _dv > 0 else
                            f'<span style="color:#EF4444;">▼ {_dv:g}</span>' if _dv < 0 else
                            '<span style="color:#9FB8D8;">=</span>')
                else:
                    _evo = '<span class="on">—</span>'
                _auto = "" if _vue_j else f'<td>{_nb(_nj[-1][1] if _nj else None, plein=False)}</td>'
                _lignes.append(
                    f'<tr><td class="ol2">{_esc(str(o.get("objectif", "")))}</td>'
                    f'<td>{_nb(_deb, not _vue_j)}</td><td>{_nb(_fin, not _vue_j)}</td><td class="oe">{_evo}</td>'
                    f'<td>{_nb(_moy, not _vue_j)}</td>{_auto}'
                    f'<td>{_spark(_ns, "#9FD8F2" if _vue_j else "#1FA8E0", tirets=_vue_j)}</td></tr>')
        _qui = "Auto-évaluation" if _vue_j else "Note staff"
        _thead = (f'<tr><th style="text-align:left;">Indicateur</th><th>Début</th><th>Fin</th><th>Évolution</th>'
                  f'<th>Moyenne</th>{"" if _vue_j else "<th>Auto-éval.</th>"}<th>Courbe</th></tr>')
        if _lignes:
            _tableau = f'<table class="otab">{_thead}{"".join(_lignes)}</table>'
        else:
            _tableau = '<div class="gn" style="padding:14px;">Aucun indicateur suivi pour cette joueuse.</div>'

        # Taille de police sans script (estimation selon le nombre de lignes) ; le script de la
        # page repart de 11,5 px et la réduit jusqu'à ce que le tableau tienne (fitObjectifs).
        _n_lig = len(_lignes)
        _f0 = 11.5 if _n_lig <= 18 else max(6.5, round(11.5 * 18 / _n_lig, 2))
        _moy_deb = sum(_deb_all) / len(_deb_all) if _deb_all else None
        _moy_fin = sum(_fin_all) / len(_fin_all) if _fin_all else None
        _cells_o = (_cell(f"Évaluations {'(auto)' if _vue_j else 'staff'}", str(len(_dates_src)))
                    + ("" if _vue_j else _cell("Auto-évaluations", str(len(_dates_j)), "#9FD8F2"))
                    + _cell("Moyenne début → fin",
                            "—" if _moy_deb is None else f"{_moy_deb:.1f} → {_moy_fin:.1f}",
                            "#FFFFFF" if _moy_deb is None or _moy_fin == _moy_deb else
                            ("#22C55E" if _moy_fin > _moy_deb else "#EF4444"))
                    + _cell("Indicateurs en progression", f"{_n_prog} / {_n_eval}" if _n_eval else "—", "#5DCAA5"))
        _comm = str(objectifs_commentaire or "").strip()
        _comm_html = (f'<div class="ocom">{_esc(_comm)}</div>' if _comm
                      else '<div class="olines">' + '<i></i>' * 12 + '</div>')
        _legende = ("Notes de 1 à 5 · Début / Fin = première et dernière " + ("auto-évaluation" if _vue_j else "note du staff")
                    + " de la période" + ("" if _vue_j else " · Auto-éval. = dernière auto-évaluation de la joueuse"))
        page_objectifs = (
            f'<div class="page">{_entete("Bilan des objectifs")}'
            f'<div class="obody"><div class="right" style="min-height:0;">'
            f'<div class="sect">ÉVOLUTION DES OBJECTIFS <span class="ctl">· {_qui.lower()} sur la période</span></div>'
            f'<div class="cells c4">{_cells_o}</div>'
            f'<div class="gcard ofit" data-f="11.5" style="flex:1;margin-top:10px;overflow:hidden;font-size:{_f0}px;">{_tableau}'
            f'<div class="gn">{_legende}</div></div></div>'
            f'<div class="right" style="padding-left:6px;min-height:0;"><div class="sect">BILAN</div>'
            f'<div class="gcard" style="flex:1;"><div class="gt"><b>{"Mon bilan" if _vue_j else "Bilan du staff"}</b> · '
            f'points forts, axes de progrès, objectifs à venir</div>'
            f'<div class="ofit" data-f="12.5" style="flex:1;min-height:0;overflow:hidden;display:flex;flex-direction:column;">'
            f'{_comm_html}</div></div></div></div>'
            f'{_pied}</div>')

    _css = """
*{margin:0;padding:0;box-sizing:border-box;}
body{background:#020B1F;-webkit-print-color-adjust:exact;print-color-adjust:exact;display:flex;flex-direction:column;align-items:center;gap:10px;padding:6px;}
.page{width:297mm;height:210mm;overflow:hidden;display:flex;flex-direction:column;font-family:Inter,sans-serif;color:#E6EEF8;
  background:__BG__ #0A2453;flex-shrink:0;}
.hdr{display:flex;align-items:center;gap:14px;padding:12px 22px;background:#061A40;border-bottom:2px solid #1FA8E0;flex-shrink:0;}
.hdr .sep{width:1px;height:30px;background:rgba(255,255,255,.25);}
.name{font-family:Unbounded,sans-serif;font-size:23px;font-weight:800;color:#FFF;letter-spacing:.2px;white-space:nowrap;}
.pill{font-size:11px;font-weight:700;padding:4px 12px;border-radius:999px;background:#1FA8E0;color:#061A40;white-space:nowrap;}
.pill-o{background:transparent;color:#9FD8F2;border:1.5px solid #1FA8E0;}
.hctx{margin-left:auto;text-align:right;}
.hm{font-size:13.5px;color:#FFF;font-weight:500;text-transform:uppercase;letter-spacing:1.6px;}
.hs{font-size:10.5px;color:#9FB8D8;margin-top:2px;}
.body{display:grid;grid-template-columns:41% 1fr;flex:1;min-height:0;}
.left{background:rgba(4,18,50,.15);padding:12px 14px 12px 22px;border-right:2px solid rgba(31,168,224,.35);display:flex;flex-direction:column;min-height:0;}
.right{padding:12px 22px 12px 18px;display:flex;flex-direction:column;min-height:0;}
.sect{font-size:12px;font-weight:700;letter-spacing:2.2px;color:#1FA8E0;margin-bottom:9px;}
.cols{display:grid;grid-template-columns:1fr 1fr;gap:10px;flex:1;min-height:0;}
.col{display:flex;flex-direction:column;gap:10px;min-height:0;}
.card{background:rgba(16,46,100,.42);border:1px solid rgba(255,255,255,.16);border-radius:12px;padding:10px 12px;display:flex;flex-direction:column;}
.col>.card,.gcol>.card{flex-basis:0;}
.rows{flex:1;display:flex;flex-direction:column;justify-content:space-around;}
.ct{font-size:10.5px;font-weight:700;letter-spacing:1.4px;text-transform:uppercase;color:#1FA8E0;margin-bottom:5px;}
.ctl{text-transform:none;letter-spacing:.3px;color:#9FD8F2;font-weight:500;}
.r{display:flex;justify-content:space-between;align-items:baseline;gap:8px;padding:5px 0;border-bottom:1px solid rgba(255,255,255,.10);}
.r:last-child{border-bottom:none;}
.rb{border-bottom:1px solid rgba(255,255,255,.10);padding-bottom:6px;} .rb:last-child{border-bottom:none;} .rb .r{border-bottom:none;padding-bottom:4px;}
.mm{display:block;text-align:right;margin-top:2px;font-size:10px;}
.rl{font-size:12.5px;color:#E6EEF8;}
.rs{font-size:9.5px;color:#8FA9CC;margin-left:4px;}
.rv{font-family:Unbounded,sans-serif;font-size:15.5px;font-weight:700;color:#FFF;white-space:nowrap;}
.u{font-size:11px;margin-left:1px;}
.prof{overflow:hidden;} .prof .rv{font-size:13px;white-space:normal;text-align:right;line-height:1.25;max-width:68%;} .prof .pc{white-space:nowrap;display:block;}
.pc{font-family:Inter,sans-serif;font-size:11px;font-weight:500;color:#9FD8F2;margin-left:4px;}
.bar{height:4px;border-radius:2px;background:rgba(255,255,255,.12);overflow:hidden;}
.bar i{display:block;height:100%;border-radius:2px;background:#1FA8E0;}
.cells{display:grid;grid-template-columns:1fr 1fr;gap:8px 10px;}
.cells.c3{grid-template-columns:repeat(5,1fr);}
.cell{background:rgba(6,26,64,.55);border:1px solid rgba(255,255,255,.10);border-radius:10px;padding:8px 9px;}
.cl{font-size:10px;color:#E6EEF8;line-height:1.25;min-height:25px;}
.cl .rs{display:block;margin-left:0;}
.cv{font-family:Unbounded,sans-serif;font-size:15px;font-weight:700;margin-top:3px;white-space:nowrap;}
.sub{font-size:10.5px;font-weight:700;letter-spacing:1.4px;text-transform:uppercase;color:#1FA8E0;margin:12px 0 4px;}
.obj{padding:5px 0;}
.ol{display:flex;justify-content:space-between;align-items:baseline;font-size:12.5px;margin-bottom:4px;}
.ol b{font-family:Unbounded,sans-serif;font-size:14px;}
.graph{display:grid;grid-template-columns:minmax(0,.72fr) minmax(0,1.08fr) minmax(0,1fr);grid-template-rows:minmax(0,.9fr) minmax(0,1.1fr);gap:12px;flex:1;min-height:0;}
.gcol{display:flex;flex-direction:column;gap:10px;min-height:0;}
.gcard{background:rgba(12,40,92,.48);border:1px solid rgba(255,255,255,.16);border-top:3px solid #1FA8E0;border-radius:12px;padding:10px 12px;display:flex;flex-direction:column;min-height:0;}
.g-ath{flex:1;justify-content:flex-start;}
.g-spider{flex:1;} .g-spider .panel{margin:auto 0;}
.gt{font-size:12.5px;color:#FFF;margin-bottom:8px;}
.gt b{font-weight:700;}
.panel{background:#FFF;border-radius:4px;padding:6px;}
.panel img{width:100%;display:block;}
.gn{font-size:9.5px;color:#8FA9CC;margin-top:5px;}
.pcard{background:linear-gradient(180deg,#F2F5FA,#C9D6E8);border-radius:12px;overflow:hidden;border:1px solid rgba(255,255,255,.2);min-height:0;}
.photo{width:100%;height:100%;object-fit:cover;object-position:top center;display:block;}
.ph{display:flex;align-items:center;justify-content:center;font-family:Unbounded,sans-serif;font-size:44px;font-weight:800;color:#6C84A8;}
.sante{display:grid;grid-template-columns:1fr 1fr 1.3fr;gap:12px;flex:1;min-height:0;}
.obody{display:grid;grid-template-columns:1fr 31%;flex:1;min-height:0;}
.cells.c4{grid-template-columns:repeat(4,1fr);}
.otab{width:100%;border-collapse:collapse;font-size:1em;}
.otab th{font-size:.83em;font-weight:700;letter-spacing:.07em;text-transform:uppercase;color:#9FB8D8;padding:.25em .5em;text-align:center;}
.otab td{padding:.22em .5em;text-align:center;border-top:1px solid rgba(255,255,255,.10);vertical-align:middle;}
.otab td.ol2{text-align:left;color:#E6EEF8;line-height:1.25;}
.otab td.oe{font-weight:700;white-space:nowrap;}
.otab tr.of td{border-top:none;text-align:left;padding:.6em .5em .15em;font-size:.91em;font-weight:700;letter-spacing:.12em;text-transform:uppercase;color:#1FA8E0;}
.otab svg{display:block;margin:auto;width:8em;height:1.75em;}
.ob{display:inline-block;min-width:2.3em;padding:.05em .45em;border-radius:4px;font-family:Unbounded,sans-serif;font-size:.95em;font-weight:700;}
.on{color:#5A7090;}
.ocom{font-size:1em;line-height:1.55;color:#E6EEF8;white-space:pre-wrap;overflow-wrap:anywhere;}
.olines{flex:1;display:flex;flex-direction:column;justify-content:space-around;}
.olines i{display:block;border-bottom:1px dashed rgba(255,255,255,.22);height:1px;}
.gimg{flex:1;min-height:0;display:flex;align-items:center;justify-content:center;}
.gimg img{max-width:100%;max-height:100%;object-fit:contain;border-radius:6px;}
.ftr{height:20px;display:flex;align-items:center;justify-content:space-between;padding:0 22px;background:#061A40;flex-shrink:0;
  font-size:9px;letter-spacing:.8px;text-transform:uppercase;color:#6E88AE;}
@media print{body{background:#0A2453!important;padding:0;gap:0;} .page{page-break-after:always;break-after:page;} .page:last-child{page-break-after:auto;break-after:auto;} @page{size:A4 landscape;margin:0;}}
""".replace("__BG__", _bg_css)

    html = f"""<!DOCTYPE html>
<html lang="fr"><head>
<meta charset="UTF-8"/>
<link href="https://fonts.googleapis.com/css2?family=Unbounded:wght@500;700;800&family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet"/>
<style>{_css}</style></head>
<body><div class="page">
{_entete("Fiche bilan")}
<div class="body">
  <div class="left">
    <div class="sect">STATISTIQUES <span class="ctl" style="letter-spacing:.3px;">· moyennes sur la période</span></div>
    <div class="cols">
      <div class="col">{col1}</div>
      <div class="col">{col2}</div>
    </div>
  </div>
  <div class="right">
    <div class="graph">
      <div class="pcard" style="grid-column:1;grid-row:1;">{photo}</div>
      <div class="gcol" style="grid-column:2 / span 2;grid-row:1;">{prof_card}</div>
      <div style="grid-column:1 / span 2;grid-row:2;display:flex;min-height:0;">{ath_card}</div>
      <div class="gcol" style="grid-column:3;grid-row:2;">{spider_card}</div>
    </div>
  </div>
</div>
{_pied}
</div>
{page_objectifs}
{page_sante}
<script>
(function(){{
  // Écran : ajuste la page paysage à la largeur de l'iframe Streamlit (pas d'effet à l'impression)
  function fit(){{var w=window.innerWidth||1135;var z=Math.min(1,(w-12)/1123);document.body.style.zoom=z;}}
  // Bilan des objectifs : police réduite pas à pas tant que le contenu déborde de son cadre
  function fitObjectifs(){{
    document.querySelectorAll('.ofit').forEach(function(c){{
      var f=parseFloat(c.getAttribute('data-f'))||11.5, n=0;
      c.style.fontSize=f+'px';
      while(c.scrollHeight>c.clientHeight+1&&f>5.5&&n<80){{f-=0.25;c.style.fontSize=f+'px';n++;}}
    }});
  }}
  fitObjectifs();
  if(document.fonts&&document.fonts.ready){{document.fonts.ready.then(fitObjectifs);}}
  window.addEventListener('load',fitObjectifs);
  if(!window.matchMedia||!window.matchMedia('print').matches){{fit();window.addEventListener('resize',fit);}}
  window.addEventListener('beforeprint',function(){{document.body.style.zoom=1;fitObjectifs();}});
}})();
</script>
</body></html>"""
    return html


def build_gps_match_report_html(row: dict, avg: dict, player_name: str,
                                match_label: str) -> str:
    """Génère un rapport HTML A4 de performance physique match — fond sombre, 1 page."""
    import base64 as _b64g, io as _io, math as _math

    # ── Helpers ────────────────────────────────────────────────────────────
    def _n(col):
        v = row.get(col)
        try:
            r = float(v) if v is not None else None
            return None if (r is not None and _math.isnan(r)) else r
        except: return None

    def _fmt(v, dec=0, unit=""):
        if v is None: return "—"
        return f"{v:,.{dec}f}{(' ' + unit) if unit else ''}".replace(",", " ")

    def _title_case(s):
        return " ".join(w.capitalize() for w in s.lower().split())

    def _d(val, avg_val, unit="", dec=0, higher_good=True):
        if val is None or not avg_val: return "", ""
        d = val - avg_val
        sign = "+" if d >= 0 else ""
        arrow = "▲" if d >= 0 else "▼"
        good = (d >= 0) == higher_good
        color = "#22C55E" if good else "#EF4444"
        return (f"<span style='color:{color}'>{arrow} {sign}{d:,.{dec}f}"
                f"{(' ' + unit) if unit else ''} vs moy.</span>"), color

    def _dp(val, avg_val):
        if val is None or not avg_val: return "", ""
        d = val - avg_val
        sign = "+" if d >= 0 else ""
        arrow = "▲" if d >= 0 else "▼"
        color = "#22C55E" if d >= 0 else "#EF4444"
        return f"<span style='color:{color}'>{arrow} {sign}{d:.1f} pts vs moy.</span>", color

    # ── Valeurs ─────────────────────────────────────────────────────────────
    dist   = _n("Distance (m)")
    hid13  = _n("Distance HID (>13 km/h)")
    hid19  = _n("Distance HID (>19 km/h)")
    vmax   = _n("Vitesse max (km/h)")
    spr23  = _n("Sprints_23"); spr25 = _n("Sprints_25")
    acc2   = _n("Acc_2");  acc3  = _n("Acc_3")
    dec2   = _n("Dec_2");  dec3  = _n("Dec_3")
    acc_max= _n("Acc_max"); tot_ad = _n("#accel/decel")
    tps    = _n("Durée_min")
    v07    = _n("V_0_7");  v713  = _n("V_7_13")
    v1315  = _n("V_13_15"); v1519 = _n("V_15_19")
    v1923  = _n("V_19_23"); v2325 = _n("V_23_25"); vsup = _n("V_sup25")

    hid13_pct = round(hid13/dist*100, 1) if hid13 and dist else None
    hid19_pct = round(hid19/dist*100, 1) if hid19 and dist else None
    avg_hid13_pct = (avg.get("Distance HID (>13 km/h)") or 0) / (avg.get("Distance (m)") or 1) * 100
    avg_hid19_pct = (avg.get("Distance HID (>19 km/h)") or 0) / (avg.get("Distance (m)") or 1) * 100

    d_dist,  _ = _d(dist, avg.get("Distance (m)"), "m")
    d_h13,   _ = _dp(hid13_pct, avg_hid13_pct)
    d_h19,   _ = _dp(hid19_pct, avg_hid19_pct)
    d_vmax,  _ = _d(vmax, avg.get("Vitesse max (km/h)"), "km/h", dec=1)
    d_spr,   _ = _d(spr23, avg.get("Sprints_23"), "nb")

    # ── Graphique plages de vitesse ─────────────────────────────────────────
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as _plt_g

    _sp = [(v07,  "0–7",   "#2D6A8F"),   # bleu-gris : récupération
           (v713, "7–13",  "#1D9E75"),   # vert : aérobie modéré
           (v1315,"13–15", "#5DCAA5"),   # vert clair : seuil aérobie
           (v1519,"15–19", "#EF9F27"),   # orange : haute intensité
           (v1923,"19–23", "#E07030"),   # orange-rouge : très haute intensité
           (v2325,"23–25", "#E24B4A"),   # rouge : sprint
           (vsup, ">25",   "#A32D2D")]   # rouge foncé : sprint max
    _sp_v = [v if v else 0 for v,_,_ in _sp]
    _sp_l = [l for _,l,_ in _sp]
    _sp_c = [c for _,_,c in _sp]
    _sp_max = max(_sp_v) or 1

    with MPL_LOCK:
        _fig, _ax = _plt_g.subplots(figsize=(8.5, 2.8))
        _fig.patch.set_facecolor("#0C1A28")
        _ax.set_facecolor("#0C1A28")
        _bars = _ax.bar(_sp_l, _sp_v, color=_sp_c, alpha=0.9, width=0.6)
        for _b, _v in zip(_bars, _sp_v):
            if _v > 0:
                _ax.text(_b.get_x()+_b.get_width()/2, _b.get_height()+_sp_max*0.02,
                         f"{_v:.0f}", ha="center", va="bottom", color="#C8D8E8", fontsize=9, fontweight="bold")
        _ax.set_ylabel("Distance (m)", color="#8A9BB0", fontsize=9)
        _ax.set_xlabel("Plage de vitesse (km/h)", color="#8A9BB0", fontsize=9)
        _ax.tick_params(colors="#C8D8E8", labelsize=9)
        for spine in _ax.spines.values(): spine.set_edgecolor("#1E2D40")
        _fig.tight_layout(pad=0.4)
        _buf = _io.BytesIO()
        _fig.savefig(_buf, format="png", dpi=150, bbox_inches="tight", facecolor="#0C1A28")
        _buf.seek(0)
        _chart = "data:image/png;base64," + _b64g.b64encode(_buf.read()).decode()
        _plt_g.close(_fig)

    # ── Barre horizontale 100% CSS (pas de JS) ──────────────────────────────
    def _bar(val, max_val, color):
        try:
            v = float(val)
            m = float(max_val) if max_val else 1.0
            pct = 0 if (_math.isnan(v) or _math.isnan(m) or m == 0) else min(int(v / m * 100), 100)
        except (TypeError, ValueError):
            pct = 0
        return (f"<div style='height:7px;background:#1E2D40;border-radius:4px;overflow:hidden;margin:0'>"
                f"<div style='width:{pct}%;height:7px;background:{color};border-radius:4px'></div></div>")

    def _erow(label, val, max_val, color, vfmt, unit=""):
        try:
            vstr = (vfmt % float(val)) + (" " + unit if unit else "") if val is not None else "—"
        except (TypeError, ValueError):
            vstr = "—"
        return (f"<tr style='vertical-align:middle'>"
                f"<td style='font-size:9.5px;color:#8A9BB0;padding:5px 10px 5px 0;"
                f"white-space:nowrap;width:110px'>{label}</td>"
                f"<td style='padding:5px 10px 5px 0'>{_bar(val, max_val, color)}</td>"
                f"<td style='font-size:10px;font-weight:700;color:#E8F4FF;"
                f"white-space:nowrap;text-align:right;padding:5px 0'>{vstr}</td>"
                f"</tr>")

    # ── KPI card ────────────────────────────────────────────────────────────
    def _kcard(label, val_str, unit, sub="", delta=""):
        return (f"<div style='background:#0C1A28;border:1px solid #1E2D40;border-radius:8px;"
                f"padding:11px 13px'>"
                f"<div style='font-size:8px;color:#9FB8D8;text-transform:uppercase;"
                f"letter-spacing:.1em;margin-bottom:5px'>{label}</div>"
                f"<div style='font-size:24px;font-weight:700;color:#E8F4FF;"
                f"line-height:1;margin-bottom:3px'>{val_str}</div>"
                f"<div style='font-size:9px;color:#8A9BB0'>{unit}</div>"
                + (f"<div style='font-size:8.5px;color:#4A6070;margin-top:1px'>{sub}</div>" if sub else "")
                + (f"<div style='font-size:9px;margin-top:4px'>{delta}</div>" if delta else "")
                + "</div>")

    # ── Parsing label pour extraire adversaire + date ───────────────────────
    player_display = _title_case(player_name)
    # match_label ex: "25/26 · U19N · J10 · ASSE" ou "J02 · OL Lyonnes · 25/01"
    parts_label = [p.strip() for p in match_label.split("·") if p.strip()]
    # Adversaire = dernier token non-date non-journée
    adv = parts_label[-1] if parts_label else match_label
    # Journée
    import re as _re
    jour = next((p for p in parts_label if _re.match(r"J\d", p)), "")
    # Date depuis row
    match_date = ""
    if "DATE" in row and row["DATE"] is not None:
        try:
            import pandas as _pd
            match_date = _pd.Timestamp(row["DATE"]).strftime("%d/%m/%Y")
        except: pass
    elif "Activity Date" in row and row["Activity Date"] is not None:
        match_date = str(row["Activity Date"])[:10]

    max_acc = max(filter(None, [acc2, dec2, 1])) or 1
    max_spr = max(filter(None, [spr23, 1])) or 1

    html = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8">
<style>
@page {{ size: A4 portrait; margin: 0; background: #061A40; }}
* {{ box-sizing: border-box; margin: 0; padding: 0; }}
html, body {{
  background: #061A40 !important;
  color: #C8D8E8;
  font-family: 'Segoe UI', 'Helvetica Neue', Arial, sans-serif;
  font-size: 10px;
  -webkit-print-color-adjust: exact !important;
  print-color-adjust: exact !important;
  color-adjust: exact !important;
}}
.page {{
  background: #061A40 !important;
  padding: 14mm 14mm 10mm 14mm;
  min-height: 297mm;
  width: 210mm;
}}
.kpi-grid {{ display: grid; grid-template-columns: repeat(5,1fr); gap: 8px; margin-bottom: 12px; }}
.section {{
  font-size: 8.5px; font-weight: 700; color: #1FA8E0;
  text-transform: uppercase; letter-spacing: .12em;
  border-left: 3px solid #1FA8E0; padding-left: 7px;
  margin: 12px 0 7px;
}}
.panel {{ background: #0C1A28 !important; border: 1px solid #1E2D40; border-radius: 8px; padding: 12px 14px; margin-bottom: 10px; }}
table {{ width: 100%; border-collapse: collapse; }}
.footer {{ border-top: 1px solid #1E2D40; margin-top: 12px; padding-top: 7px; font-size: 8px; color: #3A4A5A; display: flex; justify-content: space-between; }}
</style></head>
<body><div class="page">

<!-- EN-TÊTE -->
<div style="background:#0C1A28;border-radius:10px;padding:14px 18px;
            margin-bottom:14px;border:1px solid #1E2D40;
            display:flex;align-items:center;justify-content:space-between">
  <div>
    <div style="display:flex;align-items:center;gap:10px;margin-bottom:5px">
      <div style="width:4px;height:28px;background:#1FA8E0;border-radius:2px;flex-shrink:0"></div>
      <div>
        <div style="font-size:19px;font-weight:700;color:#E8F4FF;letter-spacing:-.01em">
          {player_display}
        </div>
        <div style="font-size:10px;color:#9FB8D8;margin-top:1px">
          Rapport physique de match
        </div>
      </div>
    </div>
    <div style="display:flex;gap:16px;margin-left:14px">
      <div>
        <span style="font-size:8px;color:#4A6070;text-transform:uppercase;letter-spacing:.08em">Adversaire</span>
        <div style="font-size:13px;font-weight:700;color:#C8D8E8;margin-top:1px">{adv}</div>
      </div>
      <div style="border-left:1px solid #1E2D40;padding-left:16px" {"" if not jour else ""}>
        <span style="font-size:8px;color:#4A6070;text-transform:uppercase;letter-spacing:.08em">Journée</span>
        <div style="font-size:13px;font-weight:700;color:#C8D8E8;margin-top:1px">{jour if jour else "—"}</div>
      </div>
      <div style="border-left:1px solid #1E2D40;padding-left:16px">
        <span style="font-size:8px;color:#4A6070;text-transform:uppercase;letter-spacing:.08em">Date</span>
        <div style="font-size:13px;font-weight:700;color:#C8D8E8;margin-top:1px">{match_date if match_date else "—"}</div>
      </div>
    </div>
  </div>
  <div style="background:#0A2E18;color:#22C55E;font-size:13px;font-weight:700;
              padding:8px 18px;border-radius:24px;border:1px solid #1D9E75;
              white-space:nowrap;text-align:center">
    {_fmt(tps, 0)} min<br>
    <span style="font-size:9px;font-weight:400;color:#1D9E75">jouées</span>
  </div>
</div>

<!-- KPIs -->
<div class="section">Métriques clés</div>
<div class="kpi-grid">
  {_kcard("Distance totale", _fmt(dist,0), "mètres", delta=d_dist)}
  {_kcard("HID &gt;13 km/h", _fmt(hid13_pct,1), "% dist. totale", sub=_fmt(hid13,0)+" m", delta=d_h13)}
  {_kcard("HID &gt;19 km/h", _fmt(hid19_pct,1), "% dist. totale", sub=_fmt(hid19,0)+" m", delta=d_h19)}
  {_kcard("Vitesse max", _fmt(vmax,1), "km/h", delta=d_vmax)}
  {_kcard("Sprints &gt;23 km/h", _fmt(spr23,0), "sprints", delta=d_spr)}
</div>

<!-- GRAPHIQUE -->
<div class="section">Distance par plage de vitesse</div>
<img src="{_chart}" style="width:100%;border-radius:8px;display:block;border:1px solid #1E2D40">
<div style="display:flex;gap:12px;margin-top:5px;margin-bottom:2px;flex-wrap:wrap">
  <span style="font-size:8px;color:#9FB8D8;display:flex;align-items:center;gap:4px">
    <span style="width:10px;height:8px;background:#2D6A8F;border-radius:2px;display:inline-block"></span>Récupération (0–7)
  </span>
  <span style="font-size:8px;color:#9FB8D8;display:flex;align-items:center;gap:4px">
    <span style="width:10px;height:8px;background:#1D9E75;border-radius:2px;display:inline-block"></span>Aérobie (7–15)
  </span>
  <span style="font-size:8px;color:#9FB8D8;display:flex;align-items:center;gap:4px">
    <span style="width:10px;height:8px;background:#EF9F27;border-radius:2px;display:inline-block"></span>Haute intensité (15–19)
  </span>
  <span style="font-size:8px;color:#9FB8D8;display:flex;align-items:center;gap:4px">
    <span style="width:10px;height:8px;background:#E24B4A;border-radius:2px;display:inline-block"></span>Sprint (>23)
  </span>
</div>

<!-- ACCÉLÉRATIONS -->
<div class="section">Accélérations / décélérations</div>
<div class="panel">
  <table>
    {_erow("Acc &gt;2 m/s²", acc2, max_acc, "#378ADD", "%.0f")}
    {_erow("Acc &gt;3 m/s²", acc3, max_acc, "#378ADD", "%.0f")}
    {_erow("Déc &gt;2 m/s²", dec2, max_acc, "#7F77DD", "%.0f")}
    {_erow("Déc &gt;3 m/s²", dec3, max_acc, "#7F77DD", "%.0f")}
    {_erow("Total Acc/Déc", tot_ad, tot_ad if tot_ad else 1, "#888780", "%.0f")}
    {_erow("Acc. max", acc_max, 7, "#B4B2A9", "%.1f", "m/s²")}
  </table>
</div>

<!-- HAUTE INTENSITÉ -->
<div class="section">Intensité haute (HID)</div>
<div class="panel">
  <table>
    {_erow("HID &gt;13 km/h", hid13_pct, 40,  "#1D9E75", "%.1f", "%")}
    {_erow("HID &gt;19 km/h", hid19_pct, 15,  "#1D9E75", "%.1f", "%")}
    {_erow("Sprints &gt;23",  spr23, max(max_spr,1), "#EF9F27", "%.0f", "nb")}
    {_erow("Sprints &gt;25",  spr25, max(max_spr,1), "#E24B4A", "%.0f", "nb")}
    {_erow("Dist. HID &gt;13", hid13, max((hid13 or 0)*1.3,1), "#5DCAA5", "%.0f", "m")}
    {_erow("Dist. HID &gt;19", hid19, max((hid13 or 1),1), "#5DCAA5", "%.0f", "m")}
  </table>
</div>

<!-- PIED DE PAGE -->
<div class="footer">
  <span>Paris FC — Centre de Formation Féminin</span>
  <span>GPS GF1 · Moyennes vs saison individuelle · {match_label}</span>
</div>

</div></body></html>"""
    return html



# ═══════════════════════════════════════════════════════════════════════════
# ONGLET PERFORMANCE — fusion Rapports + Comparaison + Évaluation + GPS
# ═══════════════════════════════════════════════════════════════════════════

def render_performance_page(pfc_kpi, edf_kpi, pfc_kpi_all, edf_kpi_all,
                             player_name, user_profile, permissions, role=None, rubrique="Matchs"):
    """Rubriques issues de l'ancienne page Performance (Matchs, Entraînement, Monitoring,
    Objectifs, Bilan) : seule la rubrique choisie sur l'accueil est calculée et affichée."""

    if role is None:
        role = get_user_role(user_profile, permissions)

    st.header(RUBRIQUES_TITRES.get(rubrique, rubrique))
    _saison_sel = st.session_state.get("selected_saison", "Toutes les saisons")

    # ── Données partagées (une seule fois) ─────────────────────────────────
    _gps_match_df = st.session_state.get("gps_match_df", pd.DataFrame())
    _gps_raw_df   = st.session_state.get("gps_raw_df",   pd.DataFrame())
    _gps_weekly   = st.session_state.get("gps_weekly_df", pd.DataFrame())
    _tac_files    = filter_tactical_by_saison(get_tactical_files(), _saison_sel)

    # ── Contrôles joueuse / période / comparaison ──────────────────────────
    # Ces contrôles ne sont affichés que dans Matchs → Performance Individuelle
    # (voir plus bas). On initialise ici des valeurs par défaut pour que le
    # reste de la page (Suivi de la performance, etc.) puisse s'appuyer dessus sans erreur
    # tant que l'onglet Performance Individuelle n'a pas été visité.
    _perf_player = player_name if player_name else None
    _perf_period = "Toute la saison"
    _perf_compare = "— aucune —"
    _perf_matches_sel = None
    _date_deb = _date_fin = None
    _pgps_name = _perf_player
    _df_player = pd.DataFrame()

    # ══════════════════════════════════
    # TAB — ENTRAÎNEMENT (calendrier des séances)
    # ══════════════════════════════════
    if rubrique == "Entraînement":
        with st.container():
            _CAL_MOIS_FR = ["Janvier", "Février", "Mars", "Avril", "Mai", "Juin",
                            "Juillet", "Août", "Septembre", "Octobre", "Novembre", "Décembre"]
            _CAL_JOURS_FR = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"]

            _ent_sub_seances, _ent_sub_rpe, _ent_sub_charge = st.tabs(["📅 Séances", "📝 RPE", "⚖️ Charge vs match"])
            with _ent_sub_seances:
                _gr_cal = ensure_date_column(_gps_raw_df) if _gps_raw_df is not None and not _gps_raw_df.empty else pd.DataFrame()
                _gr_cal = _gr_cal[_gr_cal["DATE"].notna()].copy() if not _gr_cal.empty else _gr_cal

                if _gr_cal.empty:
                    st.info("Aucune séance d'entraînement GPS trouvée.")
                else:
                    _gr_cal["_day"] = _gr_cal["DATE"].dt.normalize().dt.date
                    _seance_days   = set(_gr_cal["_day"].unique())
                    _seance_counts = _gr_cal.groupby("_day")["Player"].nunique().to_dict()

                    # ── Navigation année / mois ─────────────────────────────────────
                    _years_avail = sorted({d.year for d in _seance_days})
                    if "_cal_year" not in st.session_state or st.session_state["_cal_year"] not in _years_avail:
                        st.session_state["_cal_year"] = max(_years_avail)
                    if "_cal_month" not in st.session_state:
                        _last_day = max(_seance_days)
                        st.session_state["_cal_month"] = (
                            _last_day.month if _last_day.year == st.session_state["_cal_year"] else 1
                        )

                    _nc1, _nc2, _nc3, _nc4 = st.columns([1, 2, 3, 1])
                    with _nc1:
                        if st.button("◀", key="cal_prev_month", width="stretch"):
                            _m, _y = st.session_state["_cal_month"] - 1, st.session_state["_cal_year"]
                            if _m < 1:
                                _m, _y = 12, _y - 1
                            st.session_state["_cal_month"], st.session_state["_cal_year"] = _m, _y
                            st.rerun()
                    with _nc2:
                        _year_options = sorted(set(_years_avail) | {st.session_state["_cal_year"]})
                        st.session_state["_cal_year"] = st.selectbox(
                            "Année", _year_options,
                            index=_year_options.index(st.session_state["_cal_year"]),
                            key="cal_year_sel", label_visibility="collapsed",
                        )
                    with _nc3:
                        st.markdown(
                            f"<div style='text-align:center;font-family:Oswald,sans-serif;font-size:18px;"
                            f"font-weight:600;letter-spacing:0.05em;padding-top:6px;color:#FFFFFF'>"
                            f"{_CAL_MOIS_FR[st.session_state['_cal_month'] - 1]} {st.session_state['_cal_year']}</div>",
                            unsafe_allow_html=True
                        )
                    with _nc4:
                        if st.button("▶", key="cal_next_month", width="stretch"):
                            _m, _y = st.session_state["_cal_month"] + 1, st.session_state["_cal_year"]
                            if _m > 12:
                                _m, _y = 1, _y + 1
                            st.session_state["_cal_month"], st.session_state["_cal_year"] = _m, _y
                            st.rerun()

                    _year, _month = st.session_state["_cal_year"], st.session_state["_cal_month"]

                    # ── Grille calendrier ────────────────────────────────────────────
                    _calmod.setfirstweekday(_calmod.MONDAY)
                    _weeks = _calmod.monthcalendar(_year, _month)

                    _hcols = st.columns(7)
                    for _hc, _lbl in zip(_hcols, _CAL_JOURS_FR):
                        _hc.markdown(
                            f"<div style='text-align:center;font-size:11px;color:#9FB8D8;"
                            f"font-weight:600;text-transform:uppercase'>{_lbl}</div>",
                            unsafe_allow_html=True
                        )

                    for _week in _weeks:
                        _wcols = st.columns(7)
                        for _wc, _day in zip(_wcols, _week):
                            with _wc:
                                if _day == 0:
                                    st.write("")
                                    continue
                                _d = date(_year, _month, _day)
                                if _d in _seance_days:
                                    _is_sel = st.session_state.get("_cal_selected_date") == _d
                                    _n = _seance_counts.get(_d, 0)
                                    if st.button(
                                        f"🟢 {_day}", key=f"cal_day_{_d.isoformat()}",
                                        type="primary" if _is_sel else "secondary",
                                        help=f"{_n} joueuse(s)", width="stretch",
                                    ):
                                        st.session_state["_cal_selected_date"] = _d
                                        st.rerun()
                                else:
                                    st.markdown(
                                        f"<div style='text-align:center;padding:8px 0;"
                                        f"color:#3A4A5A;font-size:14px'>{_day}</div>",
                                        unsafe_allow_html=True,
                                    )

                    st.caption("🟢 Jour avec séance GPS — clique sur une date pour voir le détail collectif.")

                    # ── Zoom sur la séance sélectionnée ──────────────────────────────
                    _sel_date = st.session_state.get("_cal_selected_date")
                    if _sel_date and _sel_date in _seance_days:
                        st.divider()
                        st.markdown(f"#### 📋 Séance collective du {_sel_date.strftime('%d/%m/%Y')}")

                        _day_df = _gr_cal[_gr_cal["_day"] == _sel_date].copy()
                        if _day_df["Player"].duplicated().any():
                            _sort_col = "Distance (m)" if "Distance (m)" in _day_df.columns else _day_df.columns[0]
                            _day_df = _day_df.sort_values(_sort_col, ascending=False).drop_duplicates(subset=["Player"])

                        st.caption(f"👥 {_day_df['Player'].nunique()} joueuse(s) présentes")

                        # Global équipe (somme, ou max pour les métriques de pic type
                        # vitesse/accél. max) + moyenne par joueuse — mêmes métriques
                        # et mise en forme que la vue individuelle (MONITORING_*).
                        _agg_rows = {"Total équipe": {}, "Moyenne / joueuse": {}}
                        for _col in MONITORING_ALL_COLS:
                            if _col not in _day_df.columns:
                                continue
                            _vals = pd.to_numeric(_day_df[_col], errors="coerce").dropna()
                            if _vals.empty:
                                continue
                            _lbl = MONITORING_ALL_LABELS[_col]
                            if _col in _MONITORING_DECIMAL_COLS:
                                _agg_rows["Total équipe"][_lbl] = round(float(_vals.max()), 1)
                            else:
                                _agg_rows["Total équipe"][_lbl] = round(float(_vals.sum()), 1)
                            _agg_rows["Moyenne / joueuse"][_lbl] = round(float(_vals.mean()), 1)

                        if not _agg_rows["Total équipe"]:
                            st.info("Pas assez de données pour agréger cette séance.")
                        else:
                            _agg_df = pd.DataFrame(_agg_rows).T.reset_index().rename(columns={"index": "Indicateur"})
                            _num_cols_agg = [c for c in _agg_df.columns if c != "Indicateur"]
                            _fmt_agg = {
                                MONITORING_ALL_LABELS[c]: "{:" + monitoring_metric_fmt(c) + "}"
                                for c in MONITORING_ALL_COLS if MONITORING_ALL_LABELS.get(c) in _num_cols_agg
                            }
                            styled_agg = (
                                _agg_df.style
                                .format(_fmt_agg)
                                .apply(monitoring_heatmap_styles, subset=_num_cols_agg)
                            )
                            st.dataframe(styled_agg, width="stretch", hide_index=True)
                            st.markdown(MONITORING_HEATMAP_LEGEND, unsafe_allow_html=True)
                            st.caption(
                                "Total équipe = somme des joueuses présentes (max pour vitesse max / accél. max) · "
                                "Moyenne / joueuse = moyenne sur les joueuses présentes."
                            )

                        with st.expander("Voir le détail par joueuse"):
                            _detail_cols = ["Player"] + [c for c in MONITORING_ALL_COLS if c in _day_df.columns]
                            _detail_df = _day_df[_detail_cols].rename(columns={"Player": "Joueuse", **MONITORING_ALL_LABELS})
                            st.dataframe(_detail_df, width="stretch", hide_index=True)

            with _ent_sub_rpe:
                st.caption("📋 Joueuses proposées : l'effectif au club (Gestion → 👥 Effectif), "
                           "filtré par groupe du trombinoscope.")

                _rpe_ok, _rpe_err = presence_table_disponible()
                if not _rpe_ok:
                    st.error("La table Supabase de saisie RPE / présence n'existe pas encore : exécuter "
                             f"`{RPE_TABLE_SQL}` dans l'éditeur SQL de Supabase. Aucune saisie ne peut être "
                             "enregistrée d'ici là.")
                    st.caption(f"Détail : {_rpe_err[:200]}")
                _rpe_trombi = load_trombi()
                _rpe_groupes = sorted({j["categorie"] for j in _rpe_trombi})
                _rpe_groupe = None
                if _rpe_groupes:
                    _rpe_groupe = st.segmented_control(
                        "Groupe", _rpe_groupes + ["Tous"], key="rpe_groupe", required=True,
                        default="U19" if "U19" in _rpe_groupes else _rpe_groupes[0])
                st.caption("Échelle de Borg (questionnaire sRPE) : ressenti de charge de la séance, "
                           "de 1 « Extrêmement facile » à 10 « Extrêmement difficile ».")

                _pres_dates = load_presence_dates()
                _pres_today = date.today()

                if "_pres_cal_year" not in st.session_state:
                    st.session_state["_pres_cal_year"] = _pres_today.year
                if "_pres_cal_month" not in st.session_state:
                    st.session_state["_pres_cal_month"] = _pres_today.month

                _pnc1, _pnc2, _pnc3, _pnc4 = st.columns([1, 2, 3, 1])
                with _pnc1:
                    if st.button("◀", key="pres_cal_prev_month", width="stretch"):
                        _m, _y = st.session_state["_pres_cal_month"] - 1, st.session_state["_pres_cal_year"]
                        if _m < 1:
                            _m, _y = 12, _y - 1
                        st.session_state["_pres_cal_month"], st.session_state["_pres_cal_year"] = _m, _y
                        st.rerun()
                with _pnc2:
                    _pres_years_avail = sorted({d.year for d in _pres_dates} | {_pres_today.year, st.session_state["_pres_cal_year"]})
                    st.session_state["_pres_cal_year"] = st.selectbox(
                        "Année", _pres_years_avail,
                        index=_pres_years_avail.index(st.session_state["_pres_cal_year"]),
                        key="pres_cal_year_sel", label_visibility="collapsed",
                    )
                with _pnc3:
                    st.markdown(
                        f"<div style='text-align:center;font-family:Oswald,sans-serif;font-size:18px;"
                        f"font-weight:600;letter-spacing:0.05em;padding-top:6px;color:#FFFFFF'>"
                        f"{_CAL_MOIS_FR[st.session_state['_pres_cal_month'] - 1]} {st.session_state['_pres_cal_year']}</div>",
                        unsafe_allow_html=True
                    )
                with _pnc4:
                    if st.button("▶", key="pres_cal_next_month", width="stretch"):
                        _m, _y = st.session_state["_pres_cal_month"] + 1, st.session_state["_pres_cal_year"]
                        if _m > 12:
                            _m, _y = 1, _y + 1
                        st.session_state["_pres_cal_month"], st.session_state["_pres_cal_year"] = _m, _y
                        st.rerun()

                _pres_year, _pres_month = st.session_state["_pres_cal_year"], st.session_state["_pres_cal_month"]

                _calmod.setfirstweekday(_calmod.MONDAY)
                _pres_weeks = _calmod.monthcalendar(_pres_year, _pres_month)

                _phcols = st.columns(7)
                for _phc, _plbl in zip(_phcols, _CAL_JOURS_FR):
                    _phc.markdown(
                        f"<div style='text-align:center;font-size:11px;color:#9FB8D8;"
                        f"font-weight:600;text-transform:uppercase'>{_plbl}</div>",
                        unsafe_allow_html=True
                    )

                for _pweek in _pres_weeks:
                    _pwcols = st.columns(7)
                    for _pwc, _pday in zip(_pwcols, _pweek):
                        with _pwc:
                            if _pday == 0:
                                st.write("")
                                continue
                            _pd_date = date(_pres_year, _pres_month, _pday)
                            _has_data = _pd_date in _pres_dates
                            _is_sel = st.session_state.get("_presence_dialog_date") == _pd_date
                            if st.button(
                                f"{'🟢 ' if _has_data else ''}{_pday}", key=f"pres_day_{_pd_date.isoformat()}",
                                type="primary" if _is_sel else "secondary",
                                width="stretch",
                            ):
                                # Pas de st.rerun() ici : le clic déclenche déjà un rerun naturel,
                                # et le bloc dialog plus bas relit _presence_dialog_date dans CE
                                # même rerun — un rerun explicite en plus doublerait juste le coût
                                # (recalcul de toute la page, onglets compris) sans rien apporter.
                                st.session_state["_presence_dialog_date"] = _pd_date
                                st.session_state["_active_dialog_id"] = "presence"

                st.caption("🟢 Jour avec RPE saisie — clique sur une date pour saisir ou modifier la RPE de chaque joueuse.")

                _pres_dialog_date = st.session_state.get("_presence_dialog_date")
                if _pres_dialog_date and st.session_state.get("_active_dialog_id") == "presence":
                    _pres_all_players = liste_effectif()
                    if _rpe_trombi and _rpe_groupe not in (None, "Tous"):
                        _pres_groupe = {canon_joueuse(f"{j['nom']} {j['prenom']}") for j in _rpe_trombi
                                        if j["categorie"] == _rpe_groupe}
                        _pres_all_players = [n for n in _pres_all_players if n in _pres_groupe]
                    _pres_date_iso = _pres_dialog_date.isoformat()
                    _RPE_CASES = list(range(1, 11)) + ["abs"]
                    _RPE_MOTIFS = {"Non précisé": "Absente", "Sélection": "Sélection", "Réathlé": "Réathlé",
                                   "Blessée (Kiné)": "Blessée (Kiné)", "Pro": "Pro", "Repos": "Repos"}

                    def _rpe_cocher(date_iso, nom, case):
                        # Une seule case par joueuse (comme un bouton radio) ; décocher = non renseigné.
                        if st.session_state.get(f"rpe_cb_{date_iso}_{nom}_{case}"):
                            for _c in _RPE_CASES:
                                if _c != case:
                                    st.session_state[f"rpe_cb_{date_iso}_{nom}_{_c}"] = False

                    def _rpe_fermer():  # fermeture par la croix : sinon la fenêtre se rouvre à chaque rerun
                        for _k in ("_presence_dialog_date", "_presence_extra_names",
                                   "_presence_extra_names_date", "_active_dialog_id"):
                            st.session_state.pop(_k, None)

                    @st.dialog(f"RPE du {_pres_dialog_date.strftime('%d/%m/%Y')}", width="large", on_dismiss=_rpe_fermer)
                    def _rpe_dialog():
                        _existing = load_presence_for_date(_pres_date_iso)
                        if st.session_state.get("_presence_extra_names_date") != _pres_date_iso:
                            st.session_state["_presence_extra_names"] = [
                                n for n in _existing if n not in _pres_all_players]
                            st.session_state["_presence_extra_names_date"] = _pres_date_iso
                            for _n in list(_pres_all_players) + st.session_state["_presence_extra_names"]:
                                _e = _existing.get(_n) or {}
                                _r = int(_e["rpe"]) if _e.get("rpe") is not None else None
                                _abs = _r is None and _e.get("statut") in PRESENCE_ABSENCES
                                for _c in _RPE_CASES:
                                    st.session_state[f"rpe_cb_{_pres_date_iso}_{_n}_{_c}"] = (
                                        _c == _r if _c != "abs" else _abs)
                                st.session_state[f"rpe_motif_{_pres_date_iso}_{_n}"] = next(
                                    (k for k, v in _RPE_MOTIFS.items() if v == _e.get("statut")), "Non précisé")
                        _roster = list(_pres_all_players) + [n for n in st.session_state["_presence_extra_names"]
                                                              if n not in _pres_all_players]
                        st.caption(f"{len(_roster)} joueuse(s) · cocher la RPE (1 = extrêmement facile, "
                                   "10 = extrêmement difficile) ou « Absente » puis le motif.")
                        _LARG = [2.4] + [0.42] * 10 + [0.9, 1.7]
                        _ent = st.columns(_LARG, vertical_alignment="bottom")
                        _ent[0].markdown("**Joueuse**")
                        for _c, _col in zip(range(1, 11), _ent[1:11]):
                            _col.markdown(f"<div style='text-align:center;font-weight:700'>{_c}</div>",
                                          unsafe_allow_html=True)
                        _ent[11].markdown("**Absente**")
                        _ent[12].markdown("**Motif**")
                        _saisies = {}
                        for _nom in _roster:
                            _lig = st.columns(_LARG, vertical_alignment="center")
                            _lig[0].markdown(_esc(_nom))
                            for _c, _col in zip(_RPE_CASES, _lig[1:12]):
                                _col.checkbox(str(_c), key=f"rpe_cb_{_pres_date_iso}_{_nom}_{_c}",
                                              label_visibility="collapsed",
                                              on_change=_rpe_cocher, args=(_pres_date_iso, _nom, _c))
                            _coche = next((_c for _c in _RPE_CASES
                                           if st.session_state.get(f"rpe_cb_{_pres_date_iso}_{_nom}_{_c}")), None)
                            if _coche == "abs":
                                _m = _lig[12].selectbox("Motif", list(_RPE_MOTIFS), label_visibility="collapsed",
                                                        key=f"rpe_motif_{_pres_date_iso}_{_nom}")
                                _saisies[_nom] = _RPE_MOTIFS[_m]
                            else:
                                _saisies[_nom] = _coche
                        _nb_rpe = sum(isinstance(v, int) for v in _saisies.values())
                        _nb_abs = sum(isinstance(v, str) for v in _saisies.values())
                        st.caption(f"{_nb_rpe} RPE · {_nb_abs} absente(s) · "
                                   f"{len(_roster) - _nb_rpe - _nb_abs} non renseignée(s)")

                        st.divider()
                        _padd1, _padd2 = st.columns([3, 1])
                        with _padd1:
                            _pres_new_name = st.text_input("Ajouter une joueuse", key=f"pres_new_name_{_pres_date_iso}")
                        with _padd2:
                            st.markdown("<div style='height:1.75em'></div>", unsafe_allow_html=True)
                            if st.button("➕ Ajouter", key=f"pres_add_name_{_pres_date_iso}", width="stretch"):
                                _clean_name = nettoyer_nom_joueuse(_pres_new_name.strip())
                                if _clean_name and _clean_name not in _roster:
                                    st.session_state["_presence_extra_names"].append(_clean_name)
                                    for _c in _RPE_CASES:
                                        st.session_state[f"rpe_cb_{_pres_date_iso}_{_clean_name}_{_c}"] = False
                                    st.rerun()

                        st.divider()
                        _pb1, _pb2 = st.columns(2)
                        with _pb1:
                            if st.button("💾 Enregistrer", type="primary", key=f"pres_save_{_pres_date_iso}",
                                         width="stretch", disabled=not _rpe_ok):
                                _ok, _err = save_presence_rpe(_pres_date_iso, _saisies,
                                                              auteur=str(st.session_state.get("user_profile", "")))
                                if _ok:
                                    for _k in ("_presence_dialog_date", "_presence_extra_names",
                                               "_presence_extra_names_date", "_active_dialog_id"):
                                        st.session_state.pop(_k, None)
                                    st.rerun()
                                else:
                                    st.error(f"Échec de l'enregistrement : {_err[:200]}")
                        with _pb2:
                            if st.button("Annuler", key=f"pres_cancel_{_pres_date_iso}", width="stretch"):
                                for _k in ("_presence_dialog_date", "_presence_extra_names",
                                           "_presence_extra_names_date", "_active_dialog_id"):
                                    st.session_state.pop(_k, None)
                                st.rerun()

                    _rpe_dialog()

            # Charge vs référence match / microcycle (anciennement dans Laboratoire)
            with _ent_sub_charge:
                render_laboratoire_charge()

    # ══════════════════════════════════
    # TAB 1 — MATCHS
    # ══════════════════════════════════
    if rubrique == "Matchs":
        _mat_collectif, _mat_individuel, _mat_eval = st.tabs(["🤝 Performance Collective", "🎯 Performance Individuelle", "📝 Évaluations"])

        with _mat_collectif:
            if not _tac_files:
                st.info("Aucun fichier tactique trouvé dans `data/`.")
            else:
                _mrows_c = []
                # Matchs couverts uniquement par un export Bepro (pas de fichier Sportscode)
                try:
                    _bp_only_c = bepro_only_matches(_tac_files)
                except Exception as _e_bpc:
                    _bp_only_c = []
                    _warn(f"Bepro : matchs sans Sportscode non chargés → {_e_bpc}")
                for _tac in list(_tac_files) + _bp_only_c:
                    _s = _tac.get("saison", ""); _sc = re.sub(r"20(\d{2})/20(\d{2})", r"\1/\2", _s) if _s else ""
                    _j = _tac.get("journee", ""); _a = _tac.get("adversaire", ""); _cp = _tac.get("competition", "")
                    _pts = [p for p in [_sc, _cp, f"J{_j}" if _j else "", _a] if p]
                    if _tac.get("bepro_only") and _tac.get("date") is not None:
                        _pts.append(pd.Timestamp(_tac["date"]).strftime("%d/%m"))
                    _mrows_c.append({
                        "display": " · ".join(_pts) if _pts else _tac.get("filename", ""),
                        "journee": _j,
                        "adversaire": _a,
                        "competition": _cp,
                        "tac_obj": _tac,
                    })
                _mrows_c.sort(key=lambda m: (
                    (m.get("competition") or "").lower(),
                    int(m["journee"]) if m.get("journee") and str(m["journee"]).isdigit() else 999,
                    (m.get("adversaire") or "").lower()
                ))

                _sd_c = st.selectbox("Match", [m["display"] for m in _mrows_c], key="perf_match_sel_collectif")
                _sr_c = next((m for m in _mrows_c if m["display"] == _sd_c), _mrows_c[0])
                _dft_c = _sr_c["tac_obj"].get("df")

                if _sr_c["tac_obj"].get("bepro_only"):
                    # Match Bepro sans Sportscode : indicateurs collectifs recalculés depuis
                    # les événements Bepro (bepro_utils.compute_bepro_collective_report).
                    from bepro_utils import compute_bepro_collective_report
                    _tb = _sr_c["tac_obj"]
                    _sc_b = [x.strip() for x in str(_tb.get("score") or "").split("-")]
                    _ok_sc = len(_sc_b) == 2 and all(x.isdigit() for x in _sc_b)
                    st.markdown(f"### Paris FC  {_sc_b[0] if _ok_sc else ''} – {_sc_b[1] if _ok_sc else ''}  "
                                f"{_tb.get('adversaire', '')}" if _ok_sc else
                                f"### Paris FC – {_tb.get('adversaire', '')}")
                    _rep_b = compute_bepro_collective_report(_tb.get("bepro_df"), _tb.get("adversaire") or "Adversaire")
                    if _rep_b.get("adv_absent"):
                        st.caption("Source Bepro : l'export ne contient que les actions du Paris FC — "
                                   "statistiques adverses et % de possession indisponibles. "
                                   "Score à saisir dans Gestion → Import → Scores des matchs Bepro.")
                    render_collective_report(_rep_b, gps_stats=compute_collective_gps_stats(
                        _gps_match_df, match_date=_tb.get("date"), adversaire=_tb.get("adversaire"),
                        journee=None), match_info={
                        "score_pfc": _sc_b[0] if _ok_sc else None, "score_adv": _sc_b[1] if _ok_sc else None,
                        "date": _tb.get("date"), "journee": "", "competition": _tb.get("competition"),
                        "lieu": "",
                    })
                elif _dft_c is None:
                    st.info("Fichier tactique introuvable pour ce match.")
                else:
                    _ctx_c = _get_match_context(_dft_c)

                    st.markdown(
                        f"### {_ctx_c.get('pfc', 'Paris FC')}  "
                        f"{_ctx_c.get('score_pfc', '?')} – {_ctx_c.get('score_adv', '?')}  "
                        f"{_ctx_c.get('adversaire', '')}"
                    )

                    # "Système de jeu" n'est plus tagué dans le nouveau format d'export —
                    # tuile masquée automatiquement plutôt que d'afficher "—" en continu.
                    _systeme_c = _ctx_c.get("systeme", "")
                    if _systeme_c:
                        _cc1, _cc2, _cc3, _cc4 = st.columns(4)
                    else:
                        _cc1, _cc2, _cc3 = st.columns(3)
                    _cc1.metric("Compétition", _ctx_c.get("competition", "") or "—")
                    _cc2.metric("Journée", _ctx_c.get("journee", "") or "—")
                    _cc3.metric("Lieu", _ctx_c.get("lieu", "") or "—")
                    if _systeme_c:
                        _cc4.metric("Système de jeu", _systeme_c)

                    st.divider()
                    _collectif_report = compute_collective_report(_dft_c)
                    _collectif_gps_stats = compute_collective_gps_stats(
                        _gps_match_df,
                        match_date=_sr_c["tac_obj"].get("date"),
                        adversaire=_sr_c.get("adversaire"),
                        journee=_sr_c.get("journee"),
                    )
                    render_collective_report(_collectif_report, gps_stats=_collectif_gps_stats, match_info={
                        "score_pfc": _ctx_c.get("score_pfc"), "score_adv": _ctx_c.get("score_adv"),
                        "date": _sr_c["tac_obj"].get("date"),
                        "journee": _ctx_c.get("journee") or _sr_c.get("journee"),
                        "competition": _ctx_c.get("competition"), "lieu": _ctx_c.get("lieu"),
                    })

        with _mat_individuel:
            # ── Contrôles (joueuse / période / comparaison) ─────────────────
            # Ces contrôles ne sont pertinents qu'en Performance Individuelle,
            # ils ne s'affichent donc que dans ce sous-onglet.
            _ps_perf = st.session_state.get("_player_settings") or load_player_settings()
            st.session_state["_player_settings"] = _ps_perf

            _col_j, _col_p, _col_c = st.columns([2, 2, 2])
            with _col_j:
                if player_name:
                    _perf_player = player_name
                    st.markdown(f"**Joueuse :** {player_name}")
                else:
                    _all_p = sorted(pfc_kpi["Player"].dropna().apply(nettoyer_nom_joueuse).unique().tolist()) \
                             if pfc_kpi is not None and not pfc_kpi.empty else []
                    # Joueuses de l'Effectif ayant des données de match
                    _all_p = apply_player_settings(_all_p, _ps_perf)
                    _perf_player = st.selectbox("Joueuse", _all_p, key="perf_player_sel") if _all_p else None
                # Stocker en session_state pour propagation
                if _perf_player:
                    st.session_state["_perf_player_selected"] = _perf_player
            with _col_p:
                _perf_period = st.selectbox("Période / Match",
                    ["Toute la saison", "Sélectionner des matchs", "Plage de dates"],
                    key="perf_period_sel")
            with _col_c:
                _compare_options = [
                    "— aucune —",
                    "vs Référentiel EDF U19 (poste)", "vs Référentiel APL (poste)",
                ]
                if role != ROLE_JOUEUSE:
                    _compare_options.insert(1, "vs une autre joueuse")
                _perf_compare = st.selectbox("Comparer avec", _compare_options, key="perf_compare_sel")

            # ── Filtre période ───────────────────────────────────────────────
            _perf_matches_sel = None
            if _perf_period == "Sélectionner des matchs" and pfc_kpi is not None and not pfc_kpi.empty and _perf_player:
                _pm_all = []
                if "Adversaire" in pfc_kpi.columns:
                    _pdf2 = pfc_kpi[pfc_kpi["Player"].apply(nettoyer_nom_joueuse) == nettoyer_nom_joueuse(_perf_player)]
                    _pm_all = sorted(_pdf2["Adversaire"].dropna().unique().tolist())
                _perf_matches_sel = st.multiselect("Matchs", _pm_all, key="perf_matches_sel")
            elif _perf_period == "Plage de dates":
                _dc1, _dc2 = st.columns(2)
                with _dc1: _date_deb = st.date_input("Du", key="perf_date_deb")
                with _dc2: _date_fin = st.date_input("Au", key="perf_date_fin")

            # ── Résoudre le nom GPS correspondant à _perf_player ────────────
            # Le nom dans pfc_kpi peut différer du nom dans les données GPS.
            # On cherche la meilleure correspondance par tokens.
            _pgps_name = _perf_player
            if _perf_player and _gps_raw_df is not None and not _gps_raw_df.empty and "Player" in _gps_raw_df.columns:
                _gps_players = _gps_raw_df["Player"].dropna().astype(str).unique()
                _p_tokens = nom_tokens(_perf_player)
                _best_gps = None
                _best_score = 0
                for _gp in _gps_players:
                    _gp_tokens = nom_tokens(_gp)
                    _common = len(_p_tokens & _gp_tokens)
                    if _common > _best_score:
                        _best_score = _common
                        _best_gps = _gp
                if _best_gps and _best_score >= 1:
                    _pgps_name = _best_gps

            # Données joueuse filtrées
            # Résoudre l'alias vers le nom original pour les requêtes de données
            _perf_player_orig = resolve_alias_to_original(_perf_player, _ps_perf) if _perf_player else None
            _df_player = pd.DataFrame()
            if pfc_kpi is not None and not pfc_kpi.empty and _perf_player_orig:
                _df_player = pfc_kpi[pfc_kpi["Player"].apply(nettoyer_nom_joueuse) == nettoyer_nom_joueuse(_perf_player_orig)].copy()
                if _perf_matches_sel:
                    _df_player = _df_player[_df_player["Adversaire"].isin(_perf_matches_sel)].copy()
                elif _perf_period == "Plage de dates" and "Date" in _df_player.columns:
                    try:
                        _df_player["_dt"] = pd.to_datetime(_df_player["Date"], errors="coerce")
                        _df_player = _df_player[
                            (_df_player["_dt"] >= pd.Timestamp(_date_deb)) &
                            (_df_player["_dt"] <= pd.Timestamp(_date_fin))
                        ].copy()
                    except Exception:
                        pass

            st.divider()

            if _df_player.empty:
                st.info("Aucune donnée technico-tactique pour cette sélection.")
            else:
                # Agrégation : moyenne pour les percentiles, somme pour Buts
                try:
                    aggregated = (
                        _df_player.groupby("Player")
                        .agg({"Temps de jeu (en minutes)": "sum", "Buts": "sum"})
                        .join(
                            _df_player.groupby("Player")
                            .mean(numeric_only=True)
                            .drop(columns=["Temps de jeu (en minutes)", "Buts"], errors="ignore")
                        )
                        .reset_index()
                    )
                except Exception:
                    aggregated = _df_player.head(1).copy()

                # ── Temps de jeu réel depuis GPS match ────────────────────────
                # pfc_kpi normalise toujours à 90min — on utilise GPS Durée_min
                _tps_reel = None
                _gm_tps = st.session_state.get("gps_match_df", pd.DataFrame())
                if _gm_tps is not None and not _gm_tps.empty and "Player" in _gm_tps.columns and "Durée_min" in _gm_tps.columns:
                    _gm_p = _gm_tps[
                        _gm_tps["Player"].astype(str).apply(nettoyer_nom_joueuse)
                        == nettoyer_nom_joueuse(_pgps_name or _perf_player or "")
                    ].copy()
                    # Filtrer par matchs sélectionnés si applicable
                    if _perf_matches_sel and "__adversaire" in _gm_p.columns:
                        _gm_p = _gm_p[_gm_p["__adversaire"].isin(_perf_matches_sel)]
                    elif _perf_period == "Plage de dates" and "DATE" in _gm_p.columns:
                        try:
                            _gm_p = ensure_date_column(_gm_p)
                            _gm_p = _gm_p[
                                (_gm_p["DATE"] >= pd.Timestamp(_date_deb)) &
                                (_gm_p["DATE"] <= pd.Timestamp(_date_fin))
                            ]
                        except Exception:
                            pass
                    if not _gm_p.empty:
                        _tps_reel = pd.to_numeric(_gm_p["Durée_min"], errors="coerce").sum()

                _m1, _m2 = st.columns(2)
                if _tps_reel is not None and not pd.isna(_tps_reel) and _tps_reel > 0:
                    _m1.metric("Temps de jeu", f"{int(_tps_reel)} min")
                else:
                    # Fallback : nombre de matchs × temps moyen estimé
                    _n_matchs = len(_df_player)
                    _m1.metric("Temps de jeu", f"{_n_matchs} match{'s' if _n_matchs > 1 else ''}")
                _m2.metric("Buts", f"{int(aggregated['Buts'].iloc[0])}")

                # ── Radar + KPIs + Postes côte à côte (sans onglets) ──────────
                _col_radar, _col_kpis = st.columns([1, 1])
                with _col_radar:
                    with st.spinner("Génération du radar…"):
                        _radar_result = create_individual_radar(aggregated)
                        if _radar_result is not None:
                          with MPL_LOCK:
                            fig_r, _top_txt, _low_txt = _radar_result
                            st.pyplot(fig_r, width="stretch")
                            plt.close(fig_r)
                            st.markdown(
                                f"<div style='font-size:12px;color:#C8D8E8;margin-top:4px;'>✅ <b>Forces :</b> {_top_txt}</div>"
                                f"<div style='font-size:12px;color:#9FB8D8;margin-top:2px;'>⚠️ <b>Axes :</b> {_low_txt}</div>",
                                unsafe_allow_html=True
                            )

                with _col_kpis:
                    # KPIs
                    _kpis = [("Rigueur","Rigueur"),("Récupération","Récupération"),
                             ("Distribution","Distribution"),("Percussion","Percussion"),
                             ("Finition","Finition"),("Créativité","Créativité")]
                    _avail_kpis = [(l,c) for l,c in _kpis if c in aggregated.columns]
                    if _avail_kpis:
                        st.markdown("<div style='font-family:Oswald,sans-serif;font-size:11px;letter-spacing:0.12em;text-transform:uppercase;color:#9FB8D8;margin-bottom:8px;'>KPIs</div>", unsafe_allow_html=True)
                        _kc = st.columns(min(3, len(_avail_kpis)))
                        for _i, (_col_ui, (lbl, col)) in enumerate(zip(_kc * 2, _avail_kpis)):
                            _kpi_val = aggregated[col].iloc[0]
                            _col_ui.metric(lbl, f"{int(_kpi_val)}/100" if pd.notna(_kpi_val) else "—")

                    st.divider()

                    # Postes
                    _postes_def = [("DC","Défenseur central"),("DL","Défenseur latéral"),
                                   ("MD","Milieu défensif"),("MR","Milieu relayeur"),
                                   ("MO","Milieu offensif"),("ATT","Attaquant")]
                    _avail_postes = [(l,c) for l,c in _postes_def if c in aggregated.columns]
                    if _avail_postes:
                        st.markdown("<div style='font-family:Oswald,sans-serif;font-size:11px;letter-spacing:0.12em;text-transform:uppercase;color:#9FB8D8;margin-bottom:8px;'>Postes</div>", unsafe_allow_html=True)
                        _pc = st.columns(min(3, len(_avail_postes)))
                        for _i, (_cu, (lbl, col)) in enumerate(zip(_pc * 2, _avail_postes)):
                            _poste_val = aggregated[col].iloc[0]
                            _cu.metric(lbl, f"{int(_poste_val)}/100" if pd.notna(_poste_val) else "—")

                # Comparaison optionnelle
                if _perf_compare != "— aucune —":
                    st.divider()
                    _player_df_c = prepare_comparison_data(pfc_kpi, _perf_player,
                        selected_matches=_perf_matches_sel or None)

                    if "vs une autre joueuse" in _perf_compare:
                        _others = [p for p in sorted(pfc_kpi["Player"].dropna().unique())
                                   if nettoyer_nom_joueuse(p) != nettoyer_nom_joueuse(_perf_player)]
                        _p2 = st.selectbox("Autre joueuse", _others, key="perf_p2")
                        _p2_df = prepare_comparison_data(pfc_kpi, _p2)
                        if not _player_df_c.empty and not _p2_df.empty:
                            fig_c = create_comparison_radar(
                                pd.concat([_player_df_c, _p2_df], ignore_index=True, sort=False),
                                _perf_player, _p2)
                            if fig_c:
                              with MPL_LOCK:
                                st.pyplot(fig_c, width="stretch"); plt.close(fig_c)

                    elif "EDF" in _perf_compare:
                        _edf_f = edf_kpi[edf_kpi["Poste"].astype(str).str.contains("EDF", na=False)] \
                                 if edf_kpi is not None and not edf_kpi.empty else pd.DataFrame()
                        if not _edf_f.empty:
                            _ps = st.selectbox("Poste EDF", sorted(_edf_f["Poste"].unique()), key="perf_edf_p")
                            _ref_pop = _edf_f.copy()
                            st.caption(
                                "📊 Percentile global — score 75 = meilleure que 75% "
                                "des joueuses de la distribution combinée PFC + EDF"
                            )
                            if not _player_df_c.empty and not _ref_pop.empty:
                                _comb_df = prepare_combined_ranking(
                                    _player_df_c, _ref_pop,
                                    player_label=_perf_player,
                                    ref_label=f"Moyenne {_ps}"
                                )
                                if not _comb_df.empty:
                                    fig_e = create_comparison_radar(
                                        _comb_df, _perf_player, f"Moyenne {_ps}",
                                        exclude_creativity=True)
                                    if fig_e:
                                      with MPL_LOCK:
                                        st.pyplot(fig_e, width="stretch"); plt.close(fig_e)
                                else:
                                    st.info("Colonnes insuffisantes pour la comparaison.")
                        else:
                            st.info("Référentiel EDF non disponible.")

                    elif "APL" in _perf_compare:
                        _apl_f = edf_kpi[edf_kpi["Poste"].astype(str).str.contains("APL", na=False)] \
                                 if edf_kpi is not None and not edf_kpi.empty else pd.DataFrame()
                        if not _apl_f.empty:
                            _ps = st.selectbox("Poste APL", sorted(_apl_f["Poste"].unique()), key="perf_apl_p")
                            # Charger les lignes individuelles APL pour le Z-score
                            _apl_raw = load_apl_files_raw()
                            _poste_key = _ps.replace(" moyenne (APL)", "").strip()
                            _ref_pop = _apl_raw[
                                _apl_raw["Poste"].astype(str).str.contains(_poste_key, na=False)
                            ].copy() if not _apl_raw.empty else _apl_f.copy()
                            st.caption(
                                "📊 Z-score — score 50 = dans la moyenne APL · "
                                "> 50 = au-dessus des standards pro · < 50 = en dessous"
                            )
                            if not _player_df_c.empty and not _ref_pop.empty:
                                _comb_df = prepare_combined_ranking(
                                    _player_df_c, _ref_pop,
                                    player_label=_perf_player,
                                    ref_label=f"Moyenne {_ps}"
                                )
                                if not _comb_df.empty:
                                    fig_a = create_comparison_radar(
                                        _comb_df, _perf_player, f"Moyenne {_ps}",
                                        exclude_creativity=True)
                                    if fig_a:
                                      with MPL_LOCK:
                                        st.pyplot(fig_a, width="stretch"); plt.close(fig_a)
                                else:
                                    st.info("Colonnes insuffisantes pour la comparaison.")
                        else:
                            st.warning("Référentiel APL non disponible. Dépose les fichiers `Indiv_*.csv` dans Drive.")

            st.divider()
            st.markdown("#### 🎯 Rapport de match")
            if not _tac_files:
                st.info("Aucun fichier tactique trouvé dans `data/`.")
            else:
                _mrows = []
                # Matchs couverts uniquement par un export Bepro (pas de fichier Sportscode)
                try:
                    _bp_only = bepro_only_matches(_tac_files)
                except Exception as _e_bp:
                    _bp_only = []
                    _warn(f"Bepro : matchs sans Sportscode non chargés → {_e_bp}")
                for _tac in list(_tac_files) + _bp_only:
                    _s = _tac.get("saison",""); _sc = re.sub(r"20(\d{2})/20(\d{2})", r"\1/\2", _s) if _s else ""
                    _j = _tac.get("journee",""); _a = _tac.get("adversaire",""); _cp = _tac.get("competition","")
                    _pts = [p for p in [_sc, _cp, f"J{_j}" if _j else "", _a] if p]
                    if _tac.get("bepro_only") and _tac.get("date") is not None:
                        _pts.append(pd.Timestamp(_tac["date"]).strftime("%d/%m"))
                    _mrows.append({"display":" · ".join(_pts) if _pts else _tac.get("filename",""),
                                   "date":_tac.get("date"),"adversaire":_a,"journee":_j,"saison":_s,
                                   "tac_obj":_tac,"gps_label":""})
                _mrows.sort(key=lambda m:(
                    (m.get("tac_obj") or {}).get("competition","").lower(),
                    int(m["journee"]) if m.get("journee") and str(m["journee"]).isdigit() else 999,
                    (m.get("adversaire") or "").lower()))

                _cm, _cpj = st.columns([3,2])
                with _cm:
                    _sds = st.multiselect(
                        "Matchs", [m["display"] for m in _mrows],
                        default=[_mrows[-1]["display"]] if _mrows else [],
                        key="perf_match_sel"
                    )
                _srs = [m for m in _mrows if m["display"] in _sds]
                _dft = _srs[0]["tac_obj"].get("df") if _srs else None

                if _dft is not None:
                    _skip = {"START","PFC",""}
                    _adv_n = _srs[0].get("adversaire","")
                    if _adv_n: _skip.add(_adv_n)
                    _tplayers = [r for r in _dft["Row"].dropna().unique()
                                 if r not in _skip and not any(k in str(r) for k in ["Transition","Carton","def "])]                             if "Row" in _dft.columns else []

                    # Sauvetage : format d'export où "Row" ne contient que des libellés
                    # d'équipe (PFC/adversaire/Transition/Carton), les joueuses étant
                    # indiquées dans les colonnes de poste des lignes d'équipe plutôt que
                    # sur une ligne dédiée — cf. audit match AAS Sarcelles 26/27 (colonne
                    # Action entièrement vide dans ce format, donc pas de détail passes/
                    # tirs/duels par joueuse, mais au moins la composition et les données
                    # GPS individuelles restent affichables).
                    if not _tplayers and "Row" in _dft.columns:
                        _tac_posts = [c for c in POST_COLS if c in _dft.columns]
                        if _tac_posts:
                            _pfc_lbl = nettoyer_nom_equipe("PFC")
                            _lineup_rows = _dft[_dft["Row"].astype(str).apply(nettoyer_nom_equipe) == _pfc_lbl]
                            _lineup_players = set()
                            for _, _lrow in _lineup_rows.iterrows():
                                _lineup_players |= extract_lineup_from_row(_lrow, _tac_posts)
                            _tplayers = sorted(_lineup_players)

                    with _cpj:
                        _di = 0
                        if _perf_player:
                            _pn = normalize_str(_perf_player)
                            for _ii, _pp in enumerate(_tplayers):
                                if normalize_str(_pp)==_pn or _pn in normalize_str(_pp): _di=_ii; break

                        if role == ROLE_JOUEUSE:
                            _sp = _tplayers[_di] if _tplayers else None
                            if _sp:
                                st.markdown(f"**Joueuse :** {_sp}")
                            elif _tplayers:
                                st.info("Vous n'apparaissez pas dans ce fichier tactique.")
                        else:
                            _sp = st.selectbox("Joueuse", _tplayers, index=_di, key="perf_player_tac") if _tplayers else None

                    # ── Indicateurs à afficher + templates nommés (persistants) ──
                    _mr_templates = load_match_report_templates()
                    if "_match_report_indic_sel" not in st.session_state:
                        st.session_state["_match_report_indic_sel"] = list(MATCH_REPORT_ALL_INDICATORS)

                    with st.expander("🎛️ Indicateurs & templates"):
                        _mr_tpl_options = ["— Personnalisé —"] + sorted(_mr_templates.keys())
                        _mr_tpl_choice = st.selectbox("Template", _mr_tpl_options, key="match_report_tpl_sel")
                        if _mr_tpl_choice != "— Personnalisé —" and st.session_state.get("_match_report_tpl_applied") != _mr_tpl_choice:
                            _mr_tpl_sel = list(_mr_templates.get(_mr_tpl_choice, []))
                            st.session_state["_match_report_indic_sel"] = _mr_tpl_sel
                            for _mr_cat, _mr_items in MATCH_REPORT_INDICATORS.items():
                                st.session_state[f"match_report_indic_{_mr_cat}"] = [i for i in _mr_items if i in _mr_tpl_sel]
                            st.session_state["_match_report_tpl_applied"] = _mr_tpl_choice
                            st.rerun()

                        _mr_cur_sel = set(st.session_state["_match_report_indic_sel"])
                        _mr_new_sel = []
                        _mr_cat_cols = st.columns(len(MATCH_REPORT_INDICATORS))
                        for _mr_cc, (_mr_cat, _mr_items) in zip(_mr_cat_cols, MATCH_REPORT_INDICATORS.items()):
                            with _mr_cc:
                                _mr_picked = st.multiselect(
                                    _mr_cat, _mr_items,
                                    default=[i for i in _mr_items if i in _mr_cur_sel],
                                    key=f"match_report_indic_{_mr_cat}"
                                )
                                _mr_new_sel.extend(_mr_picked)
                        st.session_state["_match_report_indic_sel"] = _mr_new_sel

                        st.divider()
                        _mr_tc1, _mr_tc2 = st.columns([3, 1])
                        with _mr_tc1:
                            _mr_tpl_name = st.text_input("Nom du template", key="match_report_tpl_name")
                        with _mr_tc2:
                            st.markdown("<div style='height:1.75em'></div>", unsafe_allow_html=True)
                            if st.button("💾 Enregistrer", key="match_report_tpl_save", width="stretch"):
                                if _mr_tpl_name.strip():
                                    _mr_templates[_mr_tpl_name.strip()] = _mr_new_sel
                                    if save_match_report_templates(_mr_templates):
                                        st.success(f"Template « {_mr_tpl_name.strip()} » enregistré.")
                                        st.rerun()
                                    else:
                                        st.error("Échec de l'enregistrement.")
                                else:
                                    st.warning("Donne un nom au template avant d'enregistrer.")

                        if _mr_tpl_choice != "— Personnalisé —":
                            if st.button(f"🗑️ Supprimer « {_mr_tpl_choice} »", key="match_report_tpl_delete"):
                                _mr_templates.pop(_mr_tpl_choice, None)
                                save_match_report_templates(_mr_templates)
                                st.session_state.pop("_match_report_tpl_applied", None)
                                st.rerun()

                    _mr_selected_indicators = set(st.session_state["_match_report_indic_sel"])

                    if _sp:
                        _dft_agg, _gs, _mi = _aggregate_match_reports(_srs, _sp, _gps_match_df)
                        _pb64 = ""
                        try:
                            # Même repli que l'onglet Passerelles : l'index photos de la session
                            # n'existe pas quand la sync Drive a tourné en arrière-plan.
                            _pp2 = find_photo_for_player(_sp,
                                concordance=st.session_state.get("photo_concordance") or get_photo_concordance(),
                                photos_index=st.session_state.get("photos_index") or build_photos_index_local())
                            if _pp2 and os.path.exists(str(_pp2)):
                                import base64 as _b64x
                                _rawb = load_photo_bytes(str(_pp2))
                                if _rawb: _pb64 = "data:image/jpeg;base64," + _b64x.b64encode(_rawb).decode()
                        except Exception:
                            pass
                        _html = build_tactical_report_html(_dft_agg, _sp, gps_summary=_gs,
                            photo_b64=_pb64, match_info=_mi, selected_indicators=_mr_selected_indicators,
                            player_info=get_player_demographics(_sp),
                            kpi_scores=report_kpi_scores(st.session_state.get("pfc_kpi_all"), _sp, _srs, _gps_match_df),
                            temps_compo=get_compo_minutes(st.session_state.get("pfc_kpi_all"), _sp, _srs),
                            tactic_dfs=[r["tac_obj"].get("df") for r in _srs] if len(_srs) > 1 else None,
                            bepro_stats=_bepro_ok(get_bepro_stats_for_matches(_srs, _sp)))
                        _html_js = json.dumps(_html).replace('</script', '<\\/script')
                        _pjs = ('<script>function pr(){var w=window.open("","_blank","width=1200,height=900");'
                                'var _h=' + _html_js + ';'
                                'w.document.write(\'<!DOCTYPE html><html><head><meta charset="utf-8">\'+'
                                '\'<style>@page{size:A4 landscape;margin:0}body{margin:0;background:#0A2453}</style>\'+'
                                '\'</head><body>\'+_h+\'</body></html>\');'
                                'w.document.close();setTimeout(()=>w.print(),800);}</script>'
                                '<button onclick="pr()" style="background:#1FA8E0;color:#061A40;border:none;'
                                'border-radius:4px;padding:8px 18px;font-family:Oswald,sans-serif;'
                                'font-size:13px;font-weight:700;cursor:pointer;margin-bottom:10px;">'
                                '\U0001f5a8\ufe0f Imprimer / A4</button>')
                        st.iframe(_pjs, height=55)
                        st.iframe(_html, height=820)

    # ══════════════════════════════════
    # MONITORING — sélecteur de joueuse commun affiché une fois au-dessus des
    # onglets Séance, Semaine, Période, GPS Matchs, Charge, Paramètres.
    # _gr / _pgps restent définis (vides) pour les autres rubriques ; Objectifs
    # retombe alors sur son propre sélecteur.
    # ══════════════════════════════════
    _gr = pd.DataFrame()
    _pgps = None
    if rubrique == "Monitoring":
        if _gps_raw_df is not None and not _gps_raw_df.empty:
            _gr = ensure_date_column(_gps_raw_df)
            _all_gps_p = liste_effectif(_gr["Player"].dropna().astype(str).unique().tolist())

            # Résoudre le nom par défaut depuis le contrôle global
            _pgps_default = _pgps_name if _pgps_name in _all_gps_p else (
                next((p for p in _all_gps_p if nom_tokens(p) & nom_tokens(_perf_player or "")), None)
                if _perf_player else None
            ) or (_all_gps_p[0] if _all_gps_p else None)

            # Sélecteur joueuse — modifiable indépendamment du contrôle global
            _def_idx = _all_gps_p.index(_pgps_default) if _pgps_default in _all_gps_p else 0

            if role == ROLE_JOUEUSE:
                # Jamais de repli sur une autre joueuse (_all_gps_p[0]) ni de sélecteur
                _pgps = (_pgps_name if _pgps_name in _all_gps_p else next(
                    (p for p in _all_gps_p if nom_tokens(p) & nom_tokens(_perf_player or "")), None)
                    if _perf_player else None)
                if _pgps:
                    st.caption(f"Joueuse : **{_pgps}**")
                else:
                    st.info("Aucune donnée GPS trouvée pour ton profil.")
            elif _all_gps_p:
                _pgps = st.selectbox(
                    "Joueuse", _all_gps_p,
                    index=_def_idx,
                    key="perf_gps_player_sel"
                )

        (_st_seance, _st_semaine, _st_periode, _st_match, _st_charge, _st_params) = st.tabs([
            "🏃 Séance", "📅 Semaine", "🗓️ Période", "⚽ GPS Matchs", "⚖️ Charge", "⚙️ Paramètres",
        ])

    if rubrique == "Matchs":
        with _mat_eval:
            if role == ROLE_JOUEUSE:
                st.info("Accès réservé au staff.")
            else:
                # Sélecteur de joueuse propre à la page (« Toutes » par défaut)
                render_evaluation_page(user_profile, permissions, _saison_sel)

    # ── Objectifs (plan de développement individuel) ─────────────────────────
    # Le staff choisit, pour chaque joueuse, les indicateurs affichés parmi tous ceux qui
    # existent (union des plans de toutes les joueuses : load_objectifs_catalogue) — ce sont
    # les lignes `actif` de objectifs_joueuse. Il évalue ensuite la joueuse (1 à 5) : une
    # évaluation initiale à date libre, puis une par match. Chaque date est conservée
    # (objectifs_evaluations, evaluateur="coach") pour montrer l'évolution. La joueuse
    # s'auto-évalue de la même façon (date libre puis ses matchs) et ne voit que ses propres
    # notes ; le staff et les admins voient tout (staff, joueuse ou comparaison).
    if rubrique == "Objectifs":
        _obj_staff = role != ROLE_JOUEUSE
        _OBJ_COUL = {1: "#EF4444", 2: "#F4830A", 3: "#FFD700", 4: "#84CC16", 5: "#22C55E"}
        _OBJ_CATS = ("incontournable", "technique_tactique", "physique")

        if _obj_staff:
            _obj_liste = liste_effectif()
            _obj_def = next((p for p in _obj_liste if nom_tokens(p) & nom_tokens(_pgps_name or _perf_player or "")), None)
            _obj_sel = st.selectbox(
                "Joueuse", _obj_liste,
                index=_obj_liste.index(_obj_def) if _obj_def in _obj_liste else 0,
                key="objectifs_player_sel",
            ) if _obj_liste else None
        else:
            _obj_sel = next((p for p in liste_effectif(load_objectifs_joueuses())
                             if nom_tokens(p) & nom_tokens(_perf_player or "")), None)
            if _obj_sel:
                st.caption(f"Joueuse : **{_obj_sel}**")
            else:
                st.info("Aucun plan de développement disponible pour le moment.")

        if _obj_sel:
            _obj_df = load_objectifs_pour_joueuse(_obj_sel)
            _obj_postes_plan = ([p for p in _obj_df["poste"].dropna().astype(str).str.strip() if p]
                                if not _obj_df.empty else [])
            _obj_poste = (_obj_postes_plan[0] if _obj_postes_plan
                          else get_player_demographics(_obj_sel).get("poste1", ""))
            if _obj_poste:
                st.caption(f"Poste : **{_obj_poste}**")
            _obj_actifs = _obj_df[_obj_df["actif"].fillna(False).astype(bool)] if not _obj_df.empty else pd.DataFrame()
            _obj_hist = load_objectifs_historique(_obj_sel)
            if not _obj_hist.empty and not _obj_actifs.empty:
                _obj_hist = _obj_hist[_obj_hist["objectif_id"].isin(_obj_actifs["id"])]

            def _obj_badge(note):
                if note is None or pd.isna(note):
                    return "<span style='color:#5A7090;font-size:12px;'>—</span>"
                _n = int(round(float(note)))
                _c = _OBJ_COUL.get(_n, "#9FB8D8")
                return (f"<span style='display:inline-block;min-width:30px;text-align:center;background:{_c}22;"
                        f"color:{_c};border:1px solid {_c}55;border-radius:3px;padding:2px 6px;font-size:12px;"
                        f"font-weight:700;'>{_n}</span>")

            # ── 1. Choix des indicateurs (staff) ─────────────────────────────
            if _obj_staff:
                _obj_cat = load_objectifs_catalogue()
                with st.expander(f"☑️ Choisir les indicateurs suivis ({len(_obj_actifs)} sélectionnés)",
                                 expanded=_obj_actifs.empty):
                    if _obj_cat.empty:
                        st.caption("Aucun indicateur disponible (base de données indisponible ?).")
                    else:
                        _obj_coches_act = {(r["categorie"], normalize_str(r["objectif"])) for _, r in _obj_actifs.iterrows()}
                        # Filtre par poste : seuls les indicateurs des plans de ce poste sont proposés
                        # (poste de la joueuse par défaut).
                        _obj_postes = {}
                        for _ps in _obj_cat["postes"]:
                            for _p in _ps:
                                _obj_postes.setdefault(normalize_str(_p), _p)
                        _obj_postes_l = sorted(_obj_postes.values(), key=normalize_str)
                        _TOUS = "Tous les postes"
                        _obj_p_def = _obj_postes.get(normalize_str(_obj_poste))
                        _obj_p_sel = st.selectbox(
                            "Poste", _obj_postes_l + [_TOUS],
                            index=(_obj_postes_l.index(_obj_p_def) if _obj_p_def else len(_obj_postes_l)),
                            key=f"objectifs_poste_filtre_{_obj_sel}",
                        )
                        _obj_p_n = normalize_str(_obj_p_sel)
                        if _obj_p_sel == _TOUS:
                            _obj_vis = _obj_cat
                        else:
                            _obj_vis = _obj_cat[_obj_cat["postes"].apply(
                                lambda ps: not ps or any(normalize_str(p) == _obj_p_n for p in ps))]
                        _obj_vis_cles = set(zip(_obj_vis["categorie"], _obj_vis["cle"]))
                        _obj_hors = _obj_coches_act - _obj_vis_cles
                        with st.form(f"objectifs_selection_{_obj_sel}_{_obj_p_n}"):
                            st.caption("Cochez les indicateurs à faire apparaître pour cette joueuse.")
                            _obj_choix = {}
                            for _cat in _OBJ_CATS:
                                _c_df = _obj_vis[_obj_vis["categorie"] == _cat].sort_values("objectif")
                                if _c_df.empty:
                                    continue
                                _n_sel = sum(1 for k in _obj_coches_act if k[0] == _cat and k in _obj_vis_cles)
                                st.markdown(f"**{OBJECTIFS_CATEGORIE_LABELS[_cat]}** · {_n_sel} sélectionné(s)")
                                _cols = st.columns(2)
                                for _i, (_, _r) in enumerate(_c_df.iterrows()):
                                    _k = (_cat, _r["cle"])
                                    with _cols[_i % 2]:
                                        _obj_choix[_k] = st.checkbox(
                                            _r["objectif"], value=_k in _obj_coches_act,
                                            key=f"objsel_{_obj_sel}_{_cat}_{_r['cle']}",
                                        )
                            if _obj_hors:
                                st.caption(f"+ {len(_obj_hors)} indicateur(s) déjà sélectionné(s) d'un autre poste, conservé(s).")
                            if st.form_submit_button("💾 Enregistrer la sélection", type="primary"):
                                _err = enregistrer_selection_objectifs(
                                    _obj_sel, _obj_poste or ("" if _obj_p_sel == _TOUS else _obj_p_sel), _obj_df,
                                    _obj_hors | {k for k, v in _obj_choix.items() if v}, _obj_cat)
                                if _err:
                                    st.error(f"Enregistrement incomplet : {_err}")
                                else:
                                    st.rerun()

                # Nouvel objectif dans la famille choisie : ajouté au plan de la joueuse (coché)
                # et proposé ensuite pour le poste indiqué (ou tous les postes).
                with st.expander("➕ Créer un nouvel objectif"):
                    _obj_postes_new = sorted({p for ps in (_obj_cat["postes"] if not _obj_cat.empty else [])
                                              for p in ps} | ({_obj_poste} if _obj_poste else set()), key=normalize_str)
                    with st.form(f"objectifs_creation_{_obj_sel}", clear_on_submit=True):
                        _nc1, _nc2 = st.columns(2)
                        with _nc1:
                            _new_cat = st.selectbox("Famille", list(_OBJ_CATS),
                                                    format_func=lambda c: OBJECTIFS_CATEGORIE_LABELS[c])
                        with _nc2:
                            _new_p = st.selectbox(
                                "Poste concerné", _obj_postes_new + ["Tous les postes"],
                                index=_obj_postes_new.index(_obj_poste) if _obj_poste in _obj_postes_new else len(_obj_postes_new),
                            )
                        _new_txt = st.text_input("Objectif", placeholder="Ex. : Orienter ses contrôles vers l'avant")
                        st.caption("L'objectif est ajouté et sélectionné pour cette joueuse, puis proposé "
                                   "pour les autres joueuses du poste choisi.")
                        if st.form_submit_button("➕ Créer l'objectif", type="primary"):
                            if not _new_txt.strip():
                                st.warning("Saisissez le texte de l'objectif.")
                            else:
                                _err = creer_objectif(_obj_sel, "" if _new_p == "Tous les postes" else _new_p,
                                                      _new_cat, _new_txt, _obj_df, _obj_cat)
                                if _err:
                                    st.error(f"Création impossible : {_err}")
                                else:
                                    st.rerun()

            if _obj_actifs.empty:
                st.info("Aucun indicateur sélectionné pour cette joueuse." +
                        (" Cochez-en dans la liste ci-dessus." if _obj_staff else ""))
            else:
                # ── 2. Évolution ─────────────────────────────────────────────
                # Staff / admin : notes staff, auto-évaluations ou les deux (comparaison).
                # Joueuse : uniquement ses propres notes.
                _OBJ_SRC = {"coach": "Staff", "joueuse": "Joueuse"}
                if _obj_staff:
                    _obj_vue = st.radio("Notes affichées", ["Comparaison", "Staff", "Joueuse"], horizontal=True,
                                        key=f"objectifs_vue_{_obj_sel}")
                    _obj_srcs = {"Comparaison": ["coach", "joueuse"], "Staff": ["coach"], "Joueuse": ["joueuse"]}[_obj_vue]
                else:
                    _obj_srcs = ["joueuse"]
                _obj_h = (_obj_hist[_obj_hist["evaluateur"].isin(_obj_srcs)]
                          if not _obj_hist.empty else _obj_hist)
                _obj_dates = []
                if not _obj_h.empty:
                    _lbls = {}
                    for _, _r in _obj_h.sort_values("match_date").iterrows():
                        # libellé du match de préférence à « Évaluation »/« Auto-évaluation »
                        if _r["match_date"] not in _lbls or str(_r.get("match_label") or "").startswith("Match"):
                            _lbls[_r["match_date"]] = _r.get("match_label") or ""
                    _obj_dates = sorted(_lbls.items())
                _obj_notes = ({(r["objectif_id"], r["match_date"], r["evaluateur"]): r["note"] for _, r in _obj_h.iterrows()}
                              if not _obj_h.empty else {})
                _cmp = len(_obj_srcs) == 2

                st.markdown("**📈 Évolution**" if _obj_dates else "**🎯 Indicateurs suivis**")
                if _cmp and _obj_dates:
                    st.caption("Dans chaque case : note du staff à gauche (pleine), auto-évaluation de la joueuse "
                               "à droite (contour). Tendance calculée sur les notes du staff.")

                def _obj_badge_j(note):  # auto-évaluation : badge en contour
                    if note is None or pd.isna(note):
                        return "<span style='color:#5A7090;font-size:12px;'>—</span>"
                    _n = int(round(float(note)))
                    _c = _OBJ_COUL.get(_n, "#9FB8D8")
                    return (f"<span style='display:inline-block;min-width:30px;text-align:center;background:transparent;"
                            f"color:{_c};border:1px dashed {_c};border-radius:3px;padding:1px 6px;font-size:12px;"
                            f"font-weight:700;'>{_n}</span>")

                def _obj_cell(oid, d):
                    if _cmp:
                        return (f"{_obj_badge(_obj_notes.get((oid, d, 'coach')))}&nbsp;"
                                f"{_obj_badge_j(_obj_notes.get((oid, d, 'joueuse')))}")
                    _src = _obj_srcs[0]
                    return (_obj_badge if _src == "coach" else _obj_badge_j)(_obj_notes.get((oid, d, _src)))

                _src_tend = "coach" if "coach" in _obj_srcs else "joueuse"
                _th = "padding:6px 8px;color:#9FB8D8;font-size:11px;font-weight:600;text-align:center;white-space:nowrap;"
                _td = "padding:5px 8px;text-align:center;white-space:nowrap;border-top:1px solid #1A3A6A;"
                _h = ["<div style='overflow-x:auto;'><table style='border-collapse:collapse;width:100%;'><tr>",
                      f"<th style='{_th}text-align:left;'>Indicateur</th>"]
                for _d, _lbl in _obj_dates:
                    _h.append(f"<th style='{_th}' title='{_esc(str(_lbl or ''))}'>"
                              f"{pd.Timestamp(_d).strftime('%d/%m/%y')}<br>"
                              f"<span style='font-weight:400;color:#6F8AAE;'>{_esc(str(_lbl or '')[:22])}</span></th>")
                if len(_obj_dates) >= 2:
                    _h.append(f"<th style='{_th}'>Tendance</th>")
                _h.append("</tr>")
                for _cat in _OBJ_CATS:
                    _c_act = _obj_actifs[_obj_actifs["categorie"] == _cat]
                    if _c_act.empty:
                        continue
                    _h.append(f"<tr><td colspan='{len(_obj_dates) + 2}' style='padding:10px 8px 4px;color:#1FA8E0;"
                              f"font-weight:700;font-size:13px;'>{OBJECTIFS_CATEGORIE_LABELS[_cat]}</td></tr>")
                    for _, _r in _c_act.iterrows():
                        _sl = _r.get("statut_label")
                        _st = _r.get("statut")
                        _gantt = ""
                        if _obj_staff and _cat == "incontournable" and (_sl or (_st is not None and not pd.isna(_st))):
                            _gantt = (f" <span style='color:#6F8AAE;font-size:11px;'>(plan : "
                                      f"{_esc(str(_sl)) if _sl else str(int(_st)) + '/5'})</span>")
                        _h.append(f"<tr><td style='{_td}text-align:left;white-space:normal;color:#C8D8E8;font-size:13px;'>"
                                  f"{_esc(str(_r['objectif']))}{_gantt}</td>")
                        for _d, _ in _obj_dates:
                            _h.append(f"<td style='{_td}'>{_obj_cell(_r['id'], _d)}</td>")
                        if len(_obj_dates) >= 2:
                            _vv = [v for v in (_obj_notes.get((_r["id"], _d, _src_tend)) for _d, _ in _obj_dates)
                                   if v is not None and not pd.isna(v)]
                            if len(_vv) >= 2:
                                _dv = float(_vv[-1]) - float(_vv[0])
                                _tr = ("<span style='color:#22C55E;'>▲ +%g</span>" % _dv if _dv > 0 else
                                       "<span style='color:#EF4444;'>▼ %g</span>" % _dv if _dv < 0 else
                                       "<span style='color:#9FB8D8;'>=</span>")
                            else:
                                _tr = "<span style='color:#5A7090;'>—</span>"
                            _h.append(f"<td style='{_td}font-size:12px;font-weight:700;'>{_tr}</td>")
                        _h.append("</tr>")
                _h.append("</table></div>")
                st.markdown("".join(_h), unsafe_allow_html=True)

                # Courbe : moyenne par catégorie à chaque évaluation (pointillés = auto-évaluation)
                if len(_obj_dates) >= 2:
                    _m = _obj_h.merge(_obj_actifs[["id", "categorie"]], left_on="objectif_id", right_on="id")
                    _m = _m.groupby(["match_date", "categorie", "evaluateur"], as_index=False)["note"].mean()
                    _fig = go.Figure()
                    _cc = {"incontournable": "#FFD700", "technique_tactique": "#1FA8E0", "physique": "#22C55E"}
                    for _src in _obj_srcs:
                        for _cat in _OBJ_CATS:
                            _s = _m[(_m["categorie"] == _cat) & (_m["evaluateur"] == _src)].sort_values("match_date")
                            if _s.empty:
                                continue
                            _nm = OBJECTIFS_CATEGORIE_LABELS[_cat].split(" ", 1)[1]
                            _fig.add_trace(go.Scatter(
                                x=pd.to_datetime(_s["match_date"]), y=_s["note"], mode="lines+markers",
                                name=f"{_nm} ({_OBJ_SRC[_src]})" if _cmp else _nm,
                                line=dict(color=_cc[_cat], width=2, dash="dot" if _src == "joueuse" else "solid"),
                                hovertemplate="%{x|%d/%m/%y} : %{y:.1f}/5<extra></extra>"))
                    _fig.update_layout(height=280, margin=dict(l=10, r=10, t=10, b=10),
                                       paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                                       font=dict(color="#C8D8E8"), yaxis=dict(range=[0.5, 5.5], dtick=1, gridcolor="#1A3A6A"),
                                       xaxis=dict(gridcolor="#1A3A6A", tickformat="%d/%m"),
                                       legend=dict(orientation="h", y=-0.2))
                    st.plotly_chart(_fig, width="stretch", config={"displayModeBar": False})

                # ── Admin : liste des saisies (staff et joueuse) avec suppression ──
                if role == ROLE_ADMIN:
                    _obj_all = load_objectifs_historique(_obj_sel)
                    with st.expander(f"🗂️ Saisies enregistrées ({0 if _obj_all.empty else _obj_all.groupby(['match_date', 'evaluateur']).ngroups})"):
                        if _obj_all.empty:
                            st.caption("Aucune saisie pour cette joueuse.")
                        else:
                            _grp = (_obj_all.groupby(["match_date", "evaluateur"], as_index=False)
                                    .agg(libelle=("match_label", "last"), par=("evaluateur_nom", "last"),
                                         n=("note", "size"))
                                    .sort_values(["match_date", "evaluateur"], ascending=[False, True]))
                            _pend = st.session_state.get("_objectifs_suppr_attente")
                            for _, _g in _grp.iterrows():
                                _cle = (_obj_sel, _g["match_date"], _g["evaluateur"])
                                _c1, _c2 = st.columns([4, 1.4])
                                with _c1:
                                    st.markdown(
                                        f"**{pd.Timestamp(_g['match_date']).strftime('%d/%m/%y')}** · "
                                        f"{'Staff' if _g['evaluateur'] == 'coach' else 'Joueuse'} · "
                                        f"{_esc(str(_g['libelle'] or ''))} · {int(_g['n'])} note(s)"
                                        + (f" · saisi par {_esc(str(_g['par']))}" if _g["par"] else ""))
                                with _c2:
                                    _k = f"objectifs_adm_{_g['match_date']}_{_g['evaluateur']}"
                                    if _pend == _cle:
                                        if st.button("Confirmer", key=_k + "_ok", type="primary", width="stretch"):
                                            supprimer_evaluation_objectifs(_obj_sel, _g["match_date"], _g["evaluateur"])
                                            st.session_state.pop("_objectifs_suppr_attente", None)
                                            st.rerun()
                                        if st.button("Annuler", key=_k + "_no", width="stretch"):
                                            st.session_state.pop("_objectifs_suppr_attente", None)
                                            st.rerun()
                                    elif st.button("🗑️ Supprimer", key=_k, width="stretch"):
                                        st.session_state["_objectifs_suppr_attente"] = _cle
                                        st.rerun()
                            st.caption("La suppression est définitive.")

                # ── 3. Évaluation : staff (coach) ou auto-évaluation (joueuse) ─
                _obj_role_eval = "coach" if _obj_staff else "joueuse"
                st.divider()
                st.markdown("**📝 Évaluer la joueuse**" if _obj_staff else "**📝 M'auto-évaluer**")
                try:
                    _obj_bp = bepro_only_matches(_tac_files)
                except Exception:
                    _obj_bp = []
                _obj_matchs, _vus = [], set()
                for _t in sorted((t for t in list(_tac_files) + _obj_bp if t.get("date") is not None),
                                 key=lambda t: t["date"], reverse=True):
                    _dt = pd.Timestamp(_t["date"]).date()
                    if _dt in _vus:
                        continue
                    _vus.add(_dt)
                    _lib = " · ".join(x for x in [_t.get("competition", ""), _t.get("adversaire", "")] if x) or _t.get("label", "")
                    _obj_matchs.append((f"{_dt.strftime('%d/%m/%y')} · {_lib}", _dt, f"Match · {_t.get('adversaire') or _lib}"))
                # Matchs couverts seulement par le GPS (sans fichier tactique ni Bepro)
                if isinstance(_gps_match_df, pd.DataFrame) and not _gps_match_df.empty and "DATE" in _gps_match_df.columns:
                    _gm = _gps_match_df.assign(_d=pd.to_datetime(_gps_match_df["DATE"], errors="coerce", dayfirst=True).dt.date)
                    for _dt, _g in _gm.dropna(subset=["_d"]).groupby("_d"):
                        if _dt in _vus:
                            continue
                        _vus.add(_dt)
                        _adv = (str(_g["__adversaire"].dropna().iloc[0]) if "__adversaire" in _g.columns
                                and _g["__adversaire"].notna().any() else "")
                        _obj_matchs.append((f"{_dt.strftime('%d/%m/%y')} · {_adv or 'Match'}", _dt, f"Match · {_adv}" if _adv else "Match"))
                    _obj_matchs.sort(key=lambda m: m[1], reverse=True)

                # Seulement les matchs que la joueuse a joués (stats de match ou GPS match), pour le
                # staff comme pour elle : une joueuse sans données de match (ex. en séniors) n'a que
                # la date libre, pas les matchs U19.
                _joues = set()
                _cible = canon_joueuse(_obj_sel)
                for _src_df, _col in ((pfc_kpi_all, "Date"), (_gps_match_df, "DATE")):
                    if isinstance(_src_df, pd.DataFrame) and not _src_df.empty and {"Player", _col} <= set(_src_df.columns):
                        _pm = _src_df[_src_df["Player"].astype(str).map(
                            lambda n: canon_joueuse(n) == _cible or nom_tokens(n) == nom_tokens(_obj_sel))]
                        _joues |= set(pd.to_datetime(_pm[_col], errors="coerce", dayfirst=(_col == "DATE")).dt.date.dropna())
                _obj_matchs = [m for m in _obj_matchs if m[1] in _joues]

                _modes = ["Après un match", "Date libre"]
                _mes_dates = (_obj_hist[_obj_hist["evaluateur"] == _obj_role_eval]["match_date"].unique().tolist()
                              if not _obj_hist.empty else [])
                _mode = st.radio("Type d'évaluation", _modes, horizontal=True,
                                 index=1 if not _mes_dates or not _obj_matchs else 0,
                                 key=f"objectifs_mode_{_obj_sel}_{_obj_role_eval}")
                if _mode == "Date libre":
                    st.caption("Date libre : à utiliser en début de phase d'objectifs.")
                    _ed = st.date_input("Date", value=date.today(), format="DD/MM/YYYY",
                                        key=f"objectifs_date_{_obj_sel}_{_obj_role_eval}")
                    _premiere = not _mes_dates or min(_mes_dates) >= _ed.isoformat()
                    _el = ("Évaluation initiale" if _premiere else "Évaluation") if _obj_staff else \
                          ("Auto-évaluation initiale" if _premiere else "Auto-évaluation")
                elif _obj_matchs:
                    _ms = st.selectbox("Match", [m[0] for m in _obj_matchs], key=f"objectifs_match_{_obj_sel}_{_obj_role_eval}")
                    _, _ed, _el = next(m for m in _obj_matchs if m[0] == _ms)
                else:
                    _ed = None
                    st.caption("Aucun match trouvé pour cette joueuse (statistiques de match ou GPS match) : "
                               "utilisez « Date libre ».")

                if _ed is not None:
                    _ed_iso = _ed.isoformat()
                    _deja = ({r["objectif_id"]: r["note"] for _, r in _obj_hist[
                        (_obj_hist["evaluateur"] == _obj_role_eval) & (_obj_hist["match_date"] == _ed_iso)].iterrows()}
                        if not _obj_hist.empty else {})
                    if _deja:
                        st.caption(f"Une évaluation existe déjà le {_ed.strftime('%d/%m/%y')} : "
                                   "l'enregistrer à nouveau la remplace.")
                    with st.form(f"objectifs_eval_{_obj_sel}_{_ed_iso}_{_obj_role_eval}"):
                        _notes = {}
                        for _cat in _OBJ_CATS:
                            _c_act = _obj_actifs[_obj_actifs["categorie"] == _cat]
                            if _c_act.empty:
                                continue
                            st.markdown(f"**{OBJECTIFS_CATEGORIE_LABELS[_cat]}**")
                            for _, _r in _c_act.iterrows():
                                _v0 = _deja.get(_r["id"])
                                _notes[_r["id"]] = st.select_slider(
                                    _r["objectif"], options=["—", 1, 2, 3, 4, 5],
                                    value=int(_v0) if _v0 is not None and not pd.isna(_v0) else "—",
                                    key=f"objectifs_note_{_obj_sel}_{_ed_iso}_{_obj_role_eval}_{_r['id']}",
                                )
                        st.caption("« — » = indicateur non évalué ce jour-là.")
                        if st.form_submit_button("💾 Enregistrer l'évaluation" if _obj_staff else "💾 Enregistrer mon auto-évaluation",
                                                 type="primary"):
                            _a_ecrire = {k: v for k, v in _notes.items() if v != "—"}
                            if not _a_ecrire:
                                st.warning("Aucune note saisie.")
                            else:
                                if _deja:  # remplace l'évaluation de ce jour (y compris notes retirées)
                                    supprimer_evaluation_objectifs(_obj_sel, _ed_iso, _obj_role_eval)
                                if save_objectifs_evaluations(_a_ecrire, _obj_sel, _ed_iso, _el, _obj_role_eval, user_profile):
                                    st.rerun()
                                else:
                                    st.error("Enregistrement impossible (base de données indisponible ?).")
                    if _deja and st.button(f"🗑️ Supprimer l'évaluation du {_ed.strftime('%d/%m/%y')}",
                                           key=f"objectifs_suppr_{_obj_sel}_{_ed_iso}_{_obj_role_eval}"):
                        supprimer_evaluation_objectifs(_obj_sel, _ed_iso, _obj_role_eval)
                        st.rerun()

    # ── Séances (méthodologie Emma : cartes par catégorie + profil en
    # barres vs moyenne équipe) — remplace les anciens onglets
    # Brutes/Global/Microcycle. Si _pgps est vide (pas de données GPS ou
    # pas de joueuse résolue), les checks internes affichent déjà les
    # messages "aucune donnée" appropriés.
    # ── Séance / Semaine / Période : onglets des vues U19 de l'app d'Emma (suivi_gps.py),
    # alimentés par les GPS locaux ; liste des joueuses = Gestion → Fiches joueuses.
    if rubrique == "Monitoring":
        import suivi_gps as _sv
        from gps_compilation import sous_ensemble_flou as _sv_sef
        _sv_df = _sv.construire_donnees_suivi(_gps_raw_df if _gps_raw_df is not None else pd.DataFrame(),
                                              _gps_match_df if _gps_match_df is not None else pd.DataFrame())
        _sv_cle = ("_sv_noms_gestion", _EFF_MEMO.get("mtime"), st.session_state.get("selected_saison"))
        if st.session_state.get("_sv_noms_cle") != _sv_cle:
            st.session_state["_sv_noms_gestion"] = liste_effectif()
            st.session_state["_sv_noms_cle"] = _sv_cle
        _sv_roster = _sv.rattacher_roster(st.session_state["_sv_noms_gestion"], _sv_df, nettoyer_nom_joueuse, _sv_sef)
        _sv_defaut = _sv.rattacher_roster([_pgps], _sv_df, nettoyer_nom_joueuse, _sv_sef).get(_pgps) if _pgps else None
        _sv_fixe = None
        if role == ROLE_JOUEUSE:
            # Profil joueuse : vue individuelle seule, sur elle-même (pas de vue équipe).
            _sv_moi = player_name or _pgps or ""
            _sv_fixe = (_sv_moi, _sv.rattacher_roster([_sv_moi], _sv_df, nettoyer_nom_joueuse, _sv_sef).get(_sv_moi))
        for _sv_tab, _sv_onglet in ((_st_seance, "seance"), (_st_semaine, "semaine"), (_st_periode, "periode")):
            with _sv_tab:
                _sv.render_onglet(_sv_onglet, _sv_df, _sv_roster, joueuse_fixe=_sv_fixe, defaut=_sv_defaut)

        with _st_match:
                        # ── Données GPS match pour la joueuse ─────────────────
                        _gm_df = _gps_match_df.copy() if _gps_match_df is not None and not _gps_match_df.empty else pd.DataFrame()

                        if _gm_df.empty or "Player" not in _gm_df.columns:
                            st.info("Aucune donnée GPS match disponible.")
                        else:
                            # Filtrer sur la joueuse sélectionnée
                            _gm_player = _gm_df[
                                _gm_df["Player"].astype(str).apply(nettoyer_nom_joueuse) == nettoyer_nom_joueuse(_pgps)
                            ].copy()

                            if _gm_player.empty:
                                st.info(f"Aucune donnée GPS match pour **{_pgps}**.")
                            else:
                                _gm_player = ensure_date_column(_gm_player)

                                # ── Construire les labels de matchs ────────────
                                def _match_label_short(row):
                                    parts = []
                                    if "__match_label" in row and pd.notna(row["__match_label"]):
                                        return str(row["__match_label"])
                                    if "__journee" in row and pd.notna(row["__journee"]):
                                        parts.append(f"J{row['__journee']}")
                                    if "__adversaire" in row and pd.notna(row["__adversaire"]):
                                        parts.append(str(row["__adversaire"]))
                                    if "DATE" in row and pd.notna(row["DATE"]):
                                        parts.append(pd.Timestamp(row["DATE"]).strftime("%d/%m"))
                                    return " · ".join(parts) if parts else "Match inconnu"

                                _gm_player["_label"] = _gm_player.apply(_match_label_short, axis=1)

                                # Dédoublonner par label (garder ligne avec distance max)
                                if "Distance (m)" in _gm_player.columns:
                                    _gm_player = (
                                        _gm_player
                                        .sort_values("Distance (m)", ascending=False)
                                        .drop_duplicates(subset=["_label"])
                                        .sort_values("DATE", ascending=True)
                                    )
                                else:
                                    _gm_player = _gm_player.drop_duplicates(subset=["_label"])

                                _all_labels = _gm_player["_label"].tolist()

                                # ── Sélection des matchs ───────────────────────
                                _sel_labels = st.multiselect(
                                    "Sélectionner un ou plusieurs matchs",
                                    options=_all_labels,
                                    default=_all_labels[-3:] if len(_all_labels) >= 3 else _all_labels,
                                    key="perf_gps_match_sel"
                                )

                                if not _sel_labels:
                                    # Aucune sélection → visuel global habituel
                                    _render_gps_match_tab(_gps_match_df, _pgps, permissions,
                                                          user_profile, tactical_files=get_tactical_files())
                                else:
                                    _gm_sel = _gm_player[_gm_player["_label"].isin(_sel_labels)].copy()

                                    # ── KPI cols disponibles ───────────────────
                                    _KPI_DEFS = [
                                        ("Distance (m)",              "Distance",      "m",    "sum"),
                                        ("Distance HID (>13 km/h)",   "HID >13km/h",  "m",    "sum"),
                                        ("Distance HID (>19 km/h)",   "HID >19km/h",  "m",    "sum"),
                                        ("Vitesse max (km/h)",         "Vmax",          "km/h", "max"),
                                        ("Sprints_23",                 "Sprints >23",   "nb",   "sum"),
                                        ("Sprints_25",                 "Sprints >25",   "nb",   "sum"),
                                        ("Acc_2",                      "Acc >2m/s²",   "nb",   "sum"),
                                        ("Dec_2",                      "Déc >2m/s²",   "nb",   "sum"),
                                        ("#accel/decel",               "Acc/Déc tot.", "nb",   "sum"),
                                        ("Acc_max",                    "Acc. max",      "m/s²", "max"),
                                        ("Durée_min",                  "Temps joué",   "min",  "sum"),
                                        ("V_0_7",                      "0-7 km/h",     "m",    "sum"),
                                        ("V_7_13",                     "7-13 km/h",    "m",    "sum"),
                                        ("V_13_15",                    "13-15 km/h",   "m",    "sum"),
                                        ("V_15_19",                    "15-19 km/h",   "m",    "sum"),
                                        ("V_19_23",                    "19-23 km/h",   "m",    "sum"),
                                        ("V_23_25",                    "23-25 km/h",   "m",    "sum"),
                                        ("V_sup25",                    ">25 km/h",     "m",    "sum"),
                                    ]
                                    _avail_kpis = [(col, lbl, unit, agg)
                                                   for col, lbl, unit, agg in _KPI_DEFS
                                                   if col in _gm_sel.columns]

                                    # ── Si 1 match : visuel complet ────────────
                                    if len(_sel_labels) == 1:
                                        _row = _gm_sel.iloc[0]

                                        # ── Calcul des moyennes individuelles ──────
                                        # (sur tous les matchs GPS de la joueuse, hors match sélectionné)
                                        _avg = {}
                                        for _ac in ["Distance (m)", "Distance HID (>13 km/h)",
                                                    "Distance HID (>19 km/h)", "Vitesse max (km/h)",
                                                    "Sprints_23", "#accel/decel", "Durée_min",
                                                    "Acc_2", "Acc_3", "Dec_2", "Dec_3", "Acc_max"]:
                                            if _ac in _gm_player.columns:
                                                _vals_all = pd.to_numeric(_gm_player[_ac], errors="coerce").dropna()
                                                _avg[_ac] = _vals_all.mean() if len(_vals_all) > 0 else None

                                        def _num(col):
                                            return pd.to_numeric(_row.get(col), errors="coerce")

                                        def _delta(col, pct=False, higher_is_better=True):
                                            """Retourne (delta_str, couleur) vs moyenne individuelle."""
                                            v = _num(col); m = _avg.get(col)
                                            if pd.isna(v) or m is None or m == 0:
                                                return "", "off"
                                            d = v - m
                                            if pct:
                                                d_str = f"{'+' if d>=0 else ''}{d:.1f} pts"
                                            else:
                                                d_str = f"{'+' if d>=0 else ''}{d:.0f}"
                                            good = (d >= 0) == higher_is_better
                                            return d_str, "up" if good else "dn"

                                        # ── Valeurs relatives HID ──────────────────
                                        _dist = _num("Distance (m)")
                                        _hid13 = _num("Distance HID (>13 km/h)")
                                        _hid19 = _num("Distance HID (>19 km/h)")
                                        _hid13_pct = round(_hid13 / _dist * 100, 1) if pd.notna(_hid13) and pd.notna(_dist) and _dist > 0 else None
                                        _hid19_pct = round(_hid19 / _dist * 100, 1) if pd.notna(_hid19) and pd.notna(_dist) and _dist > 0 else None

                                        # Moyennes relatives HID
                                        _avg_hid13_pct, _avg_hid19_pct = None, None
                                        if _avg.get("Distance (m)") and _avg.get("Distance HID (>13 km/h)"):
                                            _avg_hid13_pct = _avg["Distance HID (>13 km/h)"] / _avg["Distance (m)"] * 100
                                        if _avg.get("Distance (m)") and _avg.get("Distance HID (>19 km/h)"):
                                            _avg_hid19_pct = _avg["Distance HID (>19 km/h)"] / _avg["Distance (m)"] * 100

                                        def _delta_pct_rel(val, avg):
                                            if val is None or avg is None: return "", "off"
                                            d = val - avg
                                            s = f"{'+' if d>=0 else ''}{d:.1f} pts vs moy."
                                            return s, "up" if d >= 0 else "dn"

                                        # ── En-tête match ──────────────────────────
                                        _tps = _num("Durée_min")
                                        _h1, _h2 = st.columns([3,1])
                                        with _h1:
                                            st.markdown(f"**{_sel_labels[0]}**")
                                        with _h2:
                                            if pd.notna(_tps):
                                                st.markdown(
                                                    f"<span style='background:var(--color-background-success);"
                                                    f"color:var(--color-text-success);font-size:12px;"
                                                    f"font-weight:500;padding:3px 10px;border-radius:20px'>"
                                                    f"{_tps:.0f} min jouées</span>",
                                                    unsafe_allow_html=True
                                                )

                                        # ── 5 KPIs principaux ──────────────────────
                                        _kpi5_cols = st.columns(5)
                                        _kpi_defs_main = [
                                            ("Distance (m)",            "Distance",      "m",    False),
                                            ("hid13_pct",               "HID >13 km/h", "% dist", False),
                                            ("hid19_pct",               "HID >19 km/h", "% dist", False),
                                            ("Vitesse max (km/h)",       "Vmax",          "km/h",  False),
                                            ("Sprints_23",               "Sprints >23",  "nb",    False),
                                        ]
                                        for _ci2, (col, lbl, unit, _) in enumerate(_kpi_defs_main):
                                            with _kpi5_cols[_ci2]:
                                                if col == "hid13_pct":
                                                    _v = _hid13_pct
                                                    _vfmt = f"{_v:.1f}" if _v is not None else "—"
                                                    _dsub = f"{_hid13:.0f} m" if pd.notna(_hid13) else ""
                                                    _d, _dc = _delta_pct_rel(_hid13_pct, _avg_hid13_pct)
                                                elif col == "hid19_pct":
                                                    _v = _hid19_pct
                                                    _vfmt = f"{_v:.1f}" if _v is not None else "—"
                                                    _dsub = f"{_hid19:.0f} m" if pd.notna(_hid19) else ""
                                                    _d, _dc = _delta_pct_rel(_hid19_pct, _avg_hid19_pct)
                                                elif col == "Distance (m)":
                                                    _v = _num(col)
                                                    _vfmt = f"{_v:,.0f}".replace(",", " ") if pd.notna(_v) else "—"
                                                    _dsub = ""
                                                    _d, _dc = _delta(col)
                                                    _d = f"{_d} m" if _d else ""
                                                else:
                                                    _v = _num(col)
                                                    _vfmt = f"{_v:.1f}" if pd.notna(_v) else "—"
                                                    _dsub = ""
                                                    _d, _dc = _delta(col)
                                                    _d = f"{_d} {unit}" if _d else ""

                                                _arrow = "↑" if _dc == "up" else ("↓" if _dc == "dn" else "")
                                                _color = ("var(--color-text-success)" if _dc == "up"
                                                          else ("var(--color-text-danger)" if _dc == "dn"
                                                                else "var(--color-text-tertiary)"))
                                                st.markdown(
                                                    f"<div style='background:var(--color-background-secondary);"
                                                    f"border-radius:8px;padding:12px 14px'>"
                                                    f"<div style='font-size:11px;color:var(--color-text-tertiary);margin-bottom:4px'>{lbl}</div>"
                                                    f"<div style='font-size:22px;font-weight:500;line-height:1;color:var(--color-text-primary)'>{_vfmt}</div>"
                                                    f"<div style='font-size:11px;color:var(--color-text-secondary);margin-top:3px'>{unit}</div>"
                                                    + (f"<div style='font-size:10px;color:var(--color-text-tertiary);margin-top:2px'>{_dsub}</div>" if _dsub else "")
                                                    + (f"<div style='font-size:11px;margin-top:4px;color:{_color}'>{_arrow} {_d}</div>" if _d else "")
                                                    + "</div>",
                                                    unsafe_allow_html=True
                                                )

                                        st.markdown("<div style='height:12px'></div>", unsafe_allow_html=True)

                                        # ── Plages de vitesse ──────────────────────
                                        _speed_cols = [("V_0_7","0–7","#5F5E5A"),
                                                       ("V_7_13","7–13","#5F5E5A"),
                                                       ("V_13_15","13–15","#378ADD"),
                                                       ("V_15_19","15–19","#378ADD"),
                                                       ("V_19_23","19–23","#EF9F27"),
                                                       ("V_23_25","23–25","#E24B4A"),
                                                       ("V_sup25",">25","#E24B4A")]
                                        _sp_avail = [(c,l,col) for c,l,col in _speed_cols if c in _gm_sel.columns]
                                        if _sp_avail:
                                          with MPL_LOCK:
                                            import matplotlib.pyplot as _plt_m
                                            _sp_vals = [pd.to_numeric(_row.get(c), errors="coerce") for c,_,_ in _sp_avail]
                                            _sp_max = max([v for v in _sp_vals if pd.notna(v)] or [1])
                                            _sp_labels_c = [l for _,l,_ in _sp_avail]
                                            _sp_colors = [col for _,_,col in _sp_avail]
                                            _fig_sp, _ax_sp = _plt_m.subplots(figsize=(8, 2.8))
                                            _fig_sp.patch.set_facecolor("#061A40")
                                            _ax_sp.set_facecolor("#0E2B5E")
                                            _bars = _ax_sp.bar(_sp_labels_c, _sp_vals,
                                                               color=_sp_colors, alpha=0.85, width=0.6)
                                            for _b, _v in zip(_bars, _sp_vals):
                                                if pd.notna(_v) and _v > 0:
                                                    _ax_sp.text(_b.get_x()+_b.get_width()/2,
                                                                _b.get_height()+_sp_max*0.02,
                                                                f"{_v:.0f}", ha="center", va="bottom",
                                                                color="#C8D8E8", fontsize=8)
                                            _ax_sp.set_ylabel("Distance (m)", color="#9FB8D8", fontsize=9)
                                            _ax_sp.set_xlabel("Plage de vitesse (km/h)", color="#9FB8D8", fontsize=9)
                                            _ax_sp.tick_params(colors="#C8D8E8", labelsize=8)
                                            for spine in _ax_sp.spines.values():
                                                spine.set_edgecolor("#2A4A7A")
                                            _fig_sp.tight_layout()
                                            st.markdown("##### Répartition par plage de vitesse")
                                            st.pyplot(_fig_sp, width="stretch")
                                            _plt_m.close(_fig_sp)

                                        # ── 2 panneaux : acc/déc + HID ────────────
                                        _pc1, _pc2 = st.columns(2)

                                        def _effort_bar(label, val, max_val, color, fmt="{:.0f}"):
                                            pct = min(int(val/max_val*100), 100) if max_val and pd.notna(val) and val > 0 else 0
                                            vstr = fmt.format(val) if pd.notna(val) else "—"
                                            st.markdown(
                                                f"<div style='display:flex;align-items:center;gap:8px;margin-bottom:8px'>"
                                                f"<span style='font-size:12px;color:var(--color-text-secondary);width:90px;flex-shrink:0'>{label}</span>"
                                                f"<div style='flex:1;height:6px;background:var(--color-border-tertiary);border-radius:3px;overflow:hidden'>"
                                                f"<div style='width:{pct}%;height:6px;background:{color};border-radius:3px'></div></div>"
                                                f"<span style='font-size:12px;font-weight:500;color:var(--color-text-primary);min-width:46px;text-align:right'>{vstr}</span>"
                                                f"</div>",
                                                unsafe_allow_html=True
                                            )

                                        with _pc1:
                                            st.markdown(
                                                "<div style='background:var(--color-background-secondary);"
                                                "border-radius:8px;padding:12px'>",
                                                unsafe_allow_html=True)
                                            st.markdown("<div style='font-size:11px;font-weight:500;color:var(--color-text-secondary);"
                                                        "text-transform:uppercase;letter-spacing:.07em;margin-bottom:10px'>"
                                                        "Accélérations / décélérations</div>", unsafe_allow_html=True)
                                            _max_acc = max([pd.to_numeric(_row.get(c), errors="coerce")
                                                            for c in ["Acc_2","Dec_2","#accel/decel"]
                                                            if c in _gm_sel.columns] or [1])
                                            for _ec, _el, _ecol in [("Acc_2","Acc >2 m/s²","#378ADD"),
                                                                      ("Acc_3","Acc >3 m/s²","#378ADD"),
                                                                      ("Dec_2","Déc >2 m/s²","#7F77DD"),
                                                                      ("Dec_3","Déc >3 m/s²","#7F77DD"),
                                                                      ("#accel/decel","Total Acc/Déc","#B4B2A9")]:
                                                if _ec in _gm_sel.columns:
                                                    _effort_bar(_el, _num(_ec),
                                                                _max_acc if _ec != "#accel/decel" else _num("#accel/decel"),
                                                                _ecol)
                                            st.markdown("</div>", unsafe_allow_html=True)

                                        with _pc2:
                                            st.markdown(
                                                "<div style='background:var(--color-background-secondary);"
                                                "border-radius:8px;padding:12px'>",
                                                unsafe_allow_html=True)
                                            st.markdown("<div style='font-size:11px;font-weight:500;color:var(--color-text-secondary);"
                                                        "text-transform:uppercase;letter-spacing:.07em;margin-bottom:10px'>"
                                                        "Intensité haute (HID)</div>", unsafe_allow_html=True)
                                            for _ec, _el, _ecol, _fmt in [
                                                ("hid13_pct", "HID >13 km/h", "#1D9E75", "{:.1f} %"),
                                                ("hid19_pct", "HID >19 km/h", "#1D9E75", "{:.1f} %"),
                                                ("Sprints_23","Sprints >23",  "#EF9F27", "{:.0f} nb"),
                                                ("Sprints_25","Sprints >25",  "#E24B4A", "{:.0f} nb"),
                                                ("Acc_max",   "Acc. max",      "#B4B2A9", "{:.1f} m/s²"),
                                            ]:
                                                if _ec == "hid13_pct":
                                                    _effort_bar(_el, _hid13_pct, 40, _ecol, "{:.1f} %")
                                                elif _ec == "hid19_pct":
                                                    _effort_bar(_el, _hid19_pct, 15, _ecol, "{:.1f} %")
                                                elif _ec in _gm_sel.columns:
                                                    _effort_bar(_el, _num(_ec),
                                                                max(pd.to_numeric(_gm_player[_ec], errors="coerce").max(), 1),
                                                                _ecol, _fmt)
                                            st.markdown("</div>", unsafe_allow_html=True)

                                        # ── Bouton export PDF ──────────────────────
                                        st.divider()
                                        try:
                                            _row_dict = _row.to_dict() if hasattr(_row, "to_dict") else dict(_row)
                                            _pdf_html = build_gps_match_report_html(
                                                row=_row_dict,
                                                avg=_avg,
                                                player_name=_pgps,
                                                match_label=_sel_labels[0]
                                            )
                                            _print_js = (
                                                '<script>'
                                                'function printGpsReport(){'
                                                'var w=window.open("","_blank","width=900,height=1200");'
                                                'w.document.write(`' + _pdf_html.replace('`','\\`') + '`);'
                                                'w.document.close();'
                                                'setTimeout(function(){w.print();},800);}'
                                                '</script>'
                                                '<button onclick="printGpsReport()" '
                                                'style="background:#1FA8E0;color:#061A40;border:none;'
                                                'border-radius:4px;padding:8px 20px;'
                                                'font-family:Oswald,sans-serif;font-size:13px;'
                                                'font-weight:700;cursor:pointer;letter-spacing:.05em">'
                                                '🖨️ Exporter en PDF (A4)'
                                                '</button>'
                                            )
                                            st.iframe(_print_js, height=50)
                                        except Exception as _pe:
                                            st.warning(f"Export PDF indisponible : {_pe}")

                                    # ── Si plusieurs matchs : comparaison ──────
                                    else:
                                        # Choisir les indicateurs à comparer
                                        _kpi_opts = [lbl for _, lbl, _, _ in _avail_kpis]
                                        _kpi_defaults = [lbl for col, lbl, _, _ in _avail_kpis
                                                         if col in ("Distance (m)", "Distance HID (>13 km/h)",
                                                                    "Vitesse max (km/h)", "Sprints_23", "#accel/decel")]
                                        _sel_kpis = st.multiselect(
                                            "Indicateurs à comparer",
                                            options=_kpi_opts,
                                            default=_kpi_defaults,
                                            key="perf_gps_match_kpis"
                                        )

                                        if _sel_kpis:
                                          with MPL_LOCK:
                                            import matplotlib.pyplot as _plt_c
                                            import numpy as _np_c

                                            # Construire tableau comparatif
                                            _comp_data = {"Match": _sel_labels}
                                            for col, lbl, unit, agg in _avail_kpis:
                                                if lbl in _sel_kpis:
                                                    _vals = []
                                                    for _lbl in _sel_labels:
                                                        _r = _gm_sel[_gm_sel["_label"] == _lbl]
                                                        if _r.empty:
                                                            _vals.append(None)
                                                        else:
                                                            _v = pd.to_numeric(_r[col].iloc[0], errors="coerce")
                                                            _vals.append(round(float(_v), 1) if pd.notna(_v) else None)
                                                    _comp_data[f"{lbl} ({unit})"] = _vals

                                            _df_comp = pd.DataFrame(_comp_data).set_index("Match")
                                            st.dataframe(_df_comp, width="stretch")

                                            # Graphique barres groupées
                                            _n_kpis = len(_sel_kpis)
                                            _n_match = len(_sel_labels)
                                            _fig_c, _axes = _plt_c.subplots(
                                                1, _n_kpis,
                                                figsize=(min(4 * _n_kpis, 16), 4),
                                                squeeze=False
                                            )
                                            _fig_c.patch.set_facecolor("#061A40")
                                            _bar_colors = ["#1FA8E0","#7B84FF","#FF6B6B","#FFA06E",
                                                           "#2FB8FF","#5DCAA5","#FAC775"]

                                            for _ki, (col, lbl, unit, agg) in enumerate(
                                                [(c,l,u,a) for c,l,u,a in _avail_kpis if l in _sel_kpis]
                                            ):
                                                _ax = _axes[0][_ki]
                                                _ax.set_facecolor("#0E2B5E")
                                                _vals = []
                                                for _lbl in _sel_labels:
                                                    _r = _gm_sel[_gm_sel["_label"] == _lbl]
                                                    if _r.empty:
                                                        _vals.append(0)
                                                    else:
                                                        _v = pd.to_numeric(_r[col].iloc[0], errors="coerce")
                                                        _vals.append(float(_v) if pd.notna(_v) else 0)

                                                _xs = _np_c.arange(_n_match)
                                                _bars = _ax.bar(_xs, _vals,
                                                                color=[_bar_colors[i % len(_bar_colors)]
                                                                       for i in range(_n_match)],
                                                                alpha=0.85)
                                                # Labels valeurs
                                                for _bar, _v in zip(_bars, _vals):
                                                    _ax.text(_bar.get_x() + _bar.get_width()/2,
                                                             _bar.get_height() + max(_vals)*0.02,
                                                             f"{_v:.0f}", ha="center", va="bottom",
                                                             color="#C8D8E8", fontsize=7)
                                                _ax.set_title(f"{lbl}\n({unit})", color="#C8D8E8",
                                                              fontsize=8, pad=4)
                                                _ax.set_xticks(_xs)
                                                _short_labels = [l.split(" · ")[-1] if " · " in l else l[:8]
                                                                 for l in _sel_labels]
                                                _ax.set_xticklabels(_short_labels, rotation=30, ha="right",
                                                                     color="#C8D8E8", fontsize=7)
                                                _ax.tick_params(axis="y", colors="#C8D8E8", labelsize=7)
                                                for spine in _ax.spines.values():
                                                    spine.set_edgecolor("#2A4A7A")

                                            _fig_c.tight_layout()
                                            st.pyplot(_fig_c, width="stretch")
                                            _plt_c.close(_fig_c)

        with _st_charge:
                        if _gr is None or _gr.empty:
                            st.info("Aucune donnée GPS brute disponible.")
                        else:
                            # Gabbett / Murray partent de la sRPE (charge interne) ; la charge externe
                            # (distance GPS) reste disponible.
                            _mode_ch = st.segmented_control(
                                "Charge utilisée pour l'ACWR",
                                ["Charge externe (distance GPS)", "Avec la RPE (sRPE = RPE × durée)"],
                                default="Charge externe (distance GPS)", required=True, key="perf_charge_mode")
                            _avec_rpe = _mode_ch.startswith("Avec")
                            _unite_ch = "UA" if _avec_rpe else "m"
                            _weekly_acwr = compute_acwr(_gr, _pgps, rpe=load_rpe_joueuse(_pgps) if _avec_rpe else None)
                            if _avec_rpe:
                                st.caption("sRPE (Foster) = RPE saisie dans Entraînement → 📝 RPE × durée GPS de la séance "
                                           "(durée médiane de l'équipe si la joueuse n'avait pas de balise). "
                                           "Les jours sans RPE (matchs compris s'ils ne sont pas saisis) comptent 0.")
                            if _weekly_acwr.empty and _avec_rpe:
                                st.info("Aucune RPE saisie pour cette joueuse (Entraînement → 📝 RPE) : "
                                        "pas de charge interne à afficher.")
                            elif _weekly_acwr.empty:
                                st.info(
                                    "Pas de données de charge disponibles pour cette joueuse. "
                                    "Vérifiez que les colonnes RPE et Durée_min (ou CHARGE ou Distance) "
                                    "sont présentes dans les fichiers GPS."
                                )
                            else:
                                import matplotlib.pyplot as _plt_acwr
                                import matplotlib.patches as _mpatches_acwr

                                # ── Date de référence (fin de période) ────────
                                # L'ACWR est calculé sur tout l'historique (charge
                                # chronique correcte), puis on n'affiche que les
                                # semaines/séances jusqu'à cette date.
                                _d_min_ch = _weekly_acwr["DATE_FIN"].min().date()
                                _d_max_ch = _weekly_acwr["DATE_FIN"].max().date()
                                _charge_ref = st.date_input(
                                    "📅 Suivi de charge jusqu'au",
                                    value=_d_max_ch, min_value=_d_min_ch, max_value=_d_max_ch,
                                    format="DD/MM/YYYY",
                                    key=f"perf_charge_date_ref_{_pgps}",
                                    help="Affiche les semaines et séances précédant cette date "
                                         "(nombre choisi avec les curseurs)."
                                )
                                _charge_ref_ts = pd.Timestamp(_charge_ref)
                                # Inclure la semaine ISO contenant la date de référence
                                _weekly_upto = _weekly_acwr[
                                    _weekly_acwr["DATE_FIN"]
                                    < _charge_ref_ts - pd.Timedelta(days=_charge_ref_ts.weekday()) + pd.Timedelta(days=7)
                                ]

                                # ── Sélecteur nombre de semaines ──────────────
                                _n_sem_tot = len(_weekly_upto)
                                if _n_sem_tot > 4:
                                    # Clé liée au max pour éviter une valeur hors bornes
                                    # quand la date change ; la valeur choisie est conservée.
                                    _n_sem_pref = st.session_state.get("_perf_charge_n_sem_pref", 8)
                                    _n_sem_sel = st.slider(
                                        "Nombre de semaines affichées",
                                        4, _n_sem_tot,
                                        max(4, min(_n_sem_pref, _n_sem_tot)),
                                        key=f"perf_charge_n_semaines_{_n_sem_tot}"
                                    )
                                    st.session_state["_perf_charge_n_sem_pref"] = _n_sem_sel
                                else:
                                    _n_sem_sel = _n_sem_tot
                                _weekly_disp = _weekly_upto.tail(_n_sem_sel).copy()
                                _last = _weekly_disp.iloc[-1]

                                def _zone_color(v):
                                    if pd.isna(v): return "⚪"
                                    if v < 0.8:    return "🔵"
                                    if v <= 1.3:   return "🟢"
                                    return "🔴"

                                def _zone_label(v):
                                    if pd.isna(v): return "—"
                                    if v < 0.8:    return "🔵 Sous-charge"
                                    if v <= 1.3:   return "🟢 Zone optimale"
                                    return "🔴 Sur-charge"

                                # ── Métriques dernière semaine ─────────────────
                                st.markdown("##### Dernière semaine de la période")
                                _rc1, _rc2, _rc3 = st.columns(3)
                                _rc1.metric("📅 Semaine", _last["Label_semaine"])
                                _rc2.metric(f"📦 Charge totale ({_unite_ch})", f"{_last['CHARGE_semaine']:.0f}")
                                _rc3.metric("📊 Zone globale", _zone_label(_last["ACWR_EWMA"]))

                                _rc4, _rc5, _rc6, _rc7 = st.columns(4)
                                _rc4.metric(
                                    f"ACWR Rolling Avg {_zone_color(_last['ACWR_RA'])}",
                                    f"{_last['ACWR_RA']:.2f}" if not pd.isna(_last["ACWR_RA"]) else "—",
                                    help="Modèle Gabbett (2016) — moyenne glissante 7j / 28j"
                                )
                                _rc5.metric(
                                    f"ACWR EWMA {_zone_color(_last['ACWR_EWMA'])}",
                                    f"{_last['ACWR_EWMA']:.2f}" if not pd.isna(_last["ACWR_EWMA"]) else "—",
                                    help="Modèle Murray et al. (2016) — moyenne exponentielle pondérée"
                                )
                                _rc6.metric(
                                    "Charge aiguë (RA)",
                                    f"{_last['Aigu_RA']:.0f}" if not pd.isna(_last["Aigu_RA"]) else "—",
                                    help="Moyenne quotidienne sur 7 jours"
                                )
                                _rc7.metric(
                                    "Charge chronique (RA)",
                                    f"{_last['Chronique_RA']:.0f}" if not pd.isna(_last["Chronique_RA"]) else "—",
                                    help="Moyenne quotidienne sur 28 jours"
                                )

                                st.divider()

                                # ── Graphique ACWR ─────────────────────────────
                                _labels_ch  = _weekly_disp["Label_semaine"].tolist()
                                _acwr_ra    = _weekly_disp["ACWR_RA"].tolist()
                                _acwr_ew    = _weekly_disp["ACWR_EWMA"].tolist()
                                _charges_ch = _weekly_disp["CHARGE_semaine"].tolist()
                                _x_ch       = list(range(len(_labels_ch)))

                                with MPL_LOCK:
                                    _fig_w = max(9, len(_x_ch) * 1.1)
                                    _fig_ch, _ax1_ch = _plt_acwr.subplots(figsize=(_fig_w, 3.8))
                                    _fig_ch.patch.set_facecolor("#0E2B5E")
                                    _ax1_ch.set_facecolor("#0E2B5E")

                                    _ax1_ch.bar(_x_ch, _charges_ch, color="#1A3A5C", alpha=0.6,
                                                label="Charge hebdo", zorder=2, width=0.6)
                                    _ax1_ch.set_ylabel(f"Charge ({_unite_ch})", color="#9FB8D8", fontsize=9)
                                    _ax1_ch.tick_params(axis="y", colors="#9FB8D8", labelsize=8)
                                    _ax1_ch.tick_params(axis="x", colors="#C8D8E8", labelsize=8)
                                    _ax1_ch.set_xticks(_x_ch)
                                    _ax1_ch.set_xticklabels(_labels_ch, rotation=30, ha="right",
                                                             fontsize=8.5, color="#C8D8E8")
                                    _ax1_ch.spines[:].set_color("#2A4A7A")

                                    _ax2_ch = _ax1_ch.twinx()
                                    _ax2_ch.set_facecolor("#0E2B5E")
                                    _ax2_ch.set_ylabel("ACWR", color="#C8D8E8", fontsize=9)
                                    _ax2_ch.tick_params(axis="y", colors="#C8D8E8", labelsize=8)
                                    _ax2_ch.spines[:].set_color("#2A4A7A")

                                    _ax2_ch.axhspan(0.8, 1.3, color="#22C55E", alpha=0.08, zorder=1)
                                    _ax2_ch.axhline(0.8, color="#22C55E", lw=0.8, ls="--", alpha=0.5)
                                    _ax2_ch.axhline(1.3, color="#EF4444", lw=0.8, ls="--", alpha=0.5)

                                    _ax2_ch.plot(_x_ch, _acwr_ra, color="#F4830A", lw=2,
                                                 marker="o", ms=5, label="ACWR RA (Gabbett)", zorder=5)
                                    _ax2_ch.plot(_x_ch, _acwr_ew, color="#1FA8E0", lw=2,
                                                 marker="s", ms=5, label="ACWR EWMA (Murray)", zorder=5)

                                    for _xi, (_ra, _ew) in enumerate(zip(_acwr_ra, _acwr_ew)):
                                        for _val, _col in [(_ra, "#F4830A"), (_ew, "#1FA8E0")]:
                                            if not pd.isna(_val):
                                                _fc = "#22C55E" if 0.8 <= _val <= 1.3 else ("#EF4444" if _val > 1.3 else "#3B82F6")
                                                _ax2_ch.scatter(_xi, _val, color=_fc, edgecolors=_col,
                                                                s=45, zorder=6, linewidths=1.5)

                                    _all_v = [v for v in _acwr_ra + _acwr_ew if not pd.isna(v)]
                                    if _all_v:
                                        _ax2_ch.set_ylim(max(0, min(_all_v) - 0.2),
                                                         max(max(_all_v) + 0.2, 1.8))

                                    _handles_ch = [
                                        _mpatches_acwr.Patch(color="#1A3A5C", alpha=0.8, label="Charge hebdo"),
                                        _plt_acwr.Line2D([0],[0], color="#F4830A", lw=2, marker="o", ms=5, label="ACWR RA (Gabbett)"),
                                        _plt_acwr.Line2D([0],[0], color="#1FA8E0", lw=2, marker="s", ms=5, label="ACWR EWMA (Murray)"),
                                        _mpatches_acwr.Patch(color="#22C55E", alpha=0.15, label="Zone optimale (0.8–1.3)"),
                                    ]
                                    _ax2_ch.legend(handles=_handles_ch, loc="upper center",
                                                   bbox_to_anchor=(0.5, 1.14), ncol=4,
                                                   fontsize=7.5, facecolor="#0E2B5E",
                                                   edgecolor="#2A4A7A", labelcolor="#C8D8E8")

                                    _fig_ch.tight_layout(rect=[0, 0, 1, 0.96])
                                    st.pyplot(_fig_ch, width="stretch")
                                    _plt_acwr.close(_fig_ch)

                                st.caption(
                                    "🔵 Sous-charge (<0.8) · 🟢 Zone optimale (0.8–1.3) · 🔴 Sur-charge / risque blessure (>1.3)  |  "
                                    "**RA** = Rolling Average (Gabbett, 2016) · **EWMA** = Exponentially Weighted Moving Average (Murray et al., 2016)"
                                )

                                st.divider()

                                # ── Équipe — semaine (contenu de Laboratoire → Équipe — semaine) ──
                                # Remplace l'ancien tableau détaillé (charge / ACWR RA-EWMA par semaine).
                                st.markdown("##### Équipe — semaine")
                                if role == ROLE_JOUEUSE:
                                    st.caption("Vue équipe réservée au staff.")
                                else:
                                    try:
                                        _df_lab = charger_sessions_charge(_empreinte_dossiers_gps())
                                    except Exception as _e_lab:
                                        _df_lab = None
                                        st.error(f"Compilation GPS impossible : {_e_lab}")
                                    if _df_lab is None or _df_lab.empty:
                                        st.info("Aucune donnée GPS compilée.")
                                    else:
                                        from charge_entrainement import render_equipe_semaine
                                        render_equipe_semaine(_df_lab, "suivi_charge")

                                st.info(
                                    "**Interprétation** : La charge utilisée est basée sur la Distance (proxy) ou le produit RPE × Durée (UA). "
                                    "L'ACWR EWMA pondère les charges récentes plus fortement, le rendant plus sensible aux pics de charge "
                                    "et donc plus adapté aux calendriers irréguliers."
                                )

                                st.divider()

                                # ── Répartition de la charge par catégorie (méthodologie GPS) ──
                                st.markdown("##### 📊 Répartition de la charge par catégorie")
                                st.caption(
                                    "Classification des métriques GPS en 4 catégories : "
                                    "🟢 Faible intensité & Volume · 🔵 Haute intensité · "
                                    "🔴 Intensité max · 🟠 Accélérations / Décélérations."
                                )

                                _dr_cat = _gr[_gr["Player"].astype(str) == nettoyer_nom_joueuse(_pgps)].copy()
                                _dr_cat = ensure_date_column(_dr_cat)
                                _dr_cat = _dr_cat[_dr_cat["DATE"].notna()].sort_values("DATE")
                                _dr_cat = _dr_cat[pd.to_datetime(_dr_cat["DATE"]).dt.normalize() <= _charge_ref_ts]

                                if _dr_cat.empty:
                                    st.info("Pas de données de séance exploitables pour la répartition par catégorie.")
                                else:
                                    if len(_dr_cat) > 3:
                                        _n_seances_pref = st.session_state.get("_perf_charge_n_seances_pref", 8)
                                        _n_seances_cat = st.slider(
                                            "Nombre de séances affichées",
                                            3, len(_dr_cat),
                                            max(3, min(_n_seances_pref, len(_dr_cat))),
                                            key=f"perf_charge_cat_n_seances_{len(_dr_cat)}"
                                        )
                                        st.session_state["_perf_charge_n_seances_pref"] = _n_seances_cat
                                    else:
                                        _n_seances_cat = len(_dr_cat)
                                    _dr_cat_disp  = _dr_cat.tail(_n_seances_cat).copy()
                                    _last_row_cat = _dr_cat_disp.iloc[-1]

                                    # ── Cartes par catégorie (dernière séance) ─────────────
                                    st.markdown(f"**Dernière séance : {_last_row_cat['DATE'].strftime('%d/%m/%Y')}**")
                                    _cat_cols_ui = st.columns(len(MONITORING_METRICS))
                                    for _col_ui, (_cat_name, _cat_metrics) in zip(_cat_cols_ui, MONITORING_METRICS.items()):
                                        with _col_ui:
                                            st.markdown(
                                                f"<div style='color:{MONITORING_CATEGORY_COLORS[_cat_name]};"
                                                f"font-weight:600;font-size:13px;margin-bottom:4px'>{_cat_name}</div>",
                                                unsafe_allow_html=True
                                            )
                                            for _col_key, _col_label in _cat_metrics.items():
                                                if _col_key not in _last_row_cat.index:
                                                    continue
                                                _v_cat = pd.to_numeric(_last_row_cat.get(_col_key), errors="coerce")
                                                _dec_cat = 1 if _col_key in _MONITORING_DECIMAL_COLS else 0
                                                st.metric(
                                                    _col_label,
                                                    f"{_v_cat:.{_dec_cat}f}" if pd.notna(_v_cat) else "—",
                                                )

                                    st.markdown("<div style='height:8px'></div>", unsafe_allow_html=True)

                                    # ── Carte de comparaison des séances (heatmap) ─────────
                                    st.markdown("**Carte de comparaison des séances**")
                                    _hm_cols = [c for c in MONITORING_ALL_COLS if c in _dr_cat_disp.columns]
                                    if not _hm_cols:
                                        st.info("Aucune des colonnes GPS attendues n'est présente pour cette joueuse.")
                                    else:
                                        _hm_labels   = {c: MONITORING_ALL_LABELS[c] for c in _hm_cols}
                                        _hm_df       = _dr_cat_disp[["DATE"] + _hm_cols].copy()
                                        _hm_df["DATE"] = _hm_df["DATE"].dt.strftime("%d/%m/%Y")
                                        _hm_df       = _hm_df.rename(columns={"DATE": "Séance", **_hm_labels})
                                        _hm_num_cols = list(_hm_labels.values())
                                        _hm_fmt      = {
                                            _hm_labels[c]: "{:" + monitoring_metric_fmt(c) + "}"
                                            for c in _hm_cols
                                        }
                                        _styled_hm = (
                                            _hm_df.style
                                            .format(_hm_fmt)
                                            .apply(monitoring_heatmap_styles, subset=_hm_num_cols)
                                        )
                                        st.dataframe(_styled_hm, width="stretch", hide_index=True)
                                        st.markdown(MONITORING_HEATMAP_LEGEND, unsafe_allow_html=True)

        with _st_params:
            if role == ROLE_JOUEUSE:
                st.info("Accès réservé au staff.")
            else:
                _tpc = []
                for _sk in ["pfc_kpi_all", "kpi_df", "pfc_kpi_df"]:
                    _kdf = st.session_state.get(_sk)
                    if _kdf is not None and not getattr(_kdf, "empty", True) and "Player" in _kdf.columns:
                        _tpc += _kdf["Player"].dropna().astype(str).unique().tolist()
                render_gps_concordance_ui(_gps_match_df, sorted(set(_tpc)))

    # ══════════════════════════════════════
    # TAB — SUIVI (Fiche Bilan, onglet à plat dédié)
    # ══════════════════════════════════════
    if rubrique == "Bilan":
        st.markdown("#### 📋 Fiche Bilan")

        # ── Sélecteur de joueuse dédié (indépendant de Matchs → Performance
        # Individuelle) — pré-sélectionne _perf_player par confort si dispo.
        if player_name:
            _fiche_player = player_name
            st.caption(f"**Joueuse :** {player_name}")
        else:
            _ps_fiche = st.session_state.get("_player_settings") or load_player_settings()
            _all_p_fiche = sorted(pfc_kpi_all["Player"].dropna().apply(nettoyer_nom_joueuse).unique().tolist()) \
                           if pfc_kpi_all is not None and not pfc_kpi_all.empty else []
            _all_p_fiche = apply_player_settings(_all_p_fiche, _ps_fiche)
            _default_idx_fiche = _all_p_fiche.index(_perf_player) if _perf_player in _all_p_fiche else 0
            _fiche_player = st.selectbox(
                "Joueuse", _all_p_fiche,
                index=_default_idx_fiche if _all_p_fiche else None,
                key="fiche_player_sel"
            ) if _all_p_fiche else None

        if not _fiche_player:
            st.info("Aucune joueuse disponible.")
        else:
            st.markdown(f"**Fiche bilan — {_fiche_player}**")
            st.caption("Données agrégées sur la période et les matchs sélectionnés.")

            # ── Bornage par date (dédié à la fiche — indépendant du sélecteur
            # Période/Match de l'onglet Performance Individuelle) ──────────
            _fp1, _fp2 = st.columns([1, 2])
            with _fp1:
                _fiche_period_mode = st.selectbox(
                    "Période", ["Toute la saison", "Plage de dates"], key="fiche_period_mode"
                )
            _fiche_date_deb = _fiche_date_fin = None
            if _fiche_period_mode == "Plage de dates":
                with _fp2:
                    _fdc1, _fdc2 = st.columns(2)
                    with _fdc1:
                        _fiche_date_deb = st.date_input("Du", key="fiche_date_deb")
                    with _fdc2:
                        _fiche_date_fin = st.date_input("Au", key="fiche_date_fin")

            # ── Indicateurs à afficher + templates nommés (persistants) ─────
            _fiche_templates = load_fiche_templates()
            if "_fiche_indic_sel" not in st.session_state:
                st.session_state["_fiche_indic_sel"] = list(FICHE_BILAN_ALL_INDICATORS)

            with st.expander("🎛️ Indicateurs & templates"):
                _tpl_options = ["— Personnalisé —"] + sorted(_fiche_templates.keys())
                _tpl_choice = st.selectbox("Template", _tpl_options, key="fiche_tpl_sel")
                if _tpl_choice != "— Personnalisé —" and st.session_state.get("_fiche_tpl_applied") != _tpl_choice:
                    _tpl_sel = list(_fiche_templates.get(_tpl_choice, []))
                    st.session_state["_fiche_indic_sel"] = _tpl_sel
                    # Les widgets multiselect gardent leur propre état une fois
                    # créés — `default=` est ignoré sur les reruns suivants.
                    # Il faut donc aussi écraser directement leur session_state
                    # pour qu'ils reflètent vraiment le template chargé.
                    for _cat, _items in FICHE_BILAN_INDICATORS.items():
                        st.session_state[f"fiche_indic_{_cat}"] = [i for i in _items if i in _tpl_sel]
                    st.session_state["_fiche_tpl_applied"] = _tpl_choice
                    st.rerun()

                _cur_sel = set(st.session_state["_fiche_indic_sel"])
                _new_sel = []
                _cat_cols_fiche = st.columns(len(FICHE_BILAN_INDICATORS))
                for _cc, (_cat, _items) in zip(_cat_cols_fiche, FICHE_BILAN_INDICATORS.items()):
                    with _cc:
                        _picked = st.multiselect(
                            _cat, _items,
                            default=[i for i in _items if i in _cur_sel],
                            key=f"fiche_indic_{_cat}"
                        )
                        _new_sel.extend(_picked)
                st.session_state["_fiche_indic_sel"] = _new_sel

                st.divider()
                _tc1, _tc2 = st.columns([3, 1])
                with _tc1:
                    _tpl_name_input = st.text_input("Nom du template", key="fiche_tpl_name")
                with _tc2:
                    st.markdown("<div style='height:1.75em'></div>", unsafe_allow_html=True)
                    if st.button("💾 Enregistrer", key="fiche_tpl_save", width="stretch"):
                        if _tpl_name_input.strip():
                            _fiche_templates[_tpl_name_input.strip()] = _new_sel
                            if save_fiche_templates(_fiche_templates):
                                st.success(f"Template « {_tpl_name_input.strip()} » enregistré.")
                                st.rerun()
                            else:
                                st.error("Échec de l'enregistrement.")
                        else:
                            st.warning("Donne un nom au template avant d'enregistrer.")

                if _tpl_choice != "— Personnalisé —":
                    if st.button(f"🗑️ Supprimer « {_tpl_choice} »", key="fiche_tpl_delete"):
                        _fiche_templates.pop(_tpl_choice, None)
                        save_fiche_templates(_fiche_templates)
                        st.session_state.pop("_fiche_tpl_applied", None)
                        st.rerun()

            _selected_indicators = set(st.session_state["_fiche_indic_sel"])
            # Bilan des objectifs : texte libre du staff (ou de la joueuse sur sa fiche), imprimé
            # dans l'encadré « Bilan » ; vide = lignes pour écrire à la main.
            _fiche_obj_comm = ""
            if "Bilan des objectifs" in _selected_indicators:
                _fiche_obj_comm = st.text_area(
                    "Bilan des objectifs (texte imprimé sur la fiche, facultatif)",
                    key=f"fiche_obj_comm_{_fiche_player}", height=110,
                    placeholder="Points forts, axes de progrès, objectifs pour la prochaine période…")
            _fiche_cache_key = (_fiche_player, frozenset(_selected_indicators),
                                _fiche_period_mode, _fiche_date_deb, _fiche_date_fin, _fiche_obj_comm)

            _col_btn1, _col_btn2 = st.columns([1, 1])
            with _col_btn1:
                _gen_fiche = st.button("⚙️ Générer la fiche", key="btn_fiche_bilan", type="primary")

            if _gen_fiche:
                # Ne régénère (rendu matplotlib/mplsoccer coûteux) que sur clic explicite —
                # la fiche déjà en cache reste affichée sur les reruns déclenchés ailleurs
                # sur la page (st.tabs() exécute le code de tous les onglets à chaque rerun).
                with st.spinner("Génération en cours..."):
                    try:
                        _gm_all = st.session_state.get("gps_match_df", pd.DataFrame())

                        # ── Bornage par date : filtre les KPIs match et les données GPS
                        # avant agrégation dans build_fiche_bilan_html (même convention de
                        # colonnes que le filtre Plage de dates de Performance Individuelle :
                        # "Date" pour pfc_kpi_all, "DATE" pour gps_match_df).
                        _pfc_kpi_all_fiche = pfc_kpi_all
                        if (_fiche_period_mode == "Plage de dates" and _fiche_date_deb and _fiche_date_fin
                                and pfc_kpi_all is not None and not pfc_kpi_all.empty
                                and "Date" in pfc_kpi_all.columns):
                            _pfc_kpi_all_fiche = pfc_kpi_all.copy()
                            _pfc_kpi_all_fiche["_dt"] = pd.to_datetime(_pfc_kpi_all_fiche["Date"], errors="coerce")
                            _pfc_kpi_all_fiche = _pfc_kpi_all_fiche[
                                (_pfc_kpi_all_fiche["_dt"] >= pd.Timestamp(_fiche_date_deb)) &
                                (_pfc_kpi_all_fiche["_dt"] <= pd.Timestamp(_fiche_date_fin))
                            ].drop(columns="_dt")

                        _gm_all_fiche = _gm_all
                        if (_fiche_period_mode == "Plage de dates" and _fiche_date_deb and _fiche_date_fin
                                and _gm_all is not None and not _gm_all.empty):
                            _gm_all_fiche = ensure_date_column(_gm_all)
                            if "DATE" in _gm_all_fiche.columns:
                                _gm_all_fiche = _gm_all_fiche[
                                    (_gm_all_fiche["DATE"] >= pd.Timestamp(_fiche_date_deb)) &
                                    (_gm_all_fiche["DATE"] <= pd.Timestamp(_fiche_date_fin))
                                ]

                        # Récupérer les données personnelles depuis le référentiel passerelles
                        _info = {}
                        try:
                            _pas_data = load_passerelle_data()
                            for _entry in _pas_data:
                                _nom = nettoyer_nom_joueuse(
                                    str(_entry.get("Nom","")) + " " + str(_entry.get("Prénom",""))
                                )
                                if _nom == nettoyer_nom_joueuse(_fiche_player):
                                    _info = {
                                        "ddn":        _entry.get("Date de naissance", "—"),
                                        "taille":     _entry.get("Taille", "—"),
                                        "lateralite": _entry.get("Pied Fort", "—"),
                                        "poste":      " / ".join(filter(None, [
                                            _entry.get("Poste 1",""),
                                            _entry.get("Poste 2","")
                                        ])) or "—",
                                    }
                                    break
                        except Exception:
                            pass

                        _med_summary_fiche = medical_player_summary(load_visites_medicales(), _fiche_player)

                        # Mesures corporelles pour la période sélectionnée (bornage dédié
                        # à la fiche, cf. plus haut).
                        _df_mesures_fiche = load_mesures_corporelles()
                        if not _df_mesures_fiche.empty:
                            _df_mesures_fiche = _df_mesures_fiche[_df_mesures_fiche["joueuse"] == _fiche_player]
                        if not _df_mesures_fiche.empty and _fiche_period_mode == "Plage de dates" and _fiche_date_deb and _fiche_date_fin:
                            _df_mesures_fiche = _df_mesures_fiche[
                                (_df_mesures_fiche["date"] >= pd.Timestamp(_fiche_date_deb)) &
                                (_df_mesures_fiche["date"] <= pd.Timestamp(_fiche_date_fin))
                            ]
                        _health_measures_key = tuple(sorted(
                            (r["date"].date().isoformat(), r["poids_kg"], r["masse_grasse_pct"])
                            for _, r in _df_mesures_fiche.iterrows()
                        )) if not _df_mesures_fiche.empty else ()

                        # Profil : fiche Effectif (même source que le rapport de match),
                        # complétée par le référentiel passerelles
                        _info_fiche = dict(_info)
                        try:
                            _info_fiche.update({k: v for k, v in get_player_demographics(_fiche_player).items() if v})
                        except Exception:
                            pass
                        # Photo : même recherche que le rapport de match
                        _photo_fiche = ""
                        try:
                            _pp_f = find_photo_for_player(_fiche_player,
                                concordance=st.session_state.get("photo_concordance") or get_photo_concordance(),
                                photos_index=st.session_state.get("photos_index") or build_photos_index_local())
                            if _pp_f and os.path.exists(str(_pp_f)):
                                import base64 as _b64pf
                                _raw_f = load_photo_bytes(str(_pp_f))
                                if _raw_f:
                                    _photo_fiche = "data:image/jpeg;base64," + _b64pf.b64encode(_raw_f).decode()
                        except Exception:
                            pass
                        if _fiche_period_mode == "Plage de dates" and _fiche_date_deb and _fiche_date_fin:
                            _periode_fiche = f"Du {_fiche_date_deb:%d/%m/%Y} au {_fiche_date_fin:%d/%m/%Y}"
                        else:
                            _sais = st.session_state.get("selected_saison", "Toutes les saisons")
                            _periode_fiche = (f"Saison 20{_sais[:2]}-20{_sais[2:]}"
                                              if len(str(_sais)) == 4 and str(_sais).isdigit() else "Toutes les saisons")

                        # Objectifs suivis + évaluations bornées à la période (dates choisies, sinon
                        # saison sélectionnée « 2526 » = 01/07/2025 → 30/06/2026, sinon tout).
                        _fiche_objectifs = []
                        if "Bilan des objectifs" in _selected_indicators:
                            _o_deb = _o_fin = None
                            if _fiche_period_mode == "Plage de dates" and _fiche_date_deb and _fiche_date_fin:
                                _o_deb, _o_fin = _fiche_date_deb.isoformat(), _fiche_date_fin.isoformat()
                            else:
                                _sz = str(st.session_state.get("selected_saison", ""))
                                if len(_sz) == 4 and _sz.isdigit():
                                    _o_deb, _o_fin = f"20{_sz[:2]}-07-01", f"20{_sz[2:]}-06-30"
                            _o_plan = load_objectifs_pour_joueuse(_fiche_player)
                            _o_hist = load_objectifs_historique(_fiche_player)
                            if not _o_hist.empty and _o_deb:
                                _o_hist = _o_hist[(_o_hist["match_date"] >= _o_deb) & (_o_hist["match_date"] <= _o_fin)]
                            if not _o_plan.empty:
                                for _, _or in _o_plan[_o_plan["actif"].fillna(False).astype(bool)].iterrows():
                                    _oh = _o_hist[_o_hist["objectif_id"] == _or["id"]] if not _o_hist.empty else _o_hist
                                    _fiche_objectifs.append({
                                        "categorie": _or["categorie"], "objectif": _or["objectif"],
                                        **{_ev: [(r["match_date"], float(r["note"])) for _, r in
                                                 (_oh[_oh["evaluateur"] == _ev].iterrows() if not _oh.empty else [])]
                                           for _ev in ("coach", "joueuse")},
                                    })

                        _fiche_html = build_fiche_bilan_html(
                            player_name=_fiche_player,
                            pfc_kpi_all=_pfc_kpi_all_fiche,
                            gps_match_df=_gm_all_fiche,
                            photo_b64=_photo_fiche or None,
                            player_info=_info_fiche,
                            periode=_periode_fiche,
                            selected_indicators=_selected_indicators,
                            taux_presence=load_presence_rate(_fiche_player),
                            medical_visits_total=_med_summary_fiche["nb_visites"],
                            medical_prof_counts=tuple(sorted(_med_summary_fiche["prof_counts"].items())),
                            medical_zone_counts=tuple(sorted(_med_summary_fiche["zones"].items())),
                            health_measures=_health_measures_key,
                            objectifs=_fiche_objectifs,
                            objectifs_commentaire=_fiche_obj_comm,
                            objectifs_vue="joueuse" if role == ROLE_JOUEUSE else "staff",
                        )
                        st.session_state["_fiche_html_cache"] = _fiche_html
                        st.session_state["_fiche_html_cache_key"] = _fiche_cache_key
                    except Exception as _fe:
                        st.error(f"Erreur génération : {_fe}")
                        import traceback; st.code(traceback.format_exc())
                        _fiche_html = None

            _fiche_cached = st.session_state.get("_fiche_html_cache")
            _fiche_cached_key = st.session_state.get("_fiche_html_cache_key")

            if _fiche_cached and _fiche_cached_key == _fiche_cache_key:
                # Bouton téléchargement HTML (ouvrir dans navigateur → Ctrl+P)
                with _col_btn2:
                    st.download_button(
                        label="⬇️ Télécharger (HTML → imprimer en PDF)",
                        data=_fiche_cached.encode("utf-8"),
                        file_name=f"fiche_{_fiche_player.replace(' ','_')}.html",
                        mime="text/html",
                        key="dl_fiche_html"
                    )
                st.caption("💡 Bouton « Imprimer / A4 » ci-dessous, ou ouvre le fichier téléchargé dans ton navigateur puis **Fichier → Imprimer** (A4 paysage).")
                st.divider()
                # Impression A4 paysage (même bouton que le rapport de match) + aperçu
                _fiche_js = json.dumps(_fiche_cached).replace('</script', '<\\/script')
                _fiche_pjs = ('<script>function pr(){var w=window.open("","_blank","width=1200,height=900");'
                              'var _h=' + _fiche_js + ';'
                              'w.document.write(_h);'
                              'w.document.close();setTimeout(()=>w.print(),800);}</script>'
                              '<button onclick="pr()" style="background:#1FA8E0;color:#061A40;border:none;'
                              'border-radius:4px;padding:8px 18px;font-family:Oswald,sans-serif;'
                              'font-size:13px;font-weight:700;cursor:pointer;margin-bottom:10px;">'
                              '\U0001f5a8\ufe0f Imprimer / A4</button>')
                st.iframe(_fiche_pjs, height=55)
                # 1 page paysage (≈ 800 px à l'écran) + la page Espace santé si présente
                st.iframe(_fiche_cached, height=820 * _fiche_cached.count('<div class="page">'))


# =========================
# GESTION — IMPORT MANUEL DE CSV (module import_csv)
# =========================
_IMPORT_DEST = {
    # type → (dossier local, dossier Drive). Mêmes dossiers que la sync Drive, pour
    # qu'un fichier importé ici soit exactement celui que la sync aurait téléchargé.
    "Tactique":         (TACTICAL_FOLDER, DRIVE_MAIN_FOLDER_ID),
    "GPS match":        (GPS_MATCH_FOLDER, DRIVE_GPS_MATCH_FOLDER_ID),
    "GPS entraînement": (GPS_FOLDER, DRIVE_GPS_FOLDER_ID),
}


def _drive_deposer_csv(service, dossier_id: str, nom: str, contenu: bytes,
                       mimetype: str = "text/csv", remplacer: bool = False) -> Tuple[Optional[str], str]:
    """Dépose un CSV dans un dossier Drive. Retourne (id, "créé") ou (id, "existe") si un
    fichier du même nom y est déjà (rien n'est écrasé), ou (id, "remplacé") si
    remplacer=True (contenu du fichier existant mis à jour, même id / même lien)."""
    from googleapiclient.http import MediaIoBaseUpload
    nom_q = nom.replace("\\", "\\\\").replace("'", "\\'")
    q = f"'{dossier_id}' in parents and name = '{nom_q}' and trashed = false"
    ex = _execute_with_retry(service.files().list(q=q, fields="files(id)", supportsAllDrives=True,
                                                  includeItemsFromAllDrives=True)).get("files", [])
    if ex and remplacer:
        media = MediaIoBaseUpload(io.BytesIO(contenu), mimetype=mimetype, resumable=False)
        _execute_with_retry(service.files().update(fileId=ex[0]["id"], media_body=media, fields="id",
                                                   supportsAllDrives=True))
        return ex[0]["id"], "remplacé"
    if ex:
        return ex[0]["id"], "existe"
    media = MediaIoBaseUpload(io.BytesIO(contenu), mimetype=mimetype, resumable=False)
    f = _execute_with_retry(service.files().create(body={"name": nom, "parents": [dossier_id]},
                                                   media_body=media, fields="id", supportsAllDrives=True))
    return f["id"], "créé"


def _drive_renommer(service, dossier_id: str, ancien: str, nouveau: str, contenu: bytes) -> Optional[str]:
    """Renomme (et met à jour) un fichier du dossier Drive. None si l'ancien n'y est pas."""
    from googleapiclient.http import MediaIoBaseUpload
    nom_q = ancien.replace("\\", "\\\\").replace("'", "\\'")
    q = f"'{dossier_id}' in parents and name = '{nom_q}' and trashed = false"
    ex = _execute_with_retry(service.files().list(q=q, fields="files(id)", supportsAllDrives=True,
                                                  includeItemsFromAllDrives=True)).get("files", [])
    if not ex:
        return None
    media = MediaIoBaseUpload(io.BytesIO(contenu), mimetype="text/csv", resumable=False)
    _execute_with_retry(service.files().update(fileId=ex[0]["id"], body={"name": nouveau}, media_body=media,
                                               fields="id", supportsAllDrives=True))
    return ex[0]["id"]


def _importer_un_csv(service, nom: str, contenu: bytes, typ: str, remplacer: bool = False,
                     ancien_nom: Optional[str] = None) -> Tuple[bool, str]:
    """Drive d'abord (source unique), puis copie locale nommée comme par la sync :
    GPS → <nom>__<id8>.csv (_safe_local_path), tactique → data/<nom>.
    remplacer=True : nouvelle version d'un fichier existant (même nom) — contenu écrasé
    sur le serveur, mis à jour sur le Drive si possible. La copie locale étant alors plus
    récente que le Drive, la sync ne réimporte pas l'ancienne version."""
    dossier_local, dossier_drive = _IMPORT_DEST[typ]
    fid, drive_msg = None, ""
    if service is not None and dossier_drive:
        try:
            if ancien_nom and typ == "Tactique":
                # Correction de nom (journée, catégorie…) : le fichier Drive est renommé, sinon
                # la sync réimporterait l'ancien nom et le match apparaîtrait en double.
                fid = _drive_renommer(service, dossier_drive, ancien_nom, nom, contenu)
                statut = "renommé" if fid else None
                if not fid:
                    fid, statut = _drive_deposer_csv(service, dossier_drive, nom, contenu, remplacer=True)
            else:
                fid, statut = _drive_deposer_csv(service, dossier_drive, nom, contenu, remplacer=remplacer)
            drive_msg = {"créé": "déposé sur le Drive", "remplacé": "remplacé sur le Drive",
                         "renommé": f"renommé sur le Drive (ancien : {ancien_nom})"}.get(
                statut, "déjà sur le Drive (même nom, non écrasé)")
        except HttpError as e:
            drive_msg = ("⚠️ Drive en lecture seule pour l'app : enregistré sur le serveur uniquement"
                         if getattr(getattr(e, "resp", None), "status", None) == 403 or "insufficient" in str(e).lower()
                         else f"⚠️ Drive indisponible ({e.reason if hasattr(e, 'reason') else e}) : serveur uniquement")
        except Exception as e:
            drive_msg = f"⚠️ Drive indisponible ({e}) : serveur uniquement"
    if typ == "Tactique":
        chemin = os.path.join(dossier_local, nom)
    else:
        from import_csv import empreinte
        chemin = _safe_local_path(nom, fid or empreinte(contenu), dest_folder=dossier_local)
    if os.path.exists(chemin) and not remplacer and not ancien_nom:
        return False, " · ".join(x for x in [f"déjà présent sur le serveur ({os.path.basename(chemin)})", drive_msg] if x)
    _verbe = "remplacé" if os.path.exists(chemin) else ("renommé" if ancien_nom else "importé")
    _write_bytes_atomic(chemin, contenu)
    if ancien_nom and typ == "Tactique":
        _ancien = os.path.join(dossier_local, ancien_nom)
        if os.path.abspath(_ancien) != os.path.abspath(chemin) and os.path.exists(_ancien):
            os.remove(_ancien)
    return True, " · ".join(x for x in [f"{_verbe} ({os.path.relpath(chemin, DATA_FOLDER)})", drive_msg] if x)


def joueuses_saison(tac_files: list) -> list:
    """Joueuses actives sur la saison en cours : effectif de « Données joueuses.xlsx », fiches
    déjà saisies dans l'app, et joueuses vues dans les matchs de la saison (Sportscode, Bepro).
    Une seule entrée par joueuse (variantes d'orthographe rattachées, cf. sous_ensemble_flou)."""
    from gps_compilation import sous_ensemble_flou
    _t = pd.Timestamp.today()
    _y = _t.year if _t.month >= 7 else _t.year - 1
    _code = f"{_y % 100:02d}{(_y + 1) % 100:02d}"
    noms = []
    try:
        _dj = os.path.join(DATA_FOLDER, DONNEES_JOUEUSES_FILENAME)
        if not os.path.exists(_dj):
            _dj = find_local_file_by_normalized_name(DATA_FOLDER, DONNEES_JOUEUSES_FILENAME) or ""
        if _dj and os.path.exists(_dj):
            noms += [f"{v['Nom']} {v['Prénom']}".strip() for v in _load_donnees_joueuses(_dj, os.path.getmtime(_dj)).values()]
    except Exception:
        pass
    noms += list(load_fiches_joueuses().keys())
    try:
        _matchs = [t for t in tac_files if _code in str(t.get("filename", ""))] + bepro_only_matches(tac_files)
    except Exception:
        _matchs = [t for t in tac_files if _code in str(t.get("filename", ""))]
    for t in _matchs:
        df = t.get("df")
        if df is None or "Row" not in df.columns:
            continue
        _rows = df["Row"].dropna().astype(str).unique()
        # Noms d'équipe (« Angers sco », « Red Star ») : adversaire du match, Teamersaire,
        # et équipes des lignes « Transition def <équipe> ».
        _equipes = {normalize_str(t.get("adversaire") or "")}
        _equipes |= {normalize_str(r.replace("Transition def", "")) for r in _rows if r.startswith("Transition def")}
        if "Teamersaire" in df.columns:
            _equipes |= {normalize_str(x.split(",")[0]) for x in df["Teamersaire"].dropna().astype(str).unique()}
        _equipes.discard("")
        noms += [r for r in _rows
                 if looks_like_player(r) and len(r.split()) >= 2 and normalize_str(r) not in _equipes
                 and not any(k in r for k in ["Transition", "Carton", "Paris FC", "Sortie", "def "])]
    out = []
    for n in noms:
        n = " ".join(str(n).split())
        tk = nettoyer_nom_joueuse(n).split()
        if not tk:
            continue
        if any(nettoyer_nom_joueuse(o) == nettoyer_nom_joueuse(n)
               or sous_ensemble_flou(tk, nettoyer_nom_joueuse(o).split())
               or sous_ensemble_flou(nettoyer_nom_joueuse(o).split(), tk) for o in out):
            continue
        out.append(n)
    return retirer_parties(sorted(out, key=lambda x: nettoyer_nom_joueuse(x)))


# =========================
# EFFECTIF — liste unique des joueuses (Gestion → Effectif, effectif_utils.py)
# =========================
def charger_effectif() -> dict:
    """Effectif de Gestion → Effectif. Au premier appel (pas encore de data/effectif.json), il est
    créé depuis l'existant : joueuses de la saison (joueuses_saison), joueuses parties et
    correspondances déjà saisies (alias de Gestion → Joueuses, correspondances GPS)."""
    import effectif_utils as EU
    eff = EU.charger(EFFECTIF_PATH)
    if eff is not None:
        return eff
    _ps = load_player_settings()
    try:
        au_club = joueuses_saison(get_tactical_files())
    except Exception:
        au_club = list(load_fiches_joueuses().keys())
    try:
        corr = {**ALIAS_NOMS_GPS, **load_gps_name_map(), **(_ps.get("aliases") or {})}
    except Exception:
        corr = dict(_ps.get("aliases") or {})
    eff = EU.initialiser(au_club, _ps.get("parties") or {}, corr)
    enregistrer_effectif(eff)
    st.session_state["_effectif_cree"] = True
    return eff


def enregistrer_effectif(eff: dict) -> None:
    """Enregistre l'effectif et recopie les départs dans player_settings["parties"], que les
    listes de joueuses des pages utilisent encore (retirer_parties)."""
    import effectif_utils as EU
    EU.enregistrer(EFFECTIF_PATH, eff)
    _ps = load_player_settings()
    _ps["parties"] = {n: v["depart"] for n, v in eff["joueuses"].items() if v["statut"] == EU.STATUT_PARTIE}
    if save_player_settings(_ps):
        st.session_state["_player_settings"] = _ps


# ── Correspondance nom brut → nom officiel, utilisée par toutes les pages ──
# Les données (matchs, GPS, Supabase, évaluations) gardent l'orthographe de leur source ;
# canon_joueuse() la ramène au nom officiel de l'Effectif, sous la forme normalize_name_raw
# (« DUPONT JULIETTE »), celle des données de match. Les listes de joueuses (liste_effectif)
# utilisent la même forme : un nom choisi dans une liste est égal au nom dans les données.
_EFF_MEMO = {"mtime": -1.0, "eff": None, "index": {}, "canon": {}}


def _effectif_courant():
    """Effectif lu sur disque, relu seulement quand le fichier change (mémo partagé)."""
    import effectif_utils as EU
    try:
        mt = os.path.getmtime(EFFECTIF_PATH)
    except OSError:
        mt = None
    if _EFF_MEMO["mtime"] != mt:
        eff = EU.charger(EFFECTIF_PATH) if mt is not None else None
        index = {}
        if eff:
            for nom, v in eff["joueuses"].items():
                for x in [nom] + v["variantes"]:
                    index.setdefault(EU.cle(x), nom)
        _EFF_MEMO.update(mtime=mt, eff=eff, index=index, canon={})
    return _EFF_MEMO["eff"]


def nom_officiel(brut) -> Optional[str]:
    """Nom officiel (tel qu'écrit dans l'Effectif) d'une orthographe trouvée dans les données :
    nom officiel ou orthographe rattachée, sinon ressemblance quasi certaine et sans ambiguïté
    (mots contenus l'un dans l'autre à une faute près, ≥ 2 mots). None si inconnue."""
    import effectif_utils as EU
    eff = _effectif_courant()
    if not eff or not isinstance(brut, str) or not brut.strip():
        return None
    memo = _EFF_MEMO["canon"]
    if brut in memo:
        return memo[brut]
    off = _EFF_MEMO["index"].get(EU.cle(brut))
    if off is None and len(EU.mots(brut)) >= 2:
        sug = EU.suggestions(brut, eff, n=2, seuil=0.95)
        if len(sug) == 1:
            off = sug[0][0]
    memo[brut] = off
    return off


def canon_joueuse(brut):
    """Forme commune d'un nom de joueuse (normalize_name_raw du nom officiel) ; le nom brut
    inchangé s'il n'est pas rattaché à l'Effectif (« Noms à rattacher » de Gestion → Effectif)."""
    off = nom_officiel(brut)
    return normalize_name_raw(off) if off else brut


def canon_df(df, col: str):
    """Remplace les noms de la colonne `col` par leur forme commune (canon_joueuse)."""
    if not isinstance(df, pd.DataFrame) or df.empty or col not in df.columns:
        return df
    _u = df[col].dropna().unique()
    _m = {v: canon_joueuse(v) for v in _u if isinstance(v, str)}
    if any(k != v for k, v in _m.items()):
        df[col] = df[col].map(lambda v: _m.get(v, v) if isinstance(v, str) else v)
    return df


def liste_effectif(noms_donnees=None) -> list:
    """Liste de joueuses pour les menus : l'Effectif (au club ; tout l'effectif quand on
    consulte une saison passée), sous la forme commune. Avec `noms_donnees`, seulement les
    joueuses qui ont des données parmi ces noms (les noms non rattachés n'apparaissent pas)."""
    import effectif_utils as EU
    eff = _effectif_courant()
    if eff is None:
        try:
            eff = charger_effectif()
        except Exception:
            eff = None
    if not eff:  # repli : pas d'effectif lisible
        return retirer_parties(sorted({nettoyer_nom_joueuse(n) for n in (noms_donnees or []) if n}))
    noms = EU.noms(eff, EU.STATUT_CLUB if _filtre_parties_actif() else None)
    out = sorted({normalize_name_raw(n) for n in noms})
    if noms_donnees is not None:
        dispo = {canon_joueuse(n) for n in noms_donnees if isinstance(n, str)}
        out = [n for n in out if n in dispo]
    return out


TABLES_NOMS_SUPABASE = [("presence_entrainement", "Présence"), ("visites_medicales", "Médical"),
                        ("mesures_corporelles", "Mesures"), ("objectifs_joueuse", "Objectifs"),
                        ("seances_kine", "Kiné"),
                        ("objectifs_evaluations", "Évaluations objectifs")]


@st.cache_data(ttl=300, show_spinner=False)
def _noms_table_supabase(table: str) -> dict:
    """{nom saisi: nb de lignes} d'une table Supabase (lecture paginée, piège n°7)."""
    from collections import Counter
    _sb = get_supabase_client()
    if _sb is None:
        return {}
    try:
        rows, debut = [], 0
        while True:
            lot = _sb.table(table).select("joueuse").order("joueuse").range(debut, debut + 999).execute().data or []
            rows += lot
            if len(lot) < 1000:
                break
            debut += 1000
        return dict(Counter(str(r.get("joueuse") or "") for r in rows))
    except Exception:
        return {}


def _comptes_noms_supabase() -> dict:
    """{source: {nom saisi: nb de lignes}} des tables Supabase lues par l'app."""
    out = {}
    for table, lib in TABLES_NOMS_SUPABASE:
        d = _noms_table_supabase(table)
        if d:
            out[lib] = d
    return out


def orthographes_supabase(table: str, joueuse: str) -> list:
    """Toutes les orthographes sous lesquelles une joueuse est enregistrée dans une table
    Supabase (pour les requêtes .in_("joueuse", …) : une saisie ancienne sous une autre
    orthographe reste retrouvée)."""
    c = canon_joueuse(joueuse)
    out = {joueuse, nettoyer_nom_joueuse(joueuse), c}
    out |= {n for n in _noms_table_supabase(table) if n and canon_joueuse(n) == c}
    return sorted(x for x in out if x)


def _vider_caches_noms() -> None:
    """Après une modification de l'Effectif : les données déjà chargées sont relues."""
    for f in (load_visites_medicales, load_mesures_corporelles, load_objectifs_joueuses,
              load_objectifs_pour_joueuse, load_pdi_evaluations, load_objectifs_historique,
              load_objectifs_catalogue, load_seances_kine, load_projection_effectif, load_presence_for_date,
              load_presence_rate, load_rpe_joueuse, _noms_table_supabase):
        try:
            f.clear()
        except Exception:
            pass


def comptes_noms_donnees(pfc_kpi) -> dict:
    """Tous les noms de joueuses présents dans les données de l'app, par source, avec leur nombre
    de lignes : matchs, GPS (séances et matchs), évaluations, et tables Supabase."""
    c = {}
    if pfc_kpi is not None and not pfc_kpi.empty and "Player" in pfc_kpi.columns:
        c["Matchs"] = pfc_kpi["Player"].dropna().astype(str).value_counts().to_dict()
    for _k, _lib in [("gps_raw_df", "GPS séances"), ("gps_match_df", "GPS matchs")]:
        _g = st.session_state.get(_k)
        if isinstance(_g, pd.DataFrame) and not _g.empty and "Player" in _g.columns:
            c[_lib] = _g["Player"].dropna().astype(str).value_counts().to_dict()
    try:
        _ev = [d["joueur_label"] for d in load_evaluations()
               if isinstance(d, pd.DataFrame) and not d.empty and "joueur_label" in d.columns]
        if _ev:
            c["Évaluations"] = pd.concat(_ev).dropna().astype(str).value_counts().to_dict()
    except Exception:
        pass
    try:
        c.update(_comptes_noms_supabase())
    except Exception:
        pass
    return {s: {n: int(k) for n, k in d.items() if looks_like_player(n) and "PARIS FC" not in nettoyer_nom_joueuse(n)}
            for s, d in c.items()}


def _renommer_fiche_et_photo(ancien: str, nouveau: str) -> None:
    """Après un renommage ou une fusion : la fiche et la photo manuelle suivent le nom officiel."""
    fiches = load_fiches_joueuses()
    if ancien in fiches:
        f = fiches.pop(ancien)
        fiches[nouveau] = {**f, **{k: v for k, v in fiches.get(nouveau, {}).items() if v}}
        save_fiches_joueuses(fiches)
    try:
        m = load_photo_manual_mapping()
        a, n = normalize_name_raw(ancien), normalize_name_raw(nouveau)
        if a in m and a != n:
            m.setdefault(n, m[a])
            m.pop(a)
            save_photo_manual_mapping(m)
            st.session_state["photo_manual_mapping"] = m
    except Exception:
        pass


def _effectif_maj(eff: dict, message: str) -> None:
    enregistrer_effectif(eff)
    _vider_caches_noms()
    st.session_state["_eff_v"] = st.session_state.get("_eff_v", 0) + 1
    st.session_state["_eff_msg"] = message
    st.rerun()


def render_effectif(pfc_kpi=None):
    """Gestion → Effectif : la liste des joueuses qui fait foi (au club / parties), leurs fiches
    (date de naissance, latéralité, postes), leurs autres orthographes, et le rattachement des
    noms trouvés dans les données. Remplace les onglets Fiches joueuses et « Joueuses parties »."""
    import effectif_utils as EU
    st.subheader("👥 Effectif")
    st.caption("La liste des joueuses qui fait foi. Une joueuse partie disparaît des listes de la saison en cours, "
               "mais toutes ses données sont conservées et gardent son poste (références au poste, saisons passées).")
    try:
        eff = charger_effectif()
    except Exception as e:
        st.error(f"Effectif indisponible : {e}")
        return
    _v = st.session_state.get("_eff_v", 0)
    if st.session_state.pop("_effectif_cree", False):
        st.info(f"Effectif créé à partir des données existantes : {len(EU.noms(eff, EU.STATUT_CLUB))} joueuses au club, "
                f"{len(EU.noms(eff, EU.STATUT_PARTIE))} parties. Vérifie la liste ci-dessous.")
    if st.session_state.get("_eff_msg"):
        st.success(st.session_state.pop("_eff_msg"))

    # ── Ajouter une joueuse ──────────────────────────────────────────────────
    with st.expander("➕ Ajouter une joueuse", expanded=False):
        a1, a2, a3 = st.columns([3, 1.4, 1])
        _nv = a1.text_input("Nom (NOM Prénom)", key=f"eff_add_nom_{_v}", placeholder="DUPONT Juliette")
        _nv_st = a2.selectbox("Statut", [EU.STATUT_CLUB, EU.STATUT_PARTIE], format_func=EU.LIBELLES_STATUT.get,
                              key=f"eff_add_statut_{_v}")
        a3.markdown("<div style='height:1.75rem'></div>", unsafe_allow_html=True)
        if a3.button("Ajouter", key=f"eff_add_btn_{_v}", type="primary"):
            _deja = EU.resoudre(_nv, eff)
            _proches = [n for n, sc in EU.suggestions(_nv, eff) if sc >= 0.95]
            if not _nv.strip():
                st.warning("Saisir le nom de la joueuse.")
            elif _deja:
                st.warning(f"« {_nv.strip()} » est déjà dans l'effectif ({_deja}).")
            elif _proches and not st.session_state.get(f"eff_add_force_{_v}"):
                st.warning(f"Nom très proche de : {', '.join(_proches)}. S'il s'agit d'une autre joueuse, "
                           "coche la case puis clique à nouveau sur « Ajouter ».")
            else:
                _n = EU.ajouter(eff, _nv, _nv_st, date.today().isoformat() if _nv_st == EU.STATUT_PARTIE else "")
                _effectif_maj(eff, f"{_n} ajoutée à l'effectif.")
        st.checkbox("C'est bien une autre joueuse (homonyme)", key=f"eff_add_force_{_v}")

    # ── Liste + fiches ───────────────────────────────────────────────────────
    _vue = st.radio("Afficher", ["Au club", "Parties", "Toutes"], horizontal=True, key="eff_vue",
                    label_visibility="collapsed")
    _statut_vue = {"Au club": EU.STATUT_CLUB, "Parties": EU.STATUT_PARTIE}.get(_vue)
    _noms_vue = EU.noms(eff, _statut_vue)
    _lib2st = {lib: k for k, lib in EU.LIBELLES_STATUT.items()}
    lignes = []
    for n in _noms_vue:
        v = eff["joueuses"][n]
        d = get_player_demographics(n)
        _dob = pd.to_datetime(d.get("ddn", ""), dayfirst=True, errors="coerce")
        _dep = pd.to_datetime(v["depart"], errors="coerce") if v["depart"] else pd.NaT
        lignes.append({"Joueuse": n, "Statut": EU.LIBELLES_STATUT[v["statut"]],
                       "Départ": _dep.date() if pd.notna(_dep) else None,
                       "Date de naissance": _dob.date() if pd.notna(_dob) else None,
                       "Latéralité": (d.get("pied", "") if d.get("pied", "") in LATERALITES else "") or None,
                       "Poste 1": _poste_canonique(d.get("poste1", "")) or None,
                       "Poste 2": _poste_canonique(d.get("poste2", "")) or None,
                       "Orthographes": len(v["variantes"])})
    _cols = ["Joueuse", "Statut", "Départ", "Date de naissance", "Latéralité", "Poste 1", "Poste 2", "Orthographes"]
    df0 = pd.DataFrame(lignes, columns=_cols)
    _club = EU.noms(eff, EU.STATUT_CLUB)
    _manq = int(df0[df0["Statut"] == "Au club"][["Date de naissance", "Latéralité", "Poste 1"]]
                .isna().any(axis=1).sum()) if not df0.empty else 0
    st.markdown(f"**{len(_club)} joueuses au club** · {len(EU.noms(eff, EU.STATUT_PARTIE))} parties"
                + (f" · {_manq} fiche(s) incomplète(s) au club" if _manq else ""))
    ed = st.data_editor(
        df0, hide_index=True, width="stretch", key=f"effectif_ed_{_v}", num_rows="fixed",
        disabled=["Joueuse", "Orthographes"],
        column_config={
            "Statut": st.column_config.SelectboxColumn(options=list(EU.LIBELLES_STATUT.values()), required=True),
            "Départ": st.column_config.DateColumn(format="DD/MM/YYYY", help="Date de départ (joueuses parties)"),
            "Date de naissance": st.column_config.DateColumn(format="DD/MM/YYYY"),
            "Latéralité": st.column_config.SelectboxColumn(options=LATERALITES),
            "Poste 1": st.column_config.SelectboxColumn(options=POSTES_JOUEUSES),
            "Poste 2": st.column_config.SelectboxColumn(options=POSTES_JOUEUSES),
            "Orthographes": st.column_config.NumberColumn(help="Autres orthographes rattachées (voir « Modifier une joueuse »)"),
        })
    c1, c2 = st.columns([1, 1])
    if c1.button("💾 Enregistrer", type="primary", key=f"effectif_save_{_v}"):
        fiches = load_fiches_joueuses()
        n_fiche, n_statut = 0, 0
        _fc = ["Date de naissance", "Latéralité", "Poste 1", "Poste 2"]

        def _egal(x, y):
            return (pd.isna(x) and pd.isna(y)) or x == y
        for (_, a), (_, b) in zip(df0.iterrows(), ed.iterrows()):
            nom = a["Joueuse"]
            if not all(_egal(a[c], b[c]) for c in _fc):
                _ddn = pd.to_datetime(b["Date de naissance"], errors="coerce")
                fiches[nom] = {"ddn": _ddn.strftime("%d/%m/%Y") if pd.notna(_ddn) else "",
                               "pied": b["Latéralité"] or "", "poste1": b["Poste 1"] or "", "poste2": b["Poste 2"] or ""}
                n_fiche += 1
            if not (_egal(a["Statut"], b["Statut"]) and _egal(a["Départ"], b["Départ"])):
                st_ = _lib2st.get(b["Statut"], EU.STATUT_CLUB)
                _dep = pd.to_datetime(b["Départ"], errors="coerce")
                eff["joueuses"][nom]["statut"] = st_
                eff["joueuses"][nom]["depart"] = ("" if st_ == EU.STATUT_CLUB else
                                                  _dep.date().isoformat() if pd.notna(_dep) else date.today().isoformat())
                n_statut += 1
        if n_fiche and not save_fiches_joueuses(fiches):
            st.error("Fiches : enregistrement impossible.")
        elif n_fiche or n_statut:
            _effectif_maj(eff, " · ".join(x for x in [f"{n_fiche} fiche(s) enregistrée(s)" if n_fiche else "",
                                                      f"{n_statut} statut(s) modifié(s)" if n_statut else ""] if x))
        else:
            st.info("Aucune modification.")
    _x = io.BytesIO()
    with pd.ExcelWriter(_x, engine="openpyxl") as _w:
        ed.to_excel(_w, index=False, sheet_name="Effectif")
    c2.download_button("⬇️ Télécharger (Excel)", _x.getvalue(), file_name="Effectif.xlsx",
                       mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                       key="effectif_dl")

    # ── Noms à rattacher ─────────────────────────────────────────────────────
    st.divider()
    st.markdown("**🔗 Noms à rattacher**")
    with st.spinner("Recherche des noms dans les données…"):
        try:
            groupes = EU.noms_a_rattacher(comptes_noms_donnees(pfc_kpi), eff)
        except Exception as e:
            groupes = []
            st.error(f"Recherche impossible : {e}")
    if not groupes:
        st.success("Tous les noms trouvés dans les données sont rattachés à une joueuse de l'effectif.")
    else:
        st.caption(f"{len(groupes)} nom(s) trouvé(s) dans les données (matchs, GPS, évaluations, présence, médical, "
                   "objectifs) qui ne correspondent à aucune joueuse. Pour chacun, choisis la joueuse dans « Rattacher à » "
                   "— la plus proche est pré-remplie quand elle est quasi certaine —, ou ajoute-la comme nouvelle joueuse "
                   "(une ancienne joueuse : « partie », ses données restent associées à son poste), ou ignore le nom. "
                   "Laisser vide = décider plus tard.")
        _AJ_CLUB, _AJ_PART, _IGN = "➕ Nouvelle joueuse au club", "➕ Nouvelle joueuse partie", "🚫 Ignorer (pas une joueuse)"
        _opts = [_AJ_CLUB, _AJ_PART, _IGN] + EU.noms(eff)
        df_r = pd.DataFrame([{
            "Nom trouvé": g["nom"], "Lignes": g["lignes"],
            "Où": " · ".join(f"{s} ({k})" for s, k in g["sources"].items()),
            "Proches": " · ".join(f"{n} ({round(sc * 100)} %)" for n, sc in g["suggestions"]) or "—",
            "Rattacher à": g["suggestions"][0][0] if g["suggestions"] and g["suggestions"][0][1] >= 0.85 else None,
        } for g in groupes])
        ed_r = st.data_editor(
            df_r, hide_index=True, width="stretch", key=f"effectif_ratt_{_v}", num_rows="fixed",
            disabled=["Nom trouvé", "Lignes", "Où", "Proches"],
            column_config={"Rattacher à": st.column_config.SelectboxColumn(options=_opts, width="medium")})
        if st.button("💾 Appliquer", type="primary", key=f"effectif_ratt_save_{_v}"):
            n_r, n_a, n_i = 0, 0, 0
            for _, r in ed_r.iterrows():
                ch = r["Rattacher à"]
                if not ch or pd.isna(ch):
                    continue
                if ch == _IGN:
                    EU.ignorer(eff, r["Nom trouvé"])
                    n_i += 1
                elif ch in (_AJ_CLUB, _AJ_PART):
                    _p = ch == _AJ_PART
                    EU.ajouter(eff, r["Nom trouvé"], EU.STATUT_PARTIE if _p else EU.STATUT_CLUB,
                               date.today().isoformat() if _p else "")
                    n_a += 1
                elif ch in eff["joueuses"]:
                    EU.rattacher(eff, r["Nom trouvé"], ch)
                    n_r += 1
            if n_r or n_a or n_i:
                _effectif_maj(eff, " · ".join(x for x in [f"{n_r} nom(s) rattaché(s)" if n_r else "",
                                                          f"{n_a} joueuse(s) ajoutée(s)" if n_a else "",
                                                          f"{n_i} nom(s) ignoré(s)" if n_i else ""] if x))
            else:
                st.info("Aucun choix à appliquer.")
    if eff.get("ignores"):
        with st.expander(f"🚫 Noms ignorés ({len(eff['ignores'])})"):
            _rest = st.multiselect("Décocher pour les proposer à nouveau", eff["ignores"], default=eff["ignores"],
                                   key=f"eff_ign_{_v}")
            if len(_rest) != len(eff["ignores"]) and st.button("💾 Enregistrer", key=f"eff_ign_save_{_v}"):
                eff["ignores"] = list(_rest)
                _effectif_maj(eff, "Noms ignorés mis à jour.")

    # ── Modifier une joueuse ─────────────────────────────────────────────────
    st.divider()
    st.markdown("**✏️ Modifier une joueuse**")
    _tous = EU.noms(eff)
    if not _tous:
        return
    if "_eff_sel_next" in st.session_state:  # après renommage / fusion / suppression
        _nx = st.session_state.pop("_eff_sel_next")
        if _nx in _tous:
            st.session_state["eff_sel"] = _nx
        else:
            st.session_state.pop("eff_sel", None)
    if st.session_state.get("eff_sel") not in _tous:
        st.session_state.pop("eff_sel", None)
    _sel = st.selectbox("Joueuse", _tous, key="eff_sel",
                        format_func=lambda n: n + (" (partie)" if eff["joueuses"][n]["statut"] == EU.STATUT_PARTIE else ""))
    v = eff["joueuses"][_sel]
    m1, m2 = st.columns(2)
    with m1:
        _nouveau = st.text_input("Nom officiel", value=_sel, key=f"eff_ren_{_sel}_{_v}",
                                 help="L'ancien nom est gardé comme orthographe rattachée : aucune donnée n'est perdue.")
        if st.button("Renommer", key=f"eff_ren_btn_{_v}") and _nouveau.strip() not in ("", _sel):
            try:
                _n = EU.renommer(eff, _sel, _nouveau)
                _renommer_fiche_et_photo(_sel, _n)
                st.session_state["_eff_sel_next"] = _n
                _effectif_maj(eff, f"{_sel} renommée en {_n}.")
            except ValueError as e:
                st.error(str(e))
    with m2:
        _autres = [n for n in _tous if n != _sel]
        _cible = st.selectbox("Doublon : fusionner dans", [""] + _autres, key=f"eff_fus_{_sel}_{_v}",
                              help="Pour une joueuse présente deux fois : ce nom et ses orthographes passent sur l'autre.")
        if st.button("Fusionner", key=f"eff_fus_btn_{_v}") and _cible:
            EU.fusionner(eff, _sel, _cible)
            _renommer_fiche_et_photo(_sel, _cible)
            st.session_state["_eff_sel_next"] = _cible
            _effectif_maj(eff, f"{_sel} fusionnée dans {_cible}.")

    st.markdown("Autres orthographes rattachées :")
    if not v["variantes"]:
        st.caption("Aucune.")
    for _i, _var in enumerate(sorted(v["variantes"], key=EU.tri)):
        o1, o2 = st.columns([4, 1])
        o1.markdown(f"`{_var}`")
        if o2.button("Détacher", key=f"eff_det_{_sel}_{_i}_{_v}"):
            EU.detacher(eff, _sel, _var)
            _effectif_maj(eff, f"« {_var} » détaché de {_sel}.")
    r1, r2 = st.columns([4, 1])
    _ajout = r1.text_input("Ajouter une orthographe", key=f"eff_var_{_sel}_{_v}", label_visibility="collapsed",
                           placeholder="Ajouter une orthographe (ex. nom du capteur GPS)")
    if r2.button("Rattacher", key=f"eff_var_btn_{_v}") and _ajout.strip():
        _avant = EU.resoudre(_ajout, eff)
        if _avant == _sel:
            st.info("Cette orthographe est déjà rattachée à cette joueuse.")
        elif _avant and _ajout.strip().lower() == _avant.strip().lower():
            st.error(f"« {_ajout.strip()} » est le nom officiel de {_avant} : utiliser « Fusionner ».")
        else:
            EU.rattacher(eff, _ajout, _sel)
            _effectif_maj(eff, f"« {_ajout.strip()} » rattaché à {_sel}"
                               + (f" (retiré de {_avant})" if _avant else "") + ".")
    if v.get("ajout") == "manuel":
        if st.button(f"🗑️ Supprimer {_sel} de l'effectif", key=f"eff_del_{_v}",
                     help="Seulement pour une joueuse ajoutée à la main par erreur. Ses orthographes reviennent dans « Noms à rattacher »."):
            eff["joueuses"].pop(_sel, None)
            st.session_state["_eff_sel_next"] = ""
            _effectif_maj(eff, f"{_sel} supprimée de l'effectif.")

    # ── Photo de la joueuse ──────────────────────────────────────────────────
    st.markdown("**📷 Photo**")
    st.caption("Déposer la photo (JPG, PNG ou HEIC d'iPhone). Elle est redressée, convertie et associée à la "
               "joueuse en priorité sur les photos du Drive.")
    pc1, pc2 = st.columns([1, 2])
    _pj = _sel
    with pc1:
        _cur = find_photo_for_player(
            _pj, concordance=st.session_state.get("photo_concordance") or get_photo_concordance(),
            photos_index=st.session_state.get("photos_index") or build_photos_index_local()) if _pj else None
        _cur_b = load_photo_bytes(_cur) if _cur else None
        if _cur_b:
            st.image(_cur_b, width=160, caption=os.path.basename(_cur))
        else:
            st.info("Aucune photo pour cette joueuse.")
    with pc2:
        _up = st.file_uploader("Nouvelle photo", type=["jpg", "jpeg", "png", "heic", "heif", "webp"],
                               key=f"fiches_photo_up_{st.session_state.get('_fiches_photo_n', 0)}")
        if _up is not None and _pj:
            try:
                from PIL import Image as _PI, ImageOps as _PIO
                if _up.name.lower().endswith((".heic", ".heif")):
                    import pillow_heif
                    pillow_heif.register_heif_opener()
                _im = _PI.open(io.BytesIO(_up.getvalue()))
                _im = _PIO.exif_transpose(_im).convert("RGB")  # orientation du téléphone
                _im.thumbnail((800, 800))
                _buf = io.BytesIO()
                _im.save(_buf, format="JPEG", quality=90, optimize=True)
                st.image(_buf.getvalue(), width=160, caption="Aperçu")
                if st.button(f"💾 Enregistrer la photo de {_pj}", type="primary", key="fiches_photo_save"):
                    # Nom propre à la fiche : jamais écrasé par la sync des photos du Drive
                    _fn = "fiche_" + re.sub(r"[^A-Za-z0-9]+", "_", normalize_name_raw(_pj)).strip("_") + ".jpg"
                    os.makedirs(PHOTOS_FOLDER, exist_ok=True)
                    with open(os.path.join(PHOTOS_FOLDER, _fn), "wb") as _f:
                        _f.write(_buf.getvalue())
                    set_manual_photo(_pj, _fn)
                    st.session_state["_fiches_photo_n"] = st.session_state.get("_fiches_photo_n", 0) + 1
                    st.success(f"Photo de {_pj} enregistrée.")
                    st.rerun()
            except Exception as e:
                st.error(f"Image illisible : {e}")


def render_scores_bepro():
    """Score des matchs Bepro (Bepro n'exporte que les actions du Paris FC, donc pas les buts
    adverses ; le site de la FFF bloque les accès automatiques). Affiché dans l'en-tête du
    rapport individuel des matchs Bepro sans fichier Sportscode."""
    try:
        bepro = _load_bepro_cached(_bepro_folder_signature())
    except Exception:
        bepro = {}
    if not bepro:
        return
    scores = load_scores_matchs()
    st.markdown("**⚽ Scores des matchs Bepro** — Paris FC en premier (ex. `2-1`)")
    lignes = []
    for v in sorted(bepro.values(), key=lambda v: v["info"]["date"] or pd.Timestamp(0), reverse=True):
        info = v["info"]
        if info.get("date") is None:
            continue
        from bepro_utils import bepro_categorie
        cle = f"{info['date']:%Y-%m-%d}|{bepro_categorie(info) or 'U'}"
        lignes.append({"Clé": cle, "Date": info["date"].strftime("%d/%m/%Y"),
                       "Match": f"{info['home']} vs {info['away']}",
                       "Score PFC-ADV": scores.get(cle, "") or (scores.get(cle.replace("U23", "U19"), "")
                                                                 if cle.endswith("U23") else "")})
    ed = st.data_editor(pd.DataFrame(lignes), hide_index=True, width="stretch", key="scores_bepro_ed",
                        disabled=["Clé", "Date", "Match"], column_config={"Clé": None})
    if st.button("💾 Enregistrer les scores", key="scores_bepro_save"):
        ok = True
        for _, r in ed.iterrows():
            sc = str(r["Score PFC-ADV"] or "").strip().replace("–", "-").replace(" ", "")
            if sc and not re.fullmatch(r"\d{1,2}-\d{1,2}", sc):
                st.error(f"{r['Match']} : score « {r['Score PFC-ADV']} » invalide (format 2-1).")
                ok = False
                continue
            if sc:
                scores[r["Clé"]] = sc
            else:
                scores.pop(r["Clé"], None)
        if ok and save_scores_matchs(scores):
            st.success("Scores enregistrés.")


# =========================
# RECRUTEMENT — fiches des joueuses suivies (rapport individuel depuis un CSV Sportscode)
# =========================
RECRUT_DIR = os.path.join("data", "recrutement")
RECRUT_PATH = os.path.join(RECRUT_DIR, "joueuses.json")
# Familles de poste : population de comparaison des scores KPI (joueuses du centre au même poste)
FAMILLES_POSTE = {
    "Gardienne de But": "Gardienne", "Défenseure Centrale Droit": "Centrale", "Défenseure Centrale Gauche": "Centrale",
    "Latérale Droit": "Latérale", "Latérale Gauche": "Latérale", "Milieu Défensif": "Milieu défensif",
    "Milieu Offensive Droit": "Milieu offensif", "Milieu Offensive Gauche": "Milieu offensif",
    "Attaquante": "Attaquante", "Attaquante Excentrée Droit": "Excentrée", "Attaquante Excentrée Gauche": "Excentrée",
}
RECRUT_MIN_POPULATION = 8   # lignes-matchs minimum au poste, sinon tout le centre


def load_recrutement() -> dict:
    try:
        with open(RECRUT_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_recrutement(data: dict) -> None:
    _write_bytes_atomic(RECRUT_PATH, json.dumps(data, ensure_ascii=False, indent=1).encode("utf-8"))


def lire_csv_recrutement(chemin_ou_bytes) -> pd.DataFrame:
    if isinstance(chemin_ou_bytes, (bytes, bytearray)):
        import tempfile
        with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as tf:
            tf.write(chemin_ou_bytes)
            tmp = tf.name
        try:
            return nettoyer_tags_sportscode(read_csv_auto(tmp))
        finally:
            os.remove(tmp)
    return nettoyer_tags_sportscode(read_csv_auto(chemin_ou_bytes))


def lignes_joueuses_csv(df: pd.DataFrame) -> list:
    """Valeurs de Row qui portent des actions individuelles (candidates « la joueuse »)."""
    if df is None or "Row" not in df.columns:
        return []
    d = df[df["Row"].notna()]
    if "Action" in d.columns:
        d = d[d["Action"].notna()]
    vc = d["Row"].astype(str).str.strip().value_counts()
    return [r for r in vc.index if r.upper() not in ("START", "PFC") and not r.lower().startswith("transition")]


def famille_poste(poste: str) -> str:
    return FAMILLES_POSTE.get(poste or "", "")


def _population_poste(pfc_kpi_all: pd.DataFrame, famille: str) -> Tuple[pd.DataFrame, str]:
    """Lignes-matchs des joueuses du centre de la même famille de poste (poste 1 de la fiche)."""
    if pfc_kpi_all is None or pfc_kpi_all.empty:
        return pd.DataFrame(), "aucune référence"
    if famille:
        fam = {p: famille_poste(_poste_canonique(get_player_demographics(p).get("poste1", "")))
               for p in pfc_kpi_all["Player"].dropna().astype(str).unique()}
        pop = pfc_kpi_all[pfc_kpi_all["Player"].astype(str).map(fam) == famille]
        if len(pop) >= RECRUT_MIN_POPULATION:
            return pop, f"{pop['Player'].nunique()} joueuses du centre au poste « {famille} »"
    return pfc_kpi_all, "toutes les joueuses du centre (trop peu de joueuses au même poste)"


def kpi_joueuse_suivie(df: pd.DataFrame, nom: str, minutes: float, pfc_kpi_all: pd.DataFrame,
                       famille: str) -> Tuple[dict, str]:
    """Scores KPI (radar du rapport) d'une joueuse suivie sur un match : mêmes stats et formules
    que les matchs du centre (create_data → par 90 min → create_metrics/create_kpis), percentiles
    calculés parmi les matchs des joueuses du centre au même poste."""
    joueurs = df[df["Row"].astype(str).str.strip() == nom].copy()
    if joueurs.empty or not minutes:
        return {}, ""
    joueurs["Row_clean"] = joueurs["Row"].astype(str).apply(nettoyer_nom_equipe)
    canon = nettoyer_nom_joueuse(nom)
    duree = pd.DataFrame({"Player": [canon], "Temps de jeu (en minutes)": [float(minutes)]})
    stats = create_data(pd.DataFrame(), joueurs, False, duration_df=duree)
    stats = stats[stats["Player"] == canon] if not stats.empty else stats
    if stats.empty:
        return {}, ""
    num = [c for c in stats.columns if pd.api.types.is_numeric_dtype(stats[c]) and c != "Temps de jeu (en minutes)"]
    stats[num] = stats[num].astype(float)
    for c in num:
        if c != "Buts" and "Pourcentage" not in c:
            stats[c] = stats[c] * 90.0 / float(minutes)
    pop, base = _population_poste(pfc_kpi_all, famille)
    cols = [c for c in stats.columns if c in pop.columns] if not pop.empty else list(stats.columns)
    tout = pd.concat([stats[cols], pop[cols]], ignore_index=True) if not pop.empty else stats[cols].copy()
    tout = create_kpis(create_metrics(tout))
    ligne = tout.iloc[0]
    return {k: float(ligne[k]) for k in REPORT_SPIDER_KPIS if k in ligne and pd.notna(ligne[k])}, base


# ── Fiche d'observation qualitative (modèle « Fiche d'observation joueuse » Paris FC Academy)
OBS_CRITERES = {
    "Technique": ["Qualité 1ère touche", "Technique sous pression", "Qualité de passe", "Conduite de balle",
                  "Duel 1c1", "Jeu long", "Finition", "Jeu de tête"],
    "Tactique": ["1ère intention vers l'avant", "Prise d'information", "Utilisation des espaces", "Placement défensif",
                 "Connexion partenaires", "Lecture du jeu", "Replacement défensif"],
    "Physique": ["Vitesse", "Explosivité", "Endurance", "Répétition des efforts", "Force / Duel", "Pilotage des appuis"],
    "Mental": ["Écoute", "Concentration", "Engagement", "Résilience après erreur", "Communication", "Leadership",
               "Gestion de la pression"],
}
OBS_ICONES = {"Technique": "⚽", "Tactique": "✳️", "Physique": "🏃", "Mental": "🧠"}
# Postes du terrain de la fiche : (code, libellé, x %, y %) — attaque vers le haut
OBS_POSTES = [("AT", "Avant-centre", 50, 9), ("AG", "Ailier gauche", 15, 21), ("AD", "Ailier droite", 85, 21),
              ("MO", "Milieu offensif", 50, 33), ("MCG", "Milieu centre", 32, 46), ("MCD", "Milieu centre", 68, 46),
              ("DG", "Latérale gauche", 12, 61), ("DD", "Latérale droite", 88, 61), ("DCG", "Défense centrale", 35, 70),
              ("DCD", "Défense centrale", 65, 70), ("GB", "Gardienne", 50, 84)]
OBS_POTENTIEL = ["Non retenue", "À suivre", "Potentiel régional", "Potentiel national", "Haut potentiel à signer"]
OBS_RECO = ["Prioritaire", "À suivre", "Revoir", "Non prioritaire"]
OBS_ECHELLE = {5: "Excellent", 4: "Très bon", 3: "Bon", 2: "À renforcer", 1: "Faible"}


def obs_moyennes(notes: dict) -> dict:
    """Moyenne /5 de chaque bloc (critères notés seulement)."""
    out = {}
    for bloc, items in OBS_CRITERES.items():
        v = [notes.get(f"{bloc}|{i}") for i in items if notes.get(f"{bloc}|{i}")]
        out[bloc] = round(sum(v) / len(v), 1) if v else None
    return out


def _obs_radar_svg(moy: dict, taille: int = 190) -> str:
    """Radar 4 axes (Mental en haut, Tactique à droite, Physique en bas, Technique à gauche)."""
    marge = 78   # place des libellés à gauche / à droite
    c, r = taille / 2, taille / 2 - 26
    axes = [("Mental", 0, -1), ("Tactique", 1, 0), ("Physique", 0, 1), ("Technique", -1, 0)]
    grille = "".join(
        f'<polygon points="{" ".join(f"{c + dx * r * k / 5:.1f},{c + dy * r * k / 5:.1f}" for _, dx, dy in axes)}" '
        f'fill="none" stroke="rgba(255,255,255,{0.35 if k == 5 else 0.14})" stroke-width="1"/>' for k in range(1, 6))
    rayons = "".join(f'<line x1="{c}" y1="{c}" x2="{c + dx * r}" y2="{c + dy * r}" stroke="rgba(255,255,255,.18)"/>'
                     for _, dx, dy in axes)
    pts = " ".join(f"{c + dx * r * (moy.get(n) or 0) / 5:.1f},{c + dy * r * (moy.get(n) or 0) / 5:.1f}" for n, dx, dy in axes)
    lab = "".join(
        f'<text x="{c + dx * (r + 8)}" y="{c + dy * (r + 13) + 4}" text-anchor="{"start" if dx > 0 else "end" if dx < 0 else "middle"}" font-size="11.5" font-weight="700" '
        f'fill="#FFFFFF">{n}{f" {moy[n]:.1f}" if moy.get(n) else ""}</text>' for n, dx, dy in axes)
    return (f'<svg viewBox="{-marge} 0 {taille + 2 * marge} {taille}" width="100%" style="max-height:{taille}px">{grille}{rayons}'
            f'<polygon points="{pts}" fill="rgba(31,168,224,.38)" stroke="#1FA8E0" stroke-width="2"/>{lab}</svg>')


def _obs_terrain_svg(postes: list) -> str:
    sel = set(postes or [])
    principal = postes[0] if postes else None
    terrain = ('<rect x="2" y="2" width="96" height="96" rx="1.5" fill="#2E7D32" stroke="#FFF" stroke-width=".5"/>'
               + "".join(f'<rect x="2" y="{2 + i * 9.6}" width="96" height="4.8" fill="rgba(255,255,255,.05)"/>' for i in range(10))
               + '<line x1="2" y1="50" x2="98" y2="50" stroke="#FFF" stroke-width=".5"/>'
               '<circle cx="50" cy="50" r="9" fill="none" stroke="#FFF" stroke-width=".5"/>'
               '<rect x="30" y="2" width="40" height="14" fill="none" stroke="#FFF" stroke-width=".5"/>'
               '<rect x="30" y="84" width="40" height="14" fill="none" stroke="#FFF" stroke-width=".5"/>')
    pions = ""
    for code, lib, x, y in OBS_POSTES:
        on = code in sel
        fond = "#1FA8E0" if code == principal else ("#9FD8F2" if on else "#0E2B5E")
        txt = "#061A40" if on else "#FFFFFF"
        pions += (f'<circle cx="{x}" cy="{y}" r="4.3" fill="{fond}" stroke="#FFF" stroke-width=".6"/>'
                  f'<text x="{x}" y="{y + 1.3}" text-anchor="middle" font-size="3.2" font-weight="800" fill="{txt}">{code[:2]}</text>'
                  f'<text x="{x}" y="{y + 7.4}" text-anchor="middle" font-size="2.5" fill="#FFF" '
                  f'opacity="{1 if on else .7}">{lib}</text>')
    return f'<svg viewBox="0 0 100 100" width="100%">{terrain}{pions}</svg>'


def build_fiche_observation_html(j: dict, obs: dict, photo_b64: str = "") -> str:
    """Fiche d'observation imprimable (A4 portrait), charte des rapports (navy / bleu ciel)."""
    e = _esc
    notes = obs.get("notes", {})
    moy = obs_moyennes(notes)
    nom = " ".join(x for x in [j.get("nom", ""), j.get("prenom", "")] if x)
    _d = pd.to_datetime(obs.get("date"), errors="coerce")
    date_txt = _d.strftime("%d/%m/%Y") if pd.notna(_d) else "—"
    postes_lib = ", ".join(next((f"{l} ({c})" for c, l, *_ in OBS_POSTES if c == p), p) for p in obs.get("postes", []))

    def ligne(lbl, val):
        return f'<div class="r"><span class="rl">{lbl}</span><span class="rv">{e(str(val)) if val not in (None, "") else "—"}</span></div>'

    def bloc_eval(bloc):
        rows = ""
        for it in OBS_CRITERES[bloc]:
            n = notes.get(f"{bloc}|{it}") or 0
            ronds = "".join(f'<span class="dot{" on" if k <= n else ""}"></span>' for k in range(1, 6))
            rows += f'<div class="ev"><span>{e(it)}</span><span class="dots">{ronds}</span></div>'
        m = moy.get(bloc)
        return (f'<div class="card"><div class="bt"><span>{OBS_ICONES[bloc]} {bloc.upper()}</span>'
                f'<span class="sc5">{f"{m:.1f}" if m else "—"} <small>/ 5</small></span></div>{rows}</div>')

    def puces(lst):
        lst = [x for x in (lst or []) if str(x).strip()] or ["—"]
        return "".join(f'<div class="pu"><span class="o"></span>{e(x)}</div>' for x in lst)

    def cases(options, choix):
        return "".join(f'<div class="cb"><span class="box{" on" if o == choix else ""}">{"✓" if o == choix else ""}</span>{e(o)}</div>'
                       for o in options)

    photo = (f'<img src="{photo_b64}" class="photo"/>' if photo_b64
             else f'<div class="ph">{e("".join(x[0] for x in nom.split()[:2]).upper())}</div>')
    adn = "".join(f'<div class="adn"><div class="adt">{v.upper()}</div><div class="adx">{e(obs.get("adn", {}).get(v, "")) or "&nbsp;"}</div></div>'
                  for v in ("Rigueur", "Excellence", "Engagement"))
    note20 = obs.get("note20")
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8">
<link href="https://fonts.googleapis.com/css2?family=Unbounded:wght@600;800&family=Inter:wght@400;500;700&display=swap" rel="stylesheet">
<style>
*{{margin:0;padding:0;box-sizing:border-box}}
body{{background:#020B1F;display:flex;justify-content:center;padding:6px;-webkit-print-color-adjust:exact;print-color-adjust:exact}}
.page{{width:210mm;height:297mm;overflow:hidden;background:{('url(' + _report_background_uri() + ') center/cover,') if _report_background_uri() else ''}#0A2453;
  font-family:Inter,sans-serif;color:#E6EEF8;display:flex;flex-direction:column}}
.hdr{{display:flex;align-items:center;gap:14px;padding:10px 20px;background:#061A40;border-bottom:2px solid #1FA8E0}}
.hdr img{{width:52px;height:52px;object-fit:contain}}
.tt{{font-family:Unbounded,sans-serif;font-weight:800;font-size:22px;color:#FFF;line-height:1}}
.st{{font-size:11px;font-weight:700;letter-spacing:2.4px;color:#1FA8E0;margin-top:6px}}
.hr{{margin-left:auto;text-align:right;font-size:10px;letter-spacing:1.8px;color:#9FB8D8}}
.body{{padding:9px 14px;display:flex;flex-direction:column;gap:8px;flex:1;min-height:0}}
.g{{display:grid;gap:8px}}
.card{{background:rgba(16,46,100,.55);border:1px solid rgba(255,255,255,.16);border-radius:12px;padding:7px 11px}}
.ct{{font-size:10.5px;font-weight:700;letter-spacing:1.6px;text-transform:uppercase;color:#1FA8E0;margin-bottom:6px}}
.r{{display:flex;justify-content:space-between;gap:8px;padding:2px 0;border-bottom:1px solid rgba(255,255,255,.09);font-size:11px}}
.r:last-child{{border-bottom:none}} .rl{{color:#9FB8D8}} .rv{{font-weight:700;color:#FFF;text-align:right}}
.adn{{flex:1;padding:0 8px;border-left:1px solid rgba(255,255,255,.14)}} .adn:first-child{{border-left:none}}
.adt{{font-family:Unbounded,sans-serif;font-size:10.5px;font-weight:600;color:#FFF;margin-bottom:5px}} .adx{{font-size:10.5px;line-height:1.35}}
.quote{{margin-top:10px;font-style:italic;font-size:10px;letter-spacing:1.5px;color:#9FD8F2;text-align:center}}
.photo{{width:100%;height:100%;object-fit:cover;object-position:top center;border-radius:10px}}
.ph{{height:100%;display:flex;align-items:center;justify-content:center;background:linear-gradient(180deg,#F2F5FA,#C9D6E8);border-radius:10px;
  font-family:Unbounded,sans-serif;font-size:40px;font-weight:800;color:#6C84A8}}
.bt{{display:flex;justify-content:space-between;align-items:baseline;font-size:11px;font-weight:700;letter-spacing:1.4px;color:#1FA8E0;
  border-bottom:2px solid #1FA8E0;padding-bottom:4px;margin-bottom:4px}}
.sc5{{font-family:Unbounded,sans-serif;font-size:15px;color:#FFF;letter-spacing:0}} .sc5 small{{font-size:9px;color:#9FB8D8}}
.ev{{display:flex;justify-content:space-between;align-items:center;font-size:10.3px;padding:1.6px 0}}
.dots{{display:flex;gap:3px}} .dot{{width:10px;height:10px;border-radius:50%;border:1.4px solid #9FD8F2}} .dot.on{{background:#1FA8E0;border-color:#1FA8E0}}
.pu{{display:flex;align-items:center;gap:8px;font-size:11px;padding:3px 0;border-bottom:1px solid rgba(255,255,255,.09)}}
.o{{width:11px;height:11px;border-radius:50%;border:1.6px solid #1FA8E0;flex-shrink:0}}
.cb{{display:flex;align-items:center;gap:8px;font-size:11px;padding:2px 0}}
.box{{width:13px;height:13px;border:1.6px solid #9FD8F2;border-radius:3px;display:flex;align-items:center;justify-content:center;font-size:10px;color:#061A40;font-weight:800}}
.box.on{{background:#1FA8E0;border-color:#1FA8E0}}
.n20{{font-family:Unbounded,sans-serif;font-size:30px;font-weight:800;color:#FFF;text-align:center}} .n20 small{{font-size:14px;color:#9FB8D8}}
.leg{{font-size:9.5px;color:#9FB8D8;line-height:1.5}}
.txt{{font-size:11px;line-height:1.45;white-space:pre-wrap}}
.ftr{{display:flex;justify-content:space-between;padding:6px 18px;background:#061A40;font-size:9px;letter-spacing:1.4px;color:#6E88AE}}
@media print{{body{{padding:0;background:#0A2453}} @page{{size:A4 portrait;margin:0}}}}
</style></head><body><div class="page">
<div class="hdr"><img src="https://i.postimg.cc/J4vyzjXG/Logo-Paris-FC.png"/>
 <div><div class="tt">FICHE D'OBSERVATION</div><div class="st">JOUEUSE · {e(nom.upper())}</div></div>
 <div class="hr">RIGUEUR | EXCELLENCE | ENGAGEMENT</div></div>
<div class="body">
 <div class="g" style="grid-template-columns:1.15fr 1.25fr .8fr">
  <div class="card"><div class="ct">Informations générales</div>
   {ligne("Nom - Prénom", nom)}{ligne("Club", j.get("club"))}{ligne("Date", date_txt)}{ligne("Compétition", obs.get("competition"))}
   {ligne("Adversaire", obs.get("adversaire"))}{ligne("Catégorie", obs.get("categorie"))}{ligne("Poste observé", postes_lib)}
   {ligne("Pied fort", obs.get("pied") or j.get("pied"))}{ligne("Temps de jeu", f"{obs['minutes']} min" if obs.get("minutes") else "")}
   {ligne("Observateur", obs.get("observateur"))}</div>
  <div class="card"><div class="ct">ADN Paris FC</div><div style="display:flex">{adn}</div>
   <div class="quote">« DES JOUEUSES D'AUJOURD'HUI, LE PARIS FC DE DEMAIN »</div></div>
  <div class="card" style="padding:6px">{photo}</div>
 </div>
 <div class="g" style="grid-template-columns:.95fr 2fr">
  <div class="card"><div class="ct">Positionnement sur le terrain</div>{_obs_terrain_svg(obs.get("postes", []))}</div>
  <div class="g" style="grid-template-columns:1fr 1fr">{bloc_eval("Technique")}{bloc_eval("Tactique")}{bloc_eval("Physique")}{bloc_eval("Mental")}</div>
 </div>
 <div class="g" style="grid-template-columns:1fr 1fr 1fr">
  <div class="card"><div class="ct">Radar du profil</div><div style="display:flex;align-items:center;gap:8px">
   <div style="flex:1">{_obs_radar_svg(moy)}</div>
   <div class="leg"><b>Légende</b><br>{"<br>".join(f"{k} - {v}" for k, v in OBS_ECHELLE.items())}</div></div></div>
  <div class="card"><div class="ct">➕ Qualités fortes</div>{puces(obs.get("qualites"))}</div>
  <div class="card"><div class="ct">📈 Axes de progression</div>{puces(obs.get("axes"))}</div>
 </div>
 <div class="g" style="grid-template-columns:.9fr 1.5fr .9fr">
  <div class="card"><div class="ct">⭐ Potentiel</div>{cases(OBS_POTENTIEL, obs.get("potentiel"))}</div>
  <div class="card"><div class="ct">Appréciation générale</div><div class="txt">{e(obs.get("appreciation", "")) or "—"}</div></div>
  <div class="g"><div class="card"><div class="ct">⭐ Note globale</div><div class="n20">{note20 if note20 not in (None, "") else "—"}<small> / 20</small></div></div>
   <div class="card"><div class="ct">Recommandation</div>{cases(OBS_RECO, obs.get("recommandation"))}</div></div>
 </div>
</div>
<div class="ftr"><span>PARIS FC | CENTRE DE FORMATION</span><span>#PLUSLOINENSEMBLE</span></div>
</div></body></html>"""


def _recrutement_observations(jid, j, nom_aff, _ph):
    """Fiches d'observation qualitatives d'une joueuse suivie (formulaire + fiche imprimable)."""
    obs_list = j.get("observations", [])
    _lib = {o["id"]: f"{pd.to_datetime(o['date']).strftime('%d/%m/%Y') if o.get('date') else '?'} · "
                     f"{o.get('adversaire') or 'Adversaire ?'} · {o.get('observateur') or ''}" for o in obs_list}
    c1, c2 = st.columns([3, 1], vertical_alignment="bottom")
    # Fiche à présélectionner après un enregistrement (le sélecteur ne peut pas être modifié
    # une fois affiché dans le même passage)
    if f"_obs_sel_apres_{jid}" in st.session_state:
        st.session_state[f"obs_sel_{jid}"] = st.session_state.pop(f"_obs_sel_apres_{jid}")
    choix = c1.selectbox("Fiche", ["__nouvelle__"] + [o["id"] for o in sorted(obs_list, key=lambda o: o.get("date", ""), reverse=True)],
                         format_func=lambda k: "➕ Nouvelle fiche d'observation" if k == "__nouvelle__" else _lib[k],
                         key=f"obs_sel_{jid}")
    o = next((x for x in obs_list if x["id"] == choix), {})
    if o and c2.button("🗑️ Supprimer", key=f"obs_del_{jid}_{choix}", width="stretch"):
        st.session_state[f"obs_conf_{jid}"] = choix
    if st.session_state.get(f"obs_conf_{jid}") == choix and o:
        st.warning("Supprimer définitivement cette fiche d'observation ?")
        k1, k2 = st.columns(2)
        if k1.button("Oui, supprimer", key=f"obs_ok_{jid}_{choix}", type="primary"):
            d = load_recrutement()
            d[jid]["observations"] = [x for x in d[jid].get("observations", []) if x["id"] != choix]
            save_recrutement(d)
            st.session_state.pop(f"obs_conf_{jid}", None)
            st.rerun()
        if k2.button("Annuler", key=f"obs_ko_{jid}_{choix}"):
            st.session_state.pop(f"obs_conf_{jid}", None)
            st.rerun()

    with st.expander("✏️ Remplir / modifier la fiche" if o else "✏️ Remplir la fiche", expanded=not o):
        cle = f"obs_{jid}_{choix}"
        with st.form(cle):
            st.markdown("##### Informations générales")
            a1, a2, a3 = st.columns(3)
            _d = pd.to_datetime(o.get("date"), errors="coerce")
            dte = a1.date_input("Date", value=None if pd.isna(_d) else _d.date(), format="DD/MM/YYYY")
            comp = a2.text_input("Compétition", value=o.get("competition", ""))
            adv = a3.text_input("Adversaire", value=o.get("adversaire", ""))
            b1, b2, b3, b4 = st.columns(4)
            cat = b1.text_input("Catégorie", value=o.get("categorie", ""))
            _pieds = ["", "Droit", "Gauche", "Ambidextre"]
            _p0 = o.get("pied") or {"Droitière": "Droit", "Gauchère": "Gauche", "Ambidextre": "Ambidextre"}.get(j.get("pied", ""), "")
            pied = b2.selectbox("Pied fort", _pieds, index=_pieds.index(_p0) if _p0 in _pieds else 0)
            mins = b3.number_input("Temps de jeu (min)", 0, 130, value=int(o.get("minutes") or 0))
            obsv = b4.text_input("Observateur", value=o.get("observateur") or str(st.session_state.get("user_profile", "")))
            _codes = [c for c, *_ in OBS_POSTES]
            postes = st.multiselect("Positionnement sur le terrain (le 1er = poste principal)", _codes,
                                    default=[p for p in o.get("postes", []) if p in _codes],
                                    format_func=lambda c: next(f"{c} · {l}" for cc, l, *_ in OBS_POSTES if cc == c))
            st.markdown("##### ADN Paris FC")
            d1, d2, d3 = st.columns(3)
            adn = {v: col.text_area(v, value=o.get("adn", {}).get(v, ""), height=80)
                   for v, col in zip(("Rigueur", "Excellence", "Engagement"), (d1, d2, d3))}
            st.markdown("##### Évaluation (1 = faible · 3 = bon · 5 = excellent)")
            notes = {}
            for ligne_blocs in (("Technique", "Tactique"), ("Physique", "Mental")):
                cols = st.columns(2)
                for bloc, col in zip(ligne_blocs, cols):
                    with col:
                        st.markdown(f"**{OBS_ICONES[bloc]} {bloc}**")
                        for it in OBS_CRITERES[bloc]:
                            k = f"{bloc}|{it}"
                            v0 = o.get("notes", {}).get(k)
                            notes[k] = st.radio(it, [1, 2, 3, 4, 5], index=(v0 - 1) if v0 else None, horizontal=True,
                                                key=f"{cle}_{k}")
            st.markdown("##### Synthèse")
            e1, e2 = st.columns(2)
            qual = [e1.text_input(f"Qualité forte {i + 1}", value=(o.get("qualites") or ["", "", "", ""] + [""] * 4)[i])
                    for i in range(4)]
            axes = [e2.text_input(f"Axe de progression {i + 1}", value=(o.get("axes") or [""] * 4 + [""] * 4)[i])
                    for i in range(4)]
            f1, f2, f3 = st.columns([1.2, 2, 1.2])
            pot = f1.radio("Potentiel", OBS_POTENTIEL, index=OBS_POTENTIEL.index(o["potentiel"]) if o.get("potentiel") in OBS_POTENTIEL else None)
            appr = f2.text_area("Appréciation générale", value=o.get("appreciation", ""), height=170)
            note20 = f3.number_input("Note globale (/20)", 0.0, 20.0, value=float(o.get("note20") or 0.0), step=0.5,
                                     help="Laisser à 0 pour la calculer d'après la moyenne des 4 blocs (× 4).")
            reco = f3.radio("Recommandation", OBS_RECO, index=OBS_RECO.index(o["recommandation"]) if o.get("recommandation") in OBS_RECO else None)
            if st.form_submit_button("💾 Enregistrer la fiche", type="primary"):
                if dte is None:
                    st.error("La date est obligatoire.")
                else:
                    import uuid
                    notes_ok = {k: int(v) for k, v in notes.items() if v}
                    moy = [m for m in obs_moyennes(notes_ok).values() if m]
                    fiche = {"id": o.get("id") or uuid.uuid4().hex[:10], "date": dte.isoformat(), "competition": comp.strip(),
                             "adversaire": adv.strip(), "categorie": cat.strip(), "pied": pied, "minutes": int(mins) or None,
                             "observateur": obsv.strip(), "postes": postes, "adn": {k: v.strip() for k, v in adn.items()},
                             "notes": notes_ok, "qualites": [q.strip() for q in qual], "axes": [a.strip() for a in axes],
                             "potentiel": pot, "appreciation": appr.strip(), "recommandation": reco,
                             "note20": note20 if note20 else (round(sum(moy) / len(moy) * 4, 1) if moy else None)}
                    d = load_recrutement()
                    lst = [x for x in d[jid].get("observations", []) if x["id"] != fiche["id"]] + [fiche]
                    d[jid]["observations"] = lst
                    save_recrutement(d)
                    st.session_state[f"_obs_sel_apres_{jid}"] = fiche["id"]
                    st.rerun()

    if o:
        _pb64 = ""
        if _ph and os.path.exists(_ph):
            import base64 as _b64o
            with open(_ph, "rb") as _fh:
                _pb64 = "data:image/jpeg;base64," + _b64o.b64encode(_fh.read()).decode()
        _afficher_rapport_imprimable(build_fiche_observation_html(j, o, _pb64), f"obs_{jid}", portrait=True)


def _afficher_rapport_imprimable(html_rapport: str, cle: str, portrait: bool = False) -> None:
    _html_js = json.dumps(html_rapport).replace('</script', '<\\/script')
    _pjs = ('<script>function pr(){var w=window.open("","_blank","width=1200,height=900");'
            'var _h=' + _html_js + ';'
            'w.document.write(\'<!DOCTYPE html><html><head><meta charset="utf-8">\'+'
            '\'<style>@page{size:A4 ' + ("portrait" if portrait else "landscape") + ';margin:0}body{margin:0;background:#0A2453}</style>\'+'
            '\'</head><body>\'+_h+\'</body></html>\');'
            'w.document.close();setTimeout(()=>w.print(),800);}</script>'
            '<button onclick="pr()" style="background:#1FA8E0;color:#061A40;border:none;'
            'border-radius:999px;padding:8px 18px;font-family:Inter,sans-serif;'
            'font-size:13px;font-weight:700;cursor:pointer;margin-bottom:10px;">'
            '\U0001f5a8\ufe0f Imprimer / A4</button>')
    st.iframe(_pjs, height=55)
    st.iframe(html_rapport, height=1150 if portrait else 820)


def _dialog_joueuse_suivie(jid=None):
    data = load_recrutement()
    j = data.get(jid, {}) if jid else {}

    def _fermer():
        st.session_state.pop("_rec_dialog", None)

    @st.dialog("Modifier la joueuse" if jid else "Nouvelle joueuse suivie", width="large", on_dismiss=_fermer)
    def _d():
        c1, c2 = st.columns(2)
        nom = c1.text_input("Nom", value=j.get("nom", ""), key=f"rec_nom_{jid}")
        prenom = c2.text_input("Prénom", value=j.get("prenom", ""), key=f"rec_prenom_{jid}")
        c3, c4 = st.columns(2)
        club = c3.text_input("Club", value=j.get("club", ""), key=f"rec_club_{jid}")
        _ddn = pd.to_datetime(j.get("ddn"), errors="coerce")
        ddn = c4.date_input("Date de naissance", value=None if pd.isna(_ddn) else _ddn.date(),
                            min_value=date(1990, 1, 1), max_value=date.today(), format="DD/MM/YYYY",
                            key=f"rec_ddn_{jid}")
        c5, c6 = st.columns(2)
        _pieds = [""] + LATERALITES
        pied = c5.selectbox("Pied fort", _pieds, index=_pieds.index(j.get("pied", "")) if j.get("pied", "") in _pieds else 0,
                            key=f"rec_pied_{jid}")
        _postes = [""] + POSTES_JOUEUSES
        poste = c6.selectbox("Poste", _postes, index=_postes.index(j.get("poste", "")) if j.get("poste", "") in _postes else 0,
                             key=f"rec_poste_{jid}")
        photo = st.file_uploader("Photo (facultatif)", type=["jpg", "jpeg", "png", "heic", "webp"], key=f"rec_photo_{jid}")
        if st.button("💾 Enregistrer", type="primary", disabled=not nom.strip(), key=f"rec_save_{jid}"):
            import uuid
            _id = jid or uuid.uuid4().hex[:10]
            fiche = {**j, "nom": nom.strip().upper(), "prenom": prenom.strip(), "club": club.strip(),
                     "ddn": ddn.isoformat() if ddn else "", "pied": pied, "poste": poste,
                     "matchs": j.get("matchs", [])}
            if photo is not None:
                from trombi_utils import image_vignette_jpeg
                try:
                    if photo.name.lower().endswith(".heic"):
                        import pillow_heif
                        pillow_heif.register_heif_opener()
                    _f = f"{_id}.jpg"
                    _write_bytes_atomic(os.path.join(RECRUT_DIR, "photos", _f), image_vignette_jpeg(photo.getvalue()))
                    fiche["photo"] = _f
                except Exception as e:
                    st.error(f"Photo illisible : {e}")
                    return
            d = load_recrutement()
            d[_id] = fiche
            save_recrutement(d)
            st.session_state["rec_sel"] = _id
            _fermer()
            st.rerun()
    _d()


def render_recrutement(pfc_kpi_all=None):
    """Joueuses suivies : fiche d'identité + matchs codés sous Sportscode → rapport individuel
    (même format que les joueuses du centre), radar comparé aux joueuses du centre au même poste."""
    st.header("🔎 Recrutement")
    data = load_recrutement()
    c1, c2 = st.columns([3, 1], vertical_alignment="bottom")
    # Fenêtre ouverte mémorisée (fermée par Enregistrer ou la croix) : elle reste ouverte
    # pendant la saisie même si un widget relance toute la page.
    if c2.button("➕ Nouvelle joueuse", width="stretch", key="rec_new"):
        st.session_state["_rec_dialog"] = "__nouvelle__"
    if st.session_state.get("_rec_dialog") == "__nouvelle__":
        _dialog_joueuse_suivie(None)
    if not data:
        st.info("Aucune joueuse suivie : clique sur « ➕ Nouvelle joueuse ».")
        return
    ids = sorted(data, key=lambda k: (data[k].get("nom", ""), data[k].get("prenom", "")))
    lib = {k: " ".join(x for x in [data[k].get("nom", ""), data[k].get("prenom", "")] if x)
           + (f" — {data[k]['club']}" if data[k].get("club") else "") for k in ids}
    if st.session_state.get("rec_sel") not in ids:
        st.session_state["rec_sel"] = ids[0]
    jid = c1.selectbox("Joueuse suivie", ids, format_func=lambda k: lib[k], key="rec_sel")
    j = data[jid]
    nom_aff = " ".join(x for x in [j.get("nom", ""), j.get("prenom", "")] if x)

    # Identité
    ci1, ci2, ci3 = st.columns([1, 3, 1])
    _ph = os.path.join(RECRUT_DIR, "photos", j.get("photo", "")) if j.get("photo") else ""
    if _ph and os.path.exists(_ph):
        ci1.image(_ph, width=120)
    _age = ""
    if j.get("ddn"):
        _d = pd.to_datetime(j["ddn"]); _t = date.today()
        _age = f" ({_t.year - _d.year - ((_t.month, _t.day) < (_d.month, _d.day))} ans)"
    ci2.markdown(f"### {_esc(nom_aff)}")
    ci2.markdown(" · ".join(_esc(x) for x in [j.get("club", ""), j.get("poste", ""),
                                               f"pied {j['pied'].lower()}" if j.get("pied") else "",
                                               (pd.to_datetime(j["ddn"]).strftime("%d/%m/%Y") + _age) if j.get("ddn") else ""] if x)
                 or "—")
    if ci3.button("✏️ Modifier", width="stretch", key="rec_edit"):
        st.session_state["_rec_dialog"] = jid
    if st.session_state.get("_rec_dialog") == jid:
        _dialog_joueuse_suivie(jid)

    t_obs, t_match, t_rap = st.tabs(["📝 Fiches d'observation", "⚽ Matchs codés (Sportscode)", "📄 Rapport"])
    with t_obs:
        _recrutement_observations(jid, j, nom_aff, _ph)
    with t_match:
        _recrutement_matchs(jid, j, nom_aff, _ph, pfc_kpi_all)
    with t_rap:
        _recrutement_rapport(jid, j, nom_aff, _ph, pfc_kpi_all if pfc_kpi_all is not None
                             else st.session_state.get("pfc_kpi_all"))


def _recrutement_matchs(jid, j, nom_aff, _ph, pfc_kpi_all):
    # Ajouter un match
    with st.expander("➕ Ajouter un match (CSV Sportscode)", expanded=not j.get("matchs")):
        _cle = f"rec_csv_{jid}_{st.session_state.get('rec_csv_n', 0)}"
        up = st.file_uploader("CSV Sportscode du match", type=["csv"], key=_cle)
        if up is not None:
            try:
                dfc = lire_csv_recrutement(up.getvalue())
            except Exception as e:
                st.error(f"Fichier illisible : {e}")
                dfc = None
            cands = lignes_joueuses_csv(dfc) if dfc is not None else []
            if dfc is not None and not cands:
                st.error("Aucune ligne joueuse avec des actions dans ce fichier.")
            elif cands:
                a1, a2, a3 = st.columns(3)
                row = a1.selectbox("Ligne de la joueuse dans le fichier", cands, key=f"{_cle}_row")
                _st = pd.to_numeric(dfc.loc[dfc["Row"].astype(str).str.strip() == row, "Start time"], errors="coerce")
                _est = int(min(95, max(1, round((_st.max() - _st.min()) / 60)))) if _st.notna().any() else 90
                dm = a2.date_input("Date du match", value=None, format="DD/MM/YYYY", key=f"{_cle}_date")
                minutes = a3.number_input("Temps de jeu (min)", 1, 130, value=_est, key=f"{_cle}_min",
                                          help="Estimé entre sa première et sa dernière action : à corriger si besoin.")
                b1, b2, b3 = st.columns(3)
                adv = b1.text_input("Adversaire", key=f"{_cle}_adv")
                score = b2.text_input("Score (club de la joueuse en premier, ex. 2-1)", key=f"{_cle}_score")
                comp = b3.text_input("Compétition", key=f"{_cle}_comp",
                                     value=str(dfc["Timeline"].dropna().iloc[0]) if "Timeline" in dfc.columns and dfc["Timeline"].notna().any() else "")
                st.caption(f"{(dfc['Row'].astype(str).str.strip() == row).sum()} actions pour « {row} ».")
                if st.button("💾 Ajouter le match", type="primary", disabled=dm is None, key=f"{_cle}_save"):
                    import uuid
                    _f = f"rec_{uuid.uuid4().hex[:12]}.csv"
                    _write_bytes_atomic(os.path.join(RECRUT_DIR, "csv", _f), up.getvalue())
                    d = load_recrutement()
                    d[jid].setdefault("matchs", []).append({
                        "fichier": _f, "row": row, "date": dm.isoformat(), "adversaire": adv.strip(),
                        "score": score.strip(), "competition": comp.strip(), "minutes": int(minutes),
                        "nom_fichier": up.name})
                    save_recrutement(d)
                    st.session_state["rec_csv_n"] = st.session_state.get("rec_csv_n", 0) + 1
                    st.rerun()

    matchs = sorted(j.get("matchs", []), key=lambda m: m.get("date", ""), reverse=True)
    if not matchs:
        return
    st.subheader("Matchs enregistrés")
    st.dataframe(pd.DataFrame([{
        "Date": pd.to_datetime(m["date"]).strftime("%d/%m/%Y"), "Adversaire": m.get("adversaire", ""),
        "Score": m.get("score", ""), "Compétition": m.get("competition", ""), "Temps de jeu": m.get("minutes"),
        "Fichier": m.get("nom_fichier", "")} for m in matchs]), hide_index=True, width="stretch")
    st.caption("Les fiches de statistiques se génèrent dans l'onglet 📄 Rapport.")

    # Supprimer un match importé par erreur (même principe que les fiches d'observation :
    # confirmation avant suppression). Le match est identifié par son fichier CSV (nom unique).
    _lm = {m["fichier"]: f"{_libelle_match_recrutement(m)} · {m.get('nom_fichier', '')}" for m in matchs}
    c1, c2 = st.columns([3, 1], vertical_alignment="bottom")
    choix = c1.selectbox("Match à supprimer", list(_lm), format_func=lambda k: _lm[k],
                         index=None, placeholder="Choisir un match…", key=f"rec_m_del_sel_{jid}")
    if c2.button("🗑️ Supprimer", key=f"rec_m_del_{jid}", width="stretch", disabled=choix is None):
        st.session_state[f"rec_m_conf_{jid}"] = choix
    if choix is not None and st.session_state.get(f"rec_m_conf_{jid}") == choix:
        st.warning(f"Supprimer définitivement le match {_lm[choix]} ?")
        k1, k2 = st.columns(2)
        if k1.button("Oui, supprimer", key=f"rec_m_ok_{jid}", type="primary"):
            d = load_recrutement()
            d[jid]["matchs"] = [x for x in d[jid].get("matchs", []) if x.get("fichier") != choix]
            save_recrutement(d)
            try:
                os.remove(os.path.join(RECRUT_DIR, "csv", choix))
            except OSError:
                pass  # fichier déjà absent : le match est retiré de la liste quand même
            for _k in (f"rec_m_conf_{jid}", f"rec_m_del_sel_{jid}", f"rap_m_sel_{jid}"):
                st.session_state.pop(_k, None)  # rap_m_sel : indices des matchs du Rapport décalés
            st.rerun()
        if k2.button("Annuler", key=f"rec_m_ko_{jid}"):
            st.session_state.pop(f"rec_m_conf_{jid}", None)
            st.rerun()


def _libelle_match_recrutement(m: dict) -> str:
    return (f"{pd.to_datetime(m['date']).strftime('%d/%m/%Y')} · {m.get('adversaire') or 'Adversaire ?'}"
            f"{(' · ' + m['score']) if m.get('score') else ''} · {m.get('minutes', '?')}'")


def _stats_recrutement_html(j: dict, nom_aff: str, photo_b64: str, pfc_kpi_all, matchs_sel: list) -> Tuple[str, str]:
    """Fiche de statistiques (rapport individuel) d'une joueuse suivie sur un ou plusieurs
    matchs (cumul). Retourne (html, base de comparaison du radar)."""
    dfs, scores, tot_min, lignes, base = [], [], 0.0, [], ""
    for m in matchs_sel:
        try:
            d = lire_csv_recrutement(os.path.join(RECRUT_DIR, "csv", m["fichier"]))
        except Exception as e:
            st.error(f"{_libelle_match_recrutement(m)} : fichier illisible ({e})")
            continue
        sc, base = kpi_joueuse_suivie(d, m["row"], m.get("minutes", 90), pfc_kpi_all, famille_poste(j.get("poste", "")))
        if sc:
            scores.append(sc)
        d = d.copy()
        d.loc[d["Row"].astype(str).str.strip() == m["row"], "Row"] = nom_aff   # nom affiché dans le rapport
        dfs.append(d)
        tot_min += float(m.get("minutes") or 0)
        lignes.append(_libelle_match_recrutement(m))
    if not dfs:
        return "", base
    kpi = {k: float(np.mean([s[k] for s in scores if k in s])) for k in REPORT_SPIDER_KPIS
           if any(k in s for s in scores)}
    if kpi:
        kpi["_n"] = len(scores)
    m0 = matchs_sel[0]
    mi = {"equipe": j.get("club") or nom_aff, "n_matchs": len(dfs), "match_lines": lignes,
          "label": "Recrutement · joueuse suivie", "sans_logos": True,
          "radar_note": ("Percentiles vs " + base.replace(" joueuses du centre au poste", " joueuses du centre,"))
                        if base else "Percentiles vs centre de formation"}
    if len(dfs) == 1:
        mi.update({"adversaire": m0.get("adversaire", ""), "score": m0.get("score", ""),
                   "competition": m0.get("competition", ""), "date": m0.get("date")})
    _ddn_txt = pd.to_datetime(j["ddn"]).strftime("%d/%m/%Y") if j.get("ddn") else ""
    html_r = build_tactical_report_html(
        pd.concat(dfs, ignore_index=True), nom_aff, photo_b64=photo_b64, match_info=mi,
        player_info={"ddn": _ddn_txt, "pied": j.get("pied", ""), "poste1": j.get("poste", ""), "poste2": ""},
        kpi_scores=kpi, tactic_dfs=dfs if len(dfs) > 1 else None, temps_saisi=tot_min)
    return html_r, base


def _recrutement_rapport(jid, j, nom_aff, _ph, pfc_kpi_all):
    """Choix des documents : fiche(s) d'observation et/ou fiche(s) de statistiques de match
    (cumulée sur plusieurs matchs, ou une par match)."""
    obs = sorted(j.get("observations", []), key=lambda o: o.get("date", ""), reverse=True)
    matchs = sorted(j.get("matchs", []), key=lambda m: m.get("date", ""), reverse=True)
    if not obs and not matchs:
        st.info("Aucune fiche d'observation ni match codé pour cette joueuse : commence par l'un des deux onglets.")
        return
    c1, c2 = st.columns(2)
    avec_obs = c1.checkbox("📝 Fiche(s) d'observation", value=bool(obs), disabled=not obs, key=f"rap_obs_{jid}",
                           help=None if obs else "Aucune fiche d'observation enregistrée.")
    avec_stats = c2.checkbox("📊 Fiche de statistiques de match", value=bool(matchs), disabled=not matchs,
                             key=f"rap_stats_{jid}", help=None if matchs else "Aucun match codé enregistré.")
    obs_sel, m_sel, mode = [], [], "Une fiche cumulée"
    if avec_obs and obs:
        _lo = {o["id"]: f"{pd.to_datetime(o['date']).strftime('%d/%m/%Y')} · {o.get('adversaire') or 'Adversaire ?'}"
                        f"{(' · ' + o['observateur']) if o.get('observateur') else ''}" for o in obs}
        obs_sel = c1.multiselect("Fiches d'observation", list(_lo), default=[obs[0]["id"]],
                                 format_func=lambda k: _lo[k], key=f"rap_obs_sel_{jid}")
    if avec_stats and matchs:
        _lm = {i: _libelle_match_recrutement(m) for i, m in enumerate(matchs)}
        m_sel = c2.multiselect("Matchs", list(_lm), default=list(_lm), format_func=lambda i: _lm[i],
                               key=f"rap_m_sel_{jid}")
        if len(m_sel) > 1:
            mode = c2.radio("Fiche de statistiques", ["Une fiche cumulée", "Une fiche par match"], horizontal=True,
                            key=f"rap_mode_{jid}")
    if not obs_sel and not m_sel:
        st.caption("Coche au moins un document.")
        return
    _pb64 = ""
    if _ph and os.path.exists(_ph):
        import base64 as _b64r
        with open(_ph, "rb") as _fh:
            _pb64 = "data:image/jpeg;base64," + _b64r.b64encode(_fh.read()).decode()
    for oid in obs_sel:
        o = next(x for x in obs if x["id"] == oid)
        st.subheader(f"Fiche d'observation · {pd.to_datetime(o['date']).strftime('%d/%m/%Y')}")
        _afficher_rapport_imprimable(build_fiche_observation_html(j, o, _pb64), f"rap_o_{jid}_{oid}", portrait=True)
    if m_sel:
        groupes = [[matchs[i] for i in sorted(m_sel)]] if mode == "Une fiche cumulée" else [[matchs[i]] for i in sorted(m_sel)]
        for g in groupes:
            html_r, base = _stats_recrutement_html(j, nom_aff, _pb64, pfc_kpi_all, g)
            if not html_r:
                continue
            st.subheader("Statistiques · " + (f"cumul de {len(g)} matchs" if len(g) > 1 else _libelle_match_recrutement(g[0])))
            if base:
                st.caption(f"Radar : percentiles calculés parmi {base}.")
            _afficher_rapport_imprimable(html_r, f"rap_s_{jid}_{len(g)}_{g[0]['fichier']}")


def render_import_trombi():
    """Dépôt du trombinoscope Excel de la saison : noms officiels + catégorie + photos
    (maillot bleu prioritaire). Complète le référentiel « Noms Prénoms » et devient la source
    de photos prioritaire (après les photos choisies à la main dans Fiches joueuses)."""
    from trombi_utils import extraire_trombi, joueuses_trombi
    st.subheader("🖼️ Trombinoscope de la saison")
    _actuel = load_trombi()
    if _actuel:
        st.caption(f"Trombinoscope en place : {len(_actuel)} joueuses. Déposer le nouveau fichier le remplace.")
    _cle = f"import_trombi_upl_{st.session_state.get('_import_trombi_n', 0)}"
    up = st.file_uploader("Trombinoscope (.xlsx)", type=["xlsx"], key=_cle)
    if not up:
        return
    try:
        entrees = extraire_trombi(up.getvalue())
    except Exception as e:
        st.error(f"Fichier illisible : {e}")
        return
    joueuses = joueuses_trombi(entrees)
    sans_nom = [e["feuille"] for e in entrees if not e.get("nom")]
    if not joueuses:
        st.error("Aucune photo associée à un nom n'a été trouvée dans ce fichier.")
        return
    ref_path = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME) or ""
    try:
        _ref = read_excel_auto(ref_path) if ref_path else pd.DataFrame()
        _ref = list(_ref.values())[0] if isinstance(_ref, dict) else _ref
        _ref_toks = [set(normalize_name_raw(f"{a} {b}").split()) for a, b in zip(_ref["NOM"], _ref["Prénom"])]
    except Exception:
        _ref_toks = []
    lignes = []
    for j in joueuses:
        t = set(normalize_name_raw(f"{j['nom']} {j.get('prenom') or ''}").split())
        lignes.append({"Catégorie": j["categorie"], "NOM": j["nom"], "Prénom": j.get("prenom") or "",
                       "Tenue": j["tenue"],
                       "Référentiel": "✓" if any(len(t & r) >= 2 for r in _ref_toks) else "ajoutée"})
    st.write(f"**{len(joueuses)} joueuses** trouvées "
             f"({', '.join(f'{c} : {n}' for c, n in pd.Series([j['categorie'] for j in joueuses]).value_counts().sort_index().items())}).")
    if sans_nom:
        st.warning(f"{len(sans_nom)} photo(s) sans nom ignorée(s).")
    _cols = st.columns(8)
    for i, j in enumerate(joueuses[:8]):
        _cols[i].image(j["image"], caption=f"{j['nom']} {j.get('prenom') or ''}", width="stretch")
    st.dataframe(pd.DataFrame(lignes), hide_index=True, width="stretch")
    if st.button("💾 Enregistrer le trombinoscope", key="import_trombi_save", type="primary"):
        _saison = re.search(r"20\d{2}\s*[-/]\s*20\d{2}", up.name)
        n = save_trombi(joueuses, saison=_saison.group(0) if _saison else "")
        # Référentiel et photos recalculés : caches de données + concordance photos
        st.cache_data.clear()
        st.session_state.pop("photo_concordance", None)
        st.session_state.pop("photos_index", None)
        st.session_state["_import_trombi_n"] = st.session_state.get("_import_trombi_n", 0) + 1
        st.success(f"{n} joueuses enregistrées. Les données seront recalculées au prochain affichage.")


def render_import_bepro():
    """Dépôt des exports Bepro (Stats → Télécharger → « JSON des Raw Event ») : le zip est
    vérifié (lisible, date et équipes dans le nom), copié dans data/bepro et, si
    DRIVE_BEPRO_FOLDER_ID est renseigné, déposé sur le Drive. Les rapports individuels des
    matchs couverts utilisent alors Bepro pour les stats techniques et la heatmap."""
    from bepro_utils import bepro_events_frame, is_bepro_file, parse_bepro_filename, read_bepro_events
    st.subheader("📦 Importer des exports Bepro")
    st.caption("Bepro → match → Stats → Télécharger → « JSON des Raw Event » : déposer le .zip tel quel "
               "(sans le renommer).")
    _cle = f"import_bepro_upl_{st.session_state.get('_import_bepro_n', 0)}"
    fichiers = st.file_uploader("Exports Bepro", type=["zip", "json"], accept_multiple_files=True, key=_cle)
    if not fichiers:
        return
    lignes, valides = [], []
    for up in fichiers:
        info = parse_bepro_filename(up.name)
        try:
            ev = read_bepro_events(up.getvalue(), up.name)
            df = bepro_events_frame(ev)
            ok = is_bepro_file(up.name) and info["date"] is not None and not df.empty
            motif = "" if ok else ("nom de fichier non reconnu (ne pas renommer l'export)"
                                   if info["date"] is None or not is_bepro_file(up.name) else "aucun événement")
        except Exception as e:
            df, ok, motif = pd.DataFrame(), False, f"illisible ({e})"
        deja = os.path.exists(os.path.join(BEPRO_FOLDER, up.name))
        lignes.append({
            "Fichier": up.name,
            "Date": info["date"].strftime("%d/%m/%Y") if info["date"] is not None else "—",
            "Match": f"{info['home']} vs {info['away']}" if info["home"] else "—",
            "Événements": len(df), "Joueuses": int(df["player"].nunique()) if not df.empty else 0,
            "Valide": "✅" if ok and not deja else ("⏭️ déjà importé" if ok else f"❌ {motif}"),
        })
        if ok and not deja:
            valides.append(up)
    st.dataframe(pd.DataFrame(lignes), hide_index=True, width="stretch")
    if st.button(f"📦 Importer {len(valides)} export(s) Bepro", type="primary", disabled=not valides,
                 key=f"{_cle}_go"):
        service = None
        if DRIVE_BEPRO_FOLDER_ID:
            try:
                service = authenticate_google_drive()
            except Exception as e:
                st.warning(f"Connexion Drive impossible ({e}) : exports enregistrés sur le serveur uniquement.")
        os.makedirs(BEPRO_FOLDER, exist_ok=True)
        for up in valides:
            msg = "importé"
            if service is not None:
                try:
                    _drive_deposer_csv(service, DRIVE_BEPRO_FOLDER_ID, up.name, up.getvalue(),
                                       mimetype="application/zip" if up.name.lower().endswith(".zip")
                                       else "application/json")
                    msg += " · déposé sur le Drive"
                except Exception as e:
                    msg += f" · ⚠️ Drive indisponible ({e}) : serveur uniquement"
            with open(os.path.join(BEPRO_FOLDER, up.name), "wb") as f:
                f.write(up.getvalue())
            st.success(f"{up.name} : {msg}")
        _load_bepro_cached.clear()
        st.session_state["_import_bepro_n"] = st.session_state.get("_import_bepro_n", 0) + 1


def render_import_csv():
    from import_csv import (TYPES, analyser_fichier, blocages_import, categorie_valide, cle_match_tactique,
                            empreinte, lignes_collectives, lister_doublons, nom_complementaire,
                            nom_standard_tactique, nature_contenu, nature_fichier, retagger_sportscode,
                            tags_sportscode)

    st.subheader("📥 Importer des CSV")
    st.caption("Exports de la plateforme GPS (séances, matchs) ou fichiers tactiques Sportscode (PFC_VS_…). "
               "Chaque fichier est déposé dans le dossier Drive habituel puis copié sur le serveur : "
               "il apparaît dans l'app sans attendre la synchronisation.")
    _cle = f"import_csv_upl_{st.session_state.get('_import_csv_n', 0)}"
    fichiers = st.file_uploader("Fichiers CSV", type=["csv"], accept_multiple_files=True, key=_cle)

    if fichiers:
        # Index des contenus déjà présents (calculé seulement quand des fichiers sont déposés :
        # st.tabs exécute tous les onglets de Gestion à chaque rerun).
        existants = {}
        for d in (TACTICAL_FOLDER, GPS_FOLDER, GPS_MATCH_FOLDER):
            if os.path.isdir(d):
                for racine, _, fs in os.walk(d) if d != TACTICAL_FOLDER else [(d, None, os.listdir(d))]:
                    for f in fs:
                        if f.lower().endswith(".csv"):
                            with open(os.path.join(racine, f), "rb") as fh:
                                existants.setdefault(empreinte(fh.read()), os.path.join(racine, f))
        # Matchs tactiques déjà présents, par clé de dédoublonnage de load_tactical_files.
        tactiques, tactiques_tous = {}, {}
        for d in (TACTICAL_FOLDER, "data/tactical"):
            if os.path.isdir(d):
                for f in os.listdir(d):
                    if f.lower().endswith(".csv") and is_tactical_file(f):
                        cle = cle_match_tactique(f, parse_tactical_filename)
                        if cle:
                            tactiques.setdefault(cle, os.path.join(d, f))
                            tactiques_tous.setdefault(cle, []).append(os.path.join(d, f))
        lignes, analyses = [], {}
        par_contenu = {up.name: up.getvalue() for up in fichiers}
        for up in fichiers:
            contenu = up.getvalue()
            a = analyser_fichier(up.name, contenu, is_tactical_file, read_csv_auto,
                                 parse_tactical_filename, is_gps_match_file)
            analyses[up.name] = a
            dbl = existants.get(a["empreinte"])
            lignes.append({"Importer": a["valide"] or a["a_nommer"], "Fichier": up.name, "Type": a["type"],
                           "Valide": "✅" if a["valide"] else ("✏️" if a["a_nommer"] else "❌"), "Détail": a["detail"],
                           "Date": a["date"].strftime("%d/%m/%Y") if a["date"] is not None and pd.notna(a["date"]) else "",
                           "Déjà présent": os.path.relpath(dbl, DATA_FOLDER) if dbl else ""})
        tab = st.data_editor(
            pd.DataFrame(lignes), hide_index=True, width="stretch", key=f"{_cle}_ed",
            disabled=["Fichier", "Valide", "Détail", "Date", "Déjà présent"],
            column_config={"Type": st.column_config.SelectboxColumn("Type", options=TYPES, required=False,
                                                                     help="Détecté automatiquement ; corrigeable entre GPS match et GPS entraînement."),
                           "Déjà présent": st.column_config.TextColumn(help="Fichier au contenu strictement identique déjà sur le serveur.")})
        a_importer = tab[tab["Importer"]]

        # Exports Sportscode bruts : l'app ne lit un fichier tactique que sous le nom
        # standard PFC_VS_… daté (parse_tactical_filename) → date du match obligatoire.
        noms_finaux, retags = {}, {}
        a_nommer = [n for n, a in analyses.items() if a["a_nommer"]]
        if a_nommer:
            st.markdown("**✏️ Exports Sportscode à nommer** — la date du match est obligatoire ; "
                        "catégorie, adversaire et journée sont pré-remplis depuis la Timeline.")
            for i, n in enumerate(a_nommer):
                prop = analyses[n]["proposition"]
                _tags = tags_sportscode(par_contenu[n])
                c = st.columns([2.0, 1.2, 0.8, 1.4, 0.7, 1.2])
                c[0].markdown(f"<div style='padding-top:32px'>{_esc(n)}</div>", unsafe_allow_html=True)
                d = c[1].date_input("Date du match", value=None, format="DD/MM/YYYY", key=f"{_cle}_d{i}")
                cat = c[2].text_input("Catégorie", value=prop.get("categorie", ""), key=f"{_cle}_c{i}",
                                      help="U19, U23… (Régionale 1 = U23)")
                adv = c[3].text_input("Adversaire", value=prop.get("adversaire", ""), key=f"{_cle}_a{i}")
                jr = c[4].text_input("Journée", value=prop.get("journee", ""), key=f"{_cle}_j{i}")
                comp = c[5].text_input("Compétition", value=_tags.get("competition", ""), key=f"{_cle}_k{i}",
                                       help="Tag « Compétition » du fichier, affiché dans les rapports.")
                if analyses[n]["alerte"]:
                    st.warning(analyses[n]["alerte"])
                if cat.strip() and not categorie_valide(cat):
                    st.warning(f"Catégorie « {cat} » non reconnue : saisir U19, U23… (Régionale 1 = U23).")
                if d and cat.strip() and adv.strip() and categorie_valide(cat):
                    noms_finaux[n] = nom_standard_tactique(d, cat, adv, jr)
                    st.caption(f"→ enregistré sous : `{noms_finaux[n]}`")
                    # Tags restés sur ceux du modèle Sportscode (ex. « D1 Arkema », journée 1) :
                    # alignés sur la saisie, sinon les rapports affichent une autre journée.
                    _jr_diff = jr.strip().isdigit() and _tags.get("journee") and _tags["journee"] != str(int(jr))
                    _cp_diff = comp.strip() and comp.strip() != _tags.get("competition", "")
                    if _jr_diff or _cp_diff:
                        _det = " · ".join(x for x in [
                            f"Journée {_tags['journee']} → {int(jr)}" if _jr_diff else "",
                            f"Compétition « {_tags['competition']} » → « {comp.strip()} »" if _cp_diff else ""] if x)
                        if st.checkbox(f"Corriger les tags du fichier ({_det})", value=True, key=f"{_cle}_t{i}"):
                            retags[n] = (jr.strip() if _jr_diff else "", comp.strip() if _cp_diff else "")
                else:
                    st.caption("⚠️ Renseigner la date du match (et vérifier catégorie / adversaire).")

        # Garde-fous : un doublon exact est refusé ; un fichier qui masquerait un autre match
        # est refusé, sauf remplacement explicite (nouvelle version du même match, ex. export
        # enrichi des actions individuelles) — enregistré alors sous le nom de l'ancien fichier.
        blocages, remplacements, renommages = {}, set(), {}
        _tac_infos = {}
        for _p in tactiques.values():
            try:
                _tac_infos[_p] = parse_tactical_filename(os.path.basename(_p)) or {}
            except Exception:
                _tac_infos[_p] = {}
        def _confirme_perte_collectif(n, ancien_chemin) -> bool:
            """Garde-fou : un fichier sans tagage collectif (lignes « PFC ») qui remplacerait un
            fichier qui en a ferait disparaître le rapport collectif du match."""
            try:
                with open(ancien_chemin, "rb") as _fh:
                    _avant = lignes_collectives(_fh.read())
            except Exception:
                return True
            if not _avant or lignes_collectives(par_contenu[n]):
                return True
            st.warning(f"⚠️ {n} ne contient aucune ligne collective (PFC / adversaire), alors que "
                       f"« {os.path.basename(ancien_chemin)} » en a {_avant} : le remplacer ferait "
                       "disparaître le rapport collectif de ce match (possession, entrées dans le dernier "
                       "1/3, zones…). Pour ajouter des actions individuelles, utiliser un export Sportscode "
                       "contenant les deux tagages, ou un fichier fusionné.")
            return st.checkbox("Je confirme : remplacer quand même (le rapport collectif sera perdu)",
                               key=f"{_cle}_perte_{n}")

        for _, r in a_importer.iterrows():
            n = r["Fichier"]
            if r["Type"] in _IMPORT_DEST and (analyses[n]["valide"] or n in noms_finaux):
                _final = noms_finaux.get(n, n)
                _autre = None
                if r["Type"] == "Tactique":
                    _k = cle_match_tactique(_final, parse_tactical_filename)
                    # Fichier existant du même match — y compris sous le même nom (cas d'un export
                    # réimporté après ajout des actions individuelles : même nom standard).
                    _autre = tactiques.get(_k) if _k else None
                _identique = existants.get(empreinte(par_contenu[n]))
                # Export collectif + export individuel du même match : complémentaires, réunis par
                # l'app (load_tactical_files / collect_data). Le fichier est ajouté sous un nom
                # suffixé (…_collectif / …_individuel), sans remplacer ni bloquer l'autre.
                if r["Type"] == "Tactique" and _k and not _identique:
                    _nat = nature_contenu(par_contenu[n])
                    _opp = {"individuel": "collectif", "collectif": "individuel"}.get(_nat)
                    _partenaire = None
                    if _opp:
                        _deja_la = [p for p in (tactiques_tous.get(_k) or []) if os.path.exists(p)]
                        _partenaire = next((os.path.basename(p) for p in _deja_la if nature_fichier(p) == _opp), None)
                        if _partenaire is None:
                            for _, r2 in a_importer.iterrows():
                                m = r2["Fichier"]
                                if m != n and r2["Type"] == "Tactique" and nature_contenu(par_contenu[m]) == _opp \
                                        and cle_match_tactique(noms_finaux.get(m, m), parse_tactical_filename) == _k:
                                    _partenaire = m
                                    break
                    if _partenaire:
                        _final = nom_complementaire(_final, _nat)
                        noms_finaux[n] = _final
                        st.info(f"🔗 {n} : export {_nat} complémentaire de « {_partenaire} » (même match) — "
                                f"les deux seront réunis. Enregistré sous `{_final}`.")
                        raisons = blocages_import(_final, r["Type"], par_contenu[n], existants,
                                                  tactiques, parse_tactical_filename, complementaire=True)
                        if raisons:
                            blocages[n] = raisons
                            st.error(f"⛔ {n} ne sera pas importé : " + " ; ".join(raisons) + ".")
                        continue
                if r["Type"] == "Tactique" and not (_autre and not _identique):
                    # Même match déjà importé sous un AUTRE nom (journée ou catégorie erronée) :
                    # remplacement avec le nom corrigé (fichier Drive renommé, ancien supprimé).
                    _pi = parse_tactical_filename(_final) or {}
                    _cands = [p for p, inf in _tac_infos.items()
                              if os.path.basename(p) != _final and inf.get("date") is not None
                              and inf.get("date") == _pi.get("date")
                              and (not inf.get("adv_norm") or not _pi.get("adv_norm")
                                   or inf["adv_norm"] in _pi["adv_norm"] or _pi["adv_norm"] in inf["adv_norm"])]
                    if _identique and _identique in _tac_infos and os.path.basename(_identique) != _final \
                            and _identique not in _cands:
                        _cands.append(_identique)
                    _ren_non_confirme = False
                    for _p in _cands[:1]:
                        if st.checkbox(f"✏️ Remplacer « {os.path.basename(_p)} » par ce fichier, sous le nom corrigé "
                                       f"« {_final} »", key=f"{_cle}_ren_{n}",
                                       help="Même match importé avec une erreur de nom : l'ancien fichier est renommé "
                                            "sur le Drive et supprimé du serveur — pas de doublon."):
                            if _confirme_perte_collectif(n, _p):
                                renommages[n] = os.path.basename(_p)
                            else:
                                _ren_non_confirme = True
                    if n in renommages:
                        continue
                    if _ren_non_confirme:
                        blocages[n] = ["remplacement non confirmé (le rapport collectif serait perdu)"]
                        continue
                if _autre and not _identique:
                    _nom_autre = os.path.basename(_autre)
                    _coche = st.checkbox(f"♻️ Remplacer « {_nom_autre} » par cette nouvelle version ({n})",
                                         key=f"{_cle}_rpl_{n}",
                                         help="Même match (journée, catégorie, date) : la nouvelle version prend la place de "
                                              "l'ancienne, sous le même nom de fichier — pas de doublon.")
                    if _coche and _confirme_perte_collectif(n, _autre):
                        noms_finaux[n] = _nom_autre
                        remplacements.add(n)
                        continue
                    if not _coche and _nom_autre == _final:
                        # Même nom qu'un fichier en place : sans « Remplacer », rien ne serait importé
                        # (avant : simple avertissement « déjà présent » après coup, facile à manquer).
                        blocages[n] = [f"un fichier du même nom est déjà en place : cocher « ♻️ Remplacer » "
                                       "pour importer cette nouvelle version"]
                        st.error(f"⛔ {n} ne sera pas importé : " + blocages[n][0] + ".")
                        continue
                    if _coche:
                        blocages[n] = ["remplacement non confirmé (le rapport collectif serait perdu)"]
                        continue
                raisons = blocages_import(_final, r["Type"], par_contenu[n], existants,
                                          tactiques, parse_tactical_filename)
                if raisons:
                    blocages[n] = raisons
                    st.error(f"⛔ {n} ne sera pas importé : " + " ; ".join(raisons) + ".")
        if blocages:
            st.caption("Nouvelle version d'un match déjà présent : cocher « Remplacer » ci-dessus. "
                       "Un fichier au contenu identique à un fichier existant reste refusé.")
        if len(tab[tab["Déjà présent"] != ""]):
            st.info("Certains fichiers ont un contenu identique à un fichier déjà présent (colonne « Déjà présent ») : "
                    "les réimporter créerait un doublon.")
        _n_imp = len(a_importer) - len(blocages)
        if st.button(f"📥 Importer {_n_imp} fichier(s)", type="primary", disabled=_n_imp <= 0,
                     key=f"{_cle}_go"):
            try:
                service = authenticate_google_drive()
            except Exception as e:
                service = None
                st.warning(f"Connexion Drive impossible ({e}) : fichiers enregistrés sur le serveur uniquement.")
            par_nom = {up.name: up for up in fichiers}
            detecte = {l["Fichier"]: l["Type"] for l in lignes}
            n_ok = 0
            for _, r in a_importer.iterrows():
                nom, typ = r["Fichier"], r["Type"]
                if nom in blocages:
                    continue
                if r["Valide"] == "✏️" and nom not in noms_finaux:
                    st.error(f"{nom} : date du match (ou catégorie / adversaire) manquante, ignoré.")
                    continue
                if r["Valide"] not in ("✅", "✏️") or typ not in _IMPORT_DEST:
                    st.error(f"{nom} : fichier non valide, ignoré.")
                    continue
                if (typ == "Tactique") != (detecte.get(nom) == "Tactique"):
                    st.error(f"{nom} : type « {typ} » incompatible avec le contenu ({detecte.get(nom)}), ignoré.")
                    continue
                _contenu = par_nom[nom].getvalue()
                if nom in retags:
                    try:
                        _contenu = retagger_sportscode(_contenu, *retags[nom])
                    except Exception as e:
                        st.warning(f"{nom} : tags non corrigés ({e}).")
                ok, msg = _importer_un_csv(service, noms_finaux.get(nom, nom), _contenu, typ,
                                           remplacer=nom in remplacements, ancien_nom=renommages.get(nom))
                n_ok += ok
                (st.success if ok else st.warning)(f"{nom} : {msg}")
            if n_ok:
                # Même invalidation que « Mettre à jour la base » (le cache Parquet se
                # recalcule seul : un fichier source plus récent le rend invalide).
                st.cache_data.clear()
                st.session_state.pop("_tactical_files_cache", None)
                st.session_state["_import_csv_n"] = st.session_state.get("_import_csv_n", 0) + 1
                st.info(f"{n_ok} fichier(s) importé(s). Les données seront recalculées au prochain affichage "
                        "(jusqu'à ~40 s la première fois).")

    st.divider()
    render_import_bepro()
    render_scores_bepro()

    st.divider()
    render_import_trombi()

    st.divider()
    st.subheader("🔁 Fichiers en double")
    st.caption("Fichiers présents plusieurs fois sur le serveur : même contenu, même session GPS sous deux noms, "
               "ou même match tactique (ex. renommage U19 → U19F). Pour nettoyer, supprimer le fichier en trop "
               "sur le Drive : la sync ne le retéléchargera plus.")
    if st.button("🔍 Rechercher les doublons", key="import_csv_doublons"):
        with st.spinner("Analyse des fichiers…"):
            st.session_state["_import_csv_doublons"] = lister_doublons(
                [GPS_FOLDER, GPS_MATCH_FOLDER], [TACTICAL_FOLDER, "data/tactical"],
                is_tactical_file, parse_tactical_filename)
    dbl = st.session_state.get("_import_csv_doublons")
    if dbl is not None:
        if dbl.empty:
            st.success("Aucun fichier en double.")
        else:
            st.markdown(f"**{dbl.groupe.nunique()} groupe(s)** de doublons, {len(dbl)} fichiers.")
            aff = dbl.assign(
                dossier=dbl.dossier.map(lambda d: os.path.relpath(d, DATA_FOLDER) if d != DATA_FOLDER else "data"),
                modifie=dbl.modifie.dt.strftime("%d/%m/%Y %H:%M"),
                conserve=dbl.conserve.map(lambda v: "" if v is None else ("✅ utilisé" if v else "ignoré par l'app")))
            st.dataframe(aff.drop(columns=["chemin"]).rename(columns={
                "groupe": "Groupe", "motif": "Motif", "fichier": "Fichier (nom Drive)", "dossier": "Dossier",
                "taille_ko": "Taille (Ko)", "modifie": "Modifié le", "conserve": "Statut"}),
                hide_index=True, width="stretch")


# =========================
# LABORATOIRE — SUIVI DE LA CHARGE (modules gps_compilation / charge_entrainement)
# =========================
def _empreinte_dossiers_gps() -> str:
    """Clé de cache : liste + mtime des CSV GPS locaux (le cache se recalcule après un sync)."""
    from gps_compilation import lister_csv
    return "|".join(f"{p}:{os.path.getmtime(p):.0f}" for p in lister_csv([GPS_FOLDER, GPS_MATCH_FOLDER]))


@st.cache_data(ttl=3600, show_spinner="Compilation des données GPS…")
def charger_sessions_charge(empreinte: str) -> pd.DataFrame:
    """Table joueuse × session (matchs + entraînements, formats 2025-26 et 2026-27),
    noms rattachés au référentiel comme dans load_gps_raw()."""
    from gps_compilation import compiler_sessions_gps, nom_lisible, sous_ensemble_flou

    def format_canon(nom_brut: str) -> str:
        """Joueuse hors référentiel : même format « NOM PRENOM » que les canoniques."""
        toks = nom_lisible(nom_brut).split()
        nom = [t for t in toks if t.isupper() and len(t) > 1]
        prenom = [t for t in toks if not (t.isupper() and len(t) > 1)]
        return nettoyer_nom_joueuse(" ".join(nom + prenom))

    mapper = format_canon
    ref_path = os.path.join(DATA_FOLDER, REFERENTIEL_FILENAME)
    if not os.path.exists(ref_path):
        ref_path = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME) or ""
    if ref_path and os.path.exists(ref_path):
        ref = build_referentiel_players(ref_path)
        gps_map = load_gps_name_map()

        def mapper(nom_brut: str) -> str:
            nom = gps_map.get(normalize_name_raw(str(nom_brut)), nom_brut)
            canon, statut, _ = map_player_name(nom, *ref, cutoff_fuzzy=0.93)
            if statut != "unmatched" and canon:
                return nettoyer_nom_joueuse(canon)
            # Nom composé partiel dans l'export GPS (« Thania AMAR » → AMMAR PARMENTIER THANIA) :
            # retenu seulement si une seule joueuse du référentiel correspond.
            toks = nettoyer_nom_joueuse(nom).split()
            cands = [r for r in ref[0] if sous_ensemble_flou(toks, r.split())]
            return cands[0] if len(cands) == 1 else format_canon(nom_brut)
    return compiler_sessions_gps([GPS_FOLDER, GPS_MATCH_FOLDER], normaliser_nom=mapper)


def render_laboratoire_charge():
    from charge_entrainement import render_charge_tab
    from gps_compilation import exporter_vers_drive
    try:
        df = charger_sessions_charge(_empreinte_dossiers_gps())
    except Exception as e:
        st.error(f"Compilation GPS impossible : {e}")
        return
    if df is None or df.empty:
        st.warning("Aucune donnée GPS locale : lancer « Mettre à jour la base » pour synchroniser le dossier Drive CSV GPS.")
        return
    render_charge_tab(df)
    with st.expander("📤 Exporter la compilation vers Google Drive"):
        st.caption("Dépose gps_sessions.csv et Compilation_GPS.xlsx dans le dossier Drive « Compilation GPS » "
                   "(à côté de « CSV GPS »), mis à jour à chaque export. Le compte de service de l'app doit "
                   "avoir accès en écriture à ce dossier.")
        c1, c2 = st.columns(2)
        c1.download_button("Télécharger gps_sessions.csv", df.to_csv(index=False).encode("utf-8"),
                           file_name="gps_sessions.csv", mime="text/csv")
        if c2.button("Exporter vers Drive"):
            try:
                liens = exporter_vers_drive(authenticate_google_drive(), df, DRIVE_COMPILATION_GPS_FOLDER_ID)
                st.success("Export terminé : " + " · ".join(f"[{n}]({l})" for n, l in liens.items()))
            except Exception as e:
                st.error(f"Export Drive impossible : {e}")


# ═══════════════════════════════════════════════════════════════════════════
# ACCUEIL — menu en tuiles (remplace le menu de la sidebar le 05/11/2026)
# ═══════════════════════════════════════════════════════════════════════════
# Rubrique ouverte : st.session_state["pfc_rubrique"] (None = accueil). Matchs,
# Entraînement, Monitoring, Objectifs et Bilan sont les anciens onglets de la page
# Performance (render_performance_page(..., rubrique=...)).
RUBRIQUES_PERF = ("Matchs", "Entraînement", "Monitoring", "Objectifs", "Bilan")
RUBRIQUES_TITRES = {
    "Matchs": "⚽ Matchs", "Entraînement": "🏋️ Entraînement", "Monitoring": "📈 Monitoring",
    "Objectifs": "🎯 Objectifs", "Bilan": "📋 Bilan",
}

_ICONES_RUBRIQUES = {
    "ballon": '<circle cx="12" cy="12" r="9.5"/><path d="M12 7.5l4.3 3.1-1.6 5h-5.4l-1.6-5z"/>'
              '<path d="M12 2.5v5M16.3 10.6l4.6-1.5M14.7 15.6l2.8 4M9.3 15.6l-2.8 4M7.7 10.6L3.1 9.1"/>',
    "halteres": '<path d="M6.5 6.5v11M17.5 6.5v11M3.5 9v6M20.5 9v6M6.5 12h11"/>',
    "pouls": '<path d="M3 12h4l2.5-6 4 12 2.5-6H21"/>',
    "cible": '<circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="5"/><circle cx="12" cy="12" r="1.2"/>',
    "bilan": '<rect x="5" y="4" width="14" height="17" rx="2"/><path d="M9 4V3h6v1M8.5 10h7M8.5 14h7M8.5 18h4"/>',
    "reglages": '<path d="M4 6h10M18 6h2M4 12h4M12 12h8M4 18h12"/>'
                '<circle cx="16" cy="6" r="2"/><circle cx="10" cy="12" r="2"/><circle cx="18" cy="18" r="2"/>',
    "coeur": '<path d="M12 20s-7.5-4.6-7.5-10.2A4.3 4.3 0 0 1 12 7a4.3 4.3 0 0 1 7.5 2.8C19.5 15.4 12 20 12 20z"/>'
             '<path d="M7.5 12h2.5l1.2-2 1.6 4 1.2-2h2.5"/>',
    "loupe": '<circle cx="11" cy="11" r="6.5"/><path d="M16 16l4.5 4.5"/>',
    "fiole": '<path d="M9.5 3h5M10.5 3v6L5 18.5A1.7 1.7 0 0 0 6.5 21h11a1.7 1.7 0 0 0 1.5-2.5L13.5 9V3"/>'
             '<path d="M7.5 15h9"/>',
    "etoile": '<path d="M12 3.5l2.6 5.3 5.9.9-4.3 4.1 1 5.8L12 16.9l-5.2 2.7 1-5.8-4.3-4.1 5.9-.9z"/>',
    "projection": '<path d="M3.5 19.5h17M5 16l4.5-4.5 3.5 3 6.5-7"/><path d="M15 7.5h4v4"/>',
}

# (rubrique, description, icône, rôles autorisés — None = tout le monde)
RUBRIQUES_ACCUEIL = [
    ("Matchs", "Analyses collectives et individuelles, évaluations post-match", "ballon", None),
    ("Entraînement", "Saisie des RPE, calendrier des séances, charge vs match", "halteres", None),
    ("Monitoring", "Séance, semaine, période, GPS matchs, charge ACWR", "pouls", None),
    ("Objectifs", "Plans de développement individuels", "cible", None),
    ("Bilan", "Fiche bilan périodique de la joueuse", "bilan", None),
    ("Gestion", "Effectif, référentiel, profils, imports", "reglages", (ROLE_ADMIN,)),
    ("Médical", "Calendrier des visites et séances kiné, mesures, bilan", "coeur", (ROLE_ADMIN, ROLE_STAFF)),
    ("Recrutement", "Joueuses suivies et rapports de match", "loupe", (ROLE_ADMIN, ROLE_STAFF)),
    ("Projection", "Effectif prévisionnel de la saison prochaine", "projection", (ROLE_ADMIN, ROLE_STAFF)),
    ("Laboratoire", "Fonctionnalités en test", "fiole", (ROLE_ADMIN,)),
]


def _aller_rubrique(rubrique):
    """Callback des tuiles et du bouton « ← Accueil » (None = accueil)."""
    st.session_state["pfc_rubrique"] = rubrique


def _render_accueil(user_profile, role, is_staff_pro=False):
    """Page d'accueil : boutons des rubriques disposés en cercle autour du logo
    (positions calculées ici, CSS .st-key-pfc_cercle / .st-key-pfc_tuile_*). Chaque
    bouton = carte HTML + bouton Streamlit invisible posé dessus ; la description
    apparaît en bulle au survol. Toutes les rubriques sont affichées ; celles
    réservées à un autre rôle sont grisées et non cliquables."""
    tuiles = list(RUBRIQUES_ACCUEIL)
    if is_staff_pro:
        tuiles.append(("Staff Pro", "Espace dédié au staff professionnel", "etoile", None))

    st.markdown(
        "<div class='pfc-accueil-tete'>"
        f"<div class='pfc-accueil-salut'>Bonjour, {_esc(str(user_profile))}</div>"
        "<div class='pfc-accueil-titre'>Centre de Formation F&eacute;minin</div>"
        "</div>",
        unsafe_allow_html=True,
    )

    # Position de chaque bouton sur le cercle (premier en haut, sens horaire)
    n = len(tuiles)
    positions = "".join(
        f".st-key-pfc_tuile_{i}{{left:{50 + 39 * math.cos(math.radians(-90 + 360 * i / n)):.2f}%;"
        f"top:{50 + 39 * math.sin(math.radians(-90 + 360 * i / n)):.2f}%;}}"
        for i in range(n)
    )

    with st.container(key="pfc_cercle"):
        st.markdown(
            f"<style>@media (min-width: 901px) {{ {positions} }}</style>"
            "<div class='pfc-centre'>"
            "<div class='pfc-orbite'></div>"
            f"<div class='pfc-centre-logo'><img src='{PFC_LOGO_URL}' alt='Paris FC'></div>"
            "</div>",
            unsafe_allow_html=True,
        )
        for i, (rub, texte, icone, roles) in enumerate(tuiles):
            accessible = roles is None or role in roles
            bulle = _esc(texte) if accessible else (
                f"{_esc(texte)}<br><b>Réservé {'aux admins' if roles == (ROLE_ADMIN,) else 'au staff'}</b>")
            # Bouton du haut : bulle en dessous pour ne pas masquer le titre
            haut = math.sin(math.radians(-90 + 360 * i / n)) < -0.9
            with st.container(key=f"pfc_tuile_{i}"):
                st.markdown(
                    f"<div class='pfc-tuile{'' if accessible else ' pfc-tuile-off'}'>"
                    "<div class='pfc-tuile-icone'><svg viewBox='0 0 24 24' fill='none' stroke='currentColor' "
                    "stroke-width='1.7' stroke-linecap='round' stroke-linejoin='round'>"
                    f"{_ICONES_RUBRIQUES[icone]}</svg></div>"
                    f"<div class='pfc-tuile-titre'>{_esc(rub)}</div>"
                    f"<div class='pfc-bulle{' pfc-bulle-bas' if haut else ''}'>{bulle}</div>"
                    "</div>",
                    unsafe_allow_html=True,
                )
                if accessible:
                    st.button(rub, key=f"pfc_btn_tuile_{i}", on_click=_aller_rubrique,
                              args=(rub,), width="stretch")


def script_streamlit(pfc_kpi, edf_kpi, permissions, user_profile, page=None, sidebar=None):
    # sidebar : conteneur réservé par main() en haut de la sidebar (logo / profil / saison /
    # déconnexion) ; page : rubrique ouverte (None = st.session_state["pfc_rubrique"],
    # lui-même None = accueil en tuiles).
    _sb = sidebar if sidebar is not None else st.sidebar
    _sb.markdown(
        "<div style='display:flex;flex-direction:column;align-items:center;padding:24px 0 16px 0;border-bottom:1px solid rgba(0,163,224,0.15);margin-bottom:8px;'>"
        "<img src='https://i.postimg.cc/J4vyzjXG/Logo-Paris-FC.png' style='width:90px;height:90px;object-fit:contain;'>"
        "<div style='font-family:Oswald,sans-serif;font-size:9px;font-weight:500;letter-spacing:0.18em;text-transform:uppercase;color:#9FB8D8;margin-top:10px;'>Centre de Formation F&eacute;minin</div>"
        "</div>",
        unsafe_allow_html=True,
    )

    player_name = get_player_for_profile(user_profile, permissions)
    if player_name:
        player_name = canon_joueuse(player_name)  # même forme que les données et les listes
    _sb.markdown(
        f"<div style='font-family:Oswald,sans-serif;font-size:11px;font-weight:500;letter-spacing:0.14em;"
        f"text-transform:uppercase;color:#9FB8D8;padding:0 12px 2px 12px;'>Connecté</div>"
        f"<div style='font-family:Oswald,sans-serif;font-size:20px;font-weight:700;letter-spacing:0.06em;"
        f"text-transform:uppercase;color:#FFFFFF;padding:0 12px 12px 12px;'>{_esc(str(user_profile))}</div>",
        unsafe_allow_html=True,
    )

    if player_name:
        _sb.write(f"Joueuse associée : {player_name}")

    # Saison en cours (juillet → juin) sélectionnée par défaut ; « Toutes les saisons »
    # ou une saison passée se choisissent dans ce menu.
    _t = date.today()
    _a = _t.year if _t.month >= 7 else _t.year - 1
    _saison_cours = f"{_a % 100:02d}{(_a + 1) % 100:02d}"
    saison_options = ["Toutes les saisons", "2425", "2526", "2627"]
    if _saison_cours not in saison_options:
        saison_options.append(_saison_cours)
    selected_saison = _sb.selectbox("Saison", saison_options, index=saison_options.index(_saison_cours),
                                    key="sb_saison")
    # Rendre la saison accessible globalement dans tous les onglets
    st.session_state["selected_saison"] = selected_saison

    if _sb.button("🔒 Déconnexion"):
        st.session_state.authenticated = False
        st.session_state.user_profile = None
        st.session_state["pfc_rubrique"] = None
        st.rerun()

    if check_permission(user_profile, "update_data", permissions) or check_permission(user_profile, "all", permissions):
        pass  # Boutons admin déplacés dans l'onglet Gestion → Administration

    # Toujours garder une copie non-filtrée pour l'export, les comparaisons et le
    # rapport tactique (relu directement depuis session_state ailleurs) — dérivée
    # des paramètres reçus ici (collect_data() sans argument de saison = déjà
    # toutes saisons), capturée AVANT toute ré-affectation de pfc_kpi/edf_kpi par
    # le filtre saison ci-dessous. Recalculée à chaque rerun (un .copy() sur un
    # DataFrame déjà en mémoire est peu coûteux) plutôt que mise en cache dans
    # session_state : l'ancien cache ne se rafraîchissait que lorsque la saison de
    # la barre latérale changeait de valeur, donc restait bloqué sur une saison
    # filtrée (ex. après un test sur "2627") même en revenant exporter une autre
    # saison — l'export/la comparaison se retrouvait alors filtré(e) deux fois et
    # semblait avoir perdu des données.
    pfc_kpi_all = pfc_kpi.copy() if isinstance(pfc_kpi, pd.DataFrame) else pd.DataFrame()
    edf_kpi_all = edf_kpi.copy() if isinstance(edf_kpi, pd.DataFrame) else pd.DataFrame()
    st.session_state["pfc_kpi_all"] = pfc_kpi_all
    st.session_state["edf_kpi_all"] = edf_kpi_all

    # Filtrer par saison si nécessaire (collect_data déjà appelé dans main())
    if selected_saison != "Toutes les saisons":
        pfc_kpi, edf_kpi, _gps, _gpsw, _gps_match, _nr = collect_data(selected_saison)
        pfc_kpi = canon_df(pfc_kpi.copy() if isinstance(pfc_kpi, pd.DataFrame) else pfc_kpi, "Player")
        _gps, _gpsw, _gps_match = (canon_df(d.copy() if isinstance(d, pd.DataFrame) else d, "Player")
                                   for d in (_gps, _gpsw, _gps_match))
        st.session_state["name_report_df"] = _nr
        st.session_state["gps_raw_df"] = _gps
        st.session_state["gps_weekly_df"] = _gpsw
        st.session_state["gps_match_df"] = _gps_match
    # else : on garde pfc_kpi/edf_kpi passés en paramètre (déjà calculés)

    # Badge d'avertissements — affiché dans sidebar UNIQUEMENT pour les admins
    _sys_warns = st.session_state.get("_system_warnings", [])
    if _sys_warns and check_permission(user_profile, "all", permissions):
        n = len(_sys_warns)
        with _sb.expander(f"⚠️ {n} avertissement{'s' if n > 1 else ''}", expanded=False):
            for w in _sys_warns:
                st.caption(f"• {w}")

    if player_name and pfc_kpi is not None and not pfc_kpi.empty and "Player" in pfc_kpi.columns:
        pfc_kpi = filter_data_by_player(pfc_kpi, player_name)

    # =========================
    # EXPORT EXCEL (données préparées — affiché dans l'onglet Gestion)
    # =========================
    export_is_admin = check_permission(user_profile, "all", permissions)
    export_pfc = pfc_kpi_all if export_is_admin else pfc_kpi
    export_edf = edf_kpi_all if export_is_admin else edf_kpi
    export_gps_week = st.session_state.get("gps_weekly_df", pd.DataFrame())
    export_gps_raw = st.session_state.get("gps_raw_df", pd.DataFrame())
    export_names_report = st.session_state.get("name_report_df", pd.DataFrame())
    # Stocker en session pour accès depuis l'onglet Gestion
    st.session_state["_export_pfc"] = export_pfc
    st.session_state["_export_edf"] = export_edf
    st.session_state["_export_is_admin"] = export_is_admin

    role = get_user_role(user_profile, permissions)
    _is_staff_pro = str(user_profile).strip().lower() in ("staff pro", "staffpro", "staff_pro")

    if page is None:
        page = st.session_state.get("pfc_rubrique")
    if page is None:
        _render_accueil(user_profile, role, _is_staff_pro)
        return
    with st.container(key="pfc_retour"):
        st.button("←  Accueil", key="pfc_btn_accueil", on_click=_aller_rubrique, args=(None,))

    # =====================
    # =====================
    # PERFORMANCE
    # =====================
    if page == "Laboratoire":
        # Espace de test réservé aux admins (options du menu filtrées par rôle).
        if role != ROLE_ADMIN:
            st.error("Accès réservé aux administrateurs.")
        else:
            st.header("🧪 Laboratoire")
            st.info("Espace de test pour les nouvelles fonctionnalités, visible uniquement par les admins.")
            st.caption("La charge vs référence match / microcycle est passée dans Entraînement → ⚖️ Charge vs match.")

    elif page in RUBRIQUES_PERF:
        render_performance_page(pfc_kpi, edf_kpi, pfc_kpi_all, edf_kpi_all,
                                player_name, user_profile, permissions, role=role, rubrique=page)

    elif page == "Projection":
        if role not in (ROLE_ADMIN, ROLE_STAFF):
            st.error("Accès réservé au staff.")
        else:
            render_projection(user_profile)

    elif page == "Recrutement":
        if role not in (ROLE_ADMIN, ROLE_STAFF):
            st.error("Accès réservé au staff.")
        else:
            render_recrutement(pfc_kpi_all)

    elif page == "Gestion":
        st.header("⚙️ Gestion")

        if not check_permission(user_profile, "all", permissions):
            st.warning("⛔ Accès réservé aux administrateurs.")
        else:
            tab_fiches, tab_ref, tab_perms, tab_admin, tab_passerelles, tab_import = st.tabs(["👥 Effectif", "📋 Référentiel joueuses", "🔐 Profils & permissions", "🛠️ Administration", "📋 Passerelles", "📥 Import"])

            with tab_fiches:
                render_effectif(pfc_kpi)

            with tab_import:
                render_import_csv()

            # ── Référentiel joueuses ──────────────────────────────────────
            with tab_ref:
                st.subheader("Référentiel joueuses")
                ref_path = os.path.join(DATA_FOLDER, REFERENTIEL_FILENAME)
                if not os.path.exists(ref_path):
                    ref_path = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME) or ""

                if ref_path and os.path.exists(ref_path):
                    try:
                        ref_df = read_excel_auto(ref_path)
                        if isinstance(ref_df, dict):
                            ref_df = list(ref_df.values())[0] if ref_df else pd.DataFrame()
                        if isinstance(ref_df, pd.DataFrame) and not ref_df.empty:
                            st.caption(f"📁 Fichier : `{REFERENTIEL_FILENAME}` — {len(ref_df)} joueuses")
                            st.dataframe(ref_df, width="stretch")
                        else:
                            st.warning("Référentiel vide ou illisible.")
                    except Exception as e:
                        st.error(f"Erreur lecture référentiel : {e}")
                else:
                    st.info(f"Fichier référentiel introuvable localement (`{REFERENTIEL_FILENAME}`). Synchronisez la base depuis Drive.")

                # Rapport de concordance noms
                name_report_df = st.session_state.get("name_report_df", pd.DataFrame())
                if name_report_df is not None and not name_report_df.empty:
                    with st.expander(f"⚠️ Rapport de concordance noms ({len(name_report_df)} entrées)", expanded=False):
                        st.dataframe(name_report_df, width="stretch")

            # ── Profils & permissions ─────────────────────────────────────
            with tab_perms:
                st.subheader("Profils & permissions")
                if permissions:
                    rows = []
                    for profile, data in permissions.items():
                        rows.append({
                            "Profil": profile,
                            "Permissions": ", ".join(data.get("permissions", [])),
                            "Joueuse associée": data.get("player") or "—",
                        })
                    perms_df = pd.DataFrame(rows)
                    st.caption(f"{len(perms_df)} profil(s) chargé(s) depuis `{PERMISSIONS_FILENAME}`")
                    st.dataframe(perms_df, width="stretch")
                else:
                    st.info("Aucune permission chargée.")

            # ── Administration ────────────────────────────────────────────
            with tab_admin:
                st.subheader("Outils d'administration")

                col1, col2 = st.columns(2)

                with col1:
                    st.markdown("**Base de données**")
                    if st.button("🔄 Mettre à jour la base", key="gestion_update_db"):
                        st.session_state["_sync_done"] = False
                        st.session_state["_sync_force"] = True
                        st.session_state.pop("_tactical_files_cache", None)
                        st.cache_data.clear()
                        # Invalider le cache Parquet pour forcer le rechargement complet
                        for _cp in [PARQUET_PFC_PATH, PARQUET_GPS_PATH, PARQUET_GPSW_PATH,
                                    PARQUET_GPSM_PATH, PARQUET_EDF_PATH, PARQUET_META_PATH]:
                            if os.path.exists(_cp):
                                os.remove(_cp)
                        st.rerun()

                    if st.button("🔄 Synchroniser GPS Match", key="gestion_sync_gps_match"):
                        with st.spinner("Synchronisation GPS Match…"):
                            try:
                                ok, fail = sync_gps_match_from_drive()
                                st.cache_data.clear()
                                if ok:
                                    st.success(f"✅ {ok} fichier(s) synchronisé(s)" + (f", {fail} échec(s)" if fail else ""))
                                else:
                                    st.warning("Aucun fichier synchronisé.")
                                st.rerun()
                            except Exception as e:
                                st.error(f"Erreur sync GPS Match : {e}")

                with col2:
                    st.markdown("**Photos**")
                    if st.button("🖼️ Reconvertir les photos", key="gestion_reconvert_photos"):
                        with st.spinner("Reconversion en JPEG…"):
                            try:
                                ok, fail, errs = reconvert_photos_to_jpeg()
                                new_idx = build_photos_index_local()
                                st.session_state["photos_index"] = new_idx
                                ref_path_ph = os.path.join(DATA_FOLDER, REFERENTIEL_FILENAME)
                                if not os.path.exists(ref_path_ph):
                                    ref_path_ph = find_local_file_by_normalized_name(DATA_FOLDER, REFERENTIEL_FILENAME) or ""
                                st.session_state["photo_concordance"] = build_photo_concordance(ref_path_ph, new_idx)
                                if fail == 0:
                                    st.success(f"✅ {ok} photo(s) converties en JPEG")
                                else:
                                    st.warning(f"✅ {ok} OK — ⚠️ {fail} échec(s) : {', '.join(errs[:3])}")
                                st.rerun()
                            except Exception as e:
                                st.error(f"Erreur reconversion photos : {e}")

                st.markdown("---")
                st.markdown("**État du cache & session**")
                col3, col4 = st.columns(2)
                with col3:
                    gps_raw_info = st.session_state.get("gps_raw_df", pd.DataFrame())
                    gps_match_info = st.session_state.get("gps_match_df", pd.DataFrame())
                    n_raw = len(gps_raw_info) if gps_raw_info is not None and not gps_raw_info.empty else 0
                    n_match = len(gps_match_info) if gps_match_info is not None and not gps_match_info.empty else 0
                    st.caption(f"GPS brut en session : **{n_raw}** lignes")
                    st.caption(f"GPS match en session : **{n_match}** lignes")
                with col4:
                    n_pfc = len(pfc_kpi) if pfc_kpi is not None and not pfc_kpi.empty else 0
                    n_edf = len(edf_kpi) if edf_kpi is not None and not edf_kpi.empty else 0
                    st.caption(f"Stats PFC en mémoire : **{n_pfc}** lignes")
                    st.caption(f"Stats EDF en mémoire : **{n_edf}** lignes")

                warns = st.session_state.get("_system_warnings", [])
                if warns:
                    with st.expander(f"⚠️ {len(warns)} avertissement(s) système", expanded=True):
                        for w in warns:
                            st.caption(f"• {w}")

                # ── Export Excel ──────────────────────────────────────────
                st.markdown("---")
                st.markdown("**Export Excel**")
                _exp_pfc = st.session_state.get("_export_pfc", pd.DataFrame())
                _exp_edf = st.session_state.get("_export_edf", pd.DataFrame())
                _exp_is_admin = st.session_state.get("_export_is_admin", False)
                _exp_gps_week = st.session_state.get("gps_weekly_df", pd.DataFrame())
                _exp_gps_raw = st.session_state.get("gps_raw_df", pd.DataFrame())
                _exp_names = st.session_state.get("name_report_df", pd.DataFrame())

                scope_label = "Toute la base" if _exp_is_admin else "Données selon profil"
                st.caption(f"Contenu : {scope_label}")

                _exp_season = st.selectbox(
                    "Filtrer l'export par saison",
                    ["Toutes les saisons", "2425", "2526", "2627"],
                    index=0,
                    key="export_season_select_gestion",
                )
                _base_pfc = _exp_pfc.copy() if isinstance(_exp_pfc, pd.DataFrame) else pd.DataFrame()
                if _exp_season != "Toutes les saisons" and "Saison" in _base_pfc.columns:
                    _base_pfc = _base_pfc[_base_pfc["Saison"].astype(str) == _exp_season].copy()

                if st.button("Générer le fichier Excel", key="btn_generate_export_xlsx_gestion"):
                    _base_detail = denormalize_match_rows_from_per90(_base_pfc)
                    _global_players = aggregate_global_players(_base_pfc)
                    sheets = {
                        "PFC_Detail": _base_detail,
                        "PFC_Global_Joueuses": _global_players,
                        "EDF_Referentiel": _exp_edf,
                        "GPS_Hebdo": _exp_gps_week,
                        "GPS_Brut": _exp_gps_raw,
                        "Noms_Mapping_Report": _exp_names,
                    }
                    st.session_state["export_xlsx_bytes"] = build_excel_bytes(sheets)

                if st.session_state.get("export_xlsx_bytes"):
                    season_tag = "all" if _exp_season == "Toutes les saisons" else _exp_season
                    fname = f"parisfc_export_{season_tag}_{datetime.now().strftime('%Y%m%d_%H%M')}.xlsx"
                    st.download_button(
                        "⬇️ Télécharger l'Excel",
                        data=st.session_state["export_xlsx_bytes"],
                        file_name=fname,
                        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        key="download_export_xlsx_gestion",
                    )


            # ── Passerelles (déplacé depuis l'ancien onglet Programme talent) ──
            with tab_passerelles:
                st.header("🔄 Joueuses Passerelles")
                passerelle_data = load_passerelle_data()
                if not passerelle_data:
                    st.warning("Aucune donnée passerelle.")
                else:

                    pfc_source = pfc_kpi_all if isinstance(pfc_kpi_all, pd.DataFrame) and not pfc_kpi_all.empty else pfc_kpi
                    edf_source = edf_kpi_all if isinstance(edf_kpi_all, pd.DataFrame) and not edf_kpi_all.empty else edf_kpi

                    # Filtre saison sur pfc_source
                    _saison_sel_p = st.session_state.get("selected_saison", "Toutes les saisons")
                    if _saison_sel_p != "Toutes les saisons" and "Saison" in pfc_source.columns:
                        pfc_source = pfc_source[pfc_source["Saison"].astype(str) == _saison_sel_p].copy()

                    selected = st.selectbox("Sélectionnez une joueuse", list(passerelle_data.keys()), key="passerelle_player_sel")

                    # Récupérer index + concordance depuis la session (construits dans collect_data)
                    photos_index = st.session_state.get("photos_index") or build_photos_index_local()
                    concordance  = st.session_state.get("photo_concordance") or get_photo_concordance()

                    # Chercher la photo (mapping manuel en priorité absolue, puis concordance, puis fuzzy)
                    photo_path = find_photo_for_player(selected, concordance=concordance, photos_index=photos_index)
                    canon_selected = normalize_name_raw(selected)

                    selected_clean = nettoyer_nom_joueuse(selected)
                    info = passerelle_data[selected]

                    def _resolve_best_player_name(pass_key: str, pass_info: dict, candidates: list) -> str:
                        if not candidates:
                            return pass_key

                        nom = str(pass_info.get("Nom", "") or pass_key).strip()
                        prenom = str(pass_info.get("Prénom", "")).strip()
                        full = f"{nom} {prenom}".strip()

                        try:
                            base = normalize_str(full) if full else normalize_str(pass_key)
                        except Exception:
                            base = (full or pass_key).lower()

                        norm_map = {}
                        for c in candidates:
                            try:
                                norm_map[c] = normalize_str(str(c))
                            except Exception:
                                norm_map[c] = str(c).lower()

                        for c, cn in norm_map.items():
                            if cn == base:
                                return c

                        for c, cn in norm_map.items():
                            if base and base in cn:
                                return c

                        best_norm = get_close_matches(base, list(norm_map.values()), n=1, cutoff=0.55)
                        if best_norm:
                            inv = {v: k for k, v in norm_map.items()}
                            return inv.get(best_norm[0], pass_key)

                        return pass_key

                    stats_candidates = []
                    if isinstance(pfc_source, pd.DataFrame) and not pfc_source.empty:
                        for col in ["Joueuse", "Player", "Nom", "NOM", "Joueur"]:
                            if col in pfc_source.columns:
                                stats_candidates = sorted(pfc_source[col].dropna().astype(str).unique().tolist())
                                break

                    gps_candidates = []
                    gps_raw_all = st.session_state.get("gps_raw_df", pd.DataFrame())
                    if isinstance(gps_raw_all, pd.DataFrame) and not gps_raw_all.empty and "Player" in gps_raw_all.columns:
                        gps_candidates = sorted(gps_raw_all["Player"].dropna().astype(str).unique().tolist())

                    candidates = sorted(set(stats_candidates + gps_candidates))
                    resolved_player = _resolve_best_player_name(selected, info, candidates)

                    # ── Carte Identité — design fiche joueur ────────────────────────
                    # Préparer les données d'affichage
                    prenom_val  = _esc(str(info.get("Prénom", "") or ""))
                    nom_val     = info.get("Nom", selected) or selected
                    poste1_val  = info.get("Poste 1", "") or ""
                    poste2_val  = info.get("Poste 2", "") or ""
                    pied_val    = info.get("Pied Fort", "") or ""
                    taille_val  = info.get("Taille", "") or ""
                    ddn_val = info.get("Date de naissance", "") or ""  # déjà nettoyé dans load_passerelle_data

                    if str(taille_val).lower() in ("nan", "none", ""): taille_val = ""
                    if str(poste1_val).lower() in ("nan", "none", ""): poste1_val = ""
                    if str(poste2_val).lower() in ("nan", "none", ""): poste2_val = ""
                    if str(pied_val).lower()   in ("nan", "none", ""): pied_val   = ""

                    # Photo bytes pour base64
                    photo_b64 = ""
                    photo_src = photo_path if (photo_path and os.path.exists(photo_path)) else None
                    if photo_src is None and info.get("Photo"):
                        photo_src = info["Photo"]
                    if photo_src and os.path.exists(str(photo_src)):
                        _cache_key = f"_photo_b64_{photo_src}"
                        if _cache_key in st.session_state:
                            photo_b64 = st.session_state[_cache_key]
                        else:
                            _pb = load_photo_bytes(photo_src)
                            if _pb:
                                import base64 as _b64
                                photo_b64 = "data:image/jpeg;base64," + _b64.b64encode(_pb).decode()
                                st.session_state[_cache_key] = photo_b64

                    # Badges postes
                    def _badge(txt, color="#1FA8E0"):
                        return f"<span style='background:transparent;color:{color};padding:3px 10px;border-radius:2px;font-size:11px;font-weight:600;letter-spacing:0.08em;text-transform:uppercase;margin-right:8px;border:1px solid {color};font-family:Oswald,sans-serif;'>{txt}</span>"

                    postes_html = ""
                    if poste1_val: postes_html += _badge(poste1_val, "#1FA8E0")
                    if poste2_val: postes_html += _badge(poste2_val, "#6ECFEF")

                    pied_icon  = "🦶 " + pied_val if pied_val else ""
                    taille_str = f"📏 {taille_val}" if taille_val else ""
                    ddn_str    = f"🎂 {ddn_val}"  if ddn_val    else ""

                    details_lines = [x for x in [ddn_str, taille_str, pied_icon] if x]
                    details_html = "".join(
                        f"<div style='color:#9FB8D8;font-size:13px;margin-top:7px;font-family:Inter,sans-serif;letter-spacing:0.04em;'>{d}</div>"
                        for d in details_lines
                    )

                    photo_html = (
                        f"<img src='{photo_b64}' style='width:160px;height:200px;object-fit:cover;object-position:top;"
                        f"border-radius:4px;box-shadow:0 0 0 1px rgba(0,163,224,0.3),0 8px 32px rgba(0,0,0,0.6);display:block;'/>"
                        if photo_b64 else
                        "<div style='width:160px;height:200px;background:#0E2B5E;border-radius:4px;"
                        "display:flex;align-items:center;justify-content:center;"
                        "font-size:56px;border:1px solid rgba(0,163,224,0.2);'>👤</div>"
                    )

                    card_html = f"""
                    <div style='
                        background: #0E2B5E;
                        border: 1px solid rgba(0,163,224,0.2);
                        border-top: 2px solid #1FA8E0;
                        border-radius: 4px;
                        padding: 28px 32px;
                        display: flex;
                        gap: 32px;
                        align-items: flex-start;
                        margin-bottom: 8px;
                        box-shadow: 0 4px 24px rgba(0,0,0,0.5);
                    '>
                        <!-- Photo -->
                        <div style='flex-shrink:0;'>
                            {photo_html}
                        </div>
                        <!-- Infos -->
                        <div style='flex:1;min-width:0;'>
                            <div style='color:#1FA8E0;font-family:Oswald,sans-serif;font-size:10px;font-weight:500;letter-spacing:0.20em;text-transform:uppercase;margin-bottom:10px;'>Paris FC — Joueuse Passerelle</div>
                            <div style='color:#C8D8E8;font-family:Inter,sans-serif;font-size:26px;font-weight:300;line-height:1;margin-bottom:2px;'>{prenom_val}</div>
                            <div style='color:#FFFFFF;font-family:Oswald,sans-serif;font-size:36px;font-weight:700;letter-spacing:0.05em;text-transform:uppercase;line-height:1;margin-bottom:18px;'>{_esc(str(nom_val).upper())}</div>
                            <div style='margin-bottom:18px;'>{postes_html}</div>
                            <div style='width:32px;height:1px;background:#1FA8E0;margin-bottom:14px;opacity:0.5;'></div>
                            {details_html}
                        </div>
                    </div>
                    """
                    st.markdown(card_html, unsafe_allow_html=True)

                    # Bouton changer / associer la photo sous la carte
                    btn_label = "🔄 Changer la photo" if photo_src else "📷 Associer une photo"
                    with st.expander(btn_label, expanded=(photo_src is None)):
                        _render_photo_picker(selected, canon_selected, photos_index)

                    if resolved_player and resolved_player != selected:
                        st.caption(f"↳ Données liées à : **{resolved_player}**")


                    st.divider()

                    tab_stats, tab_obj, tab_edf, tab_gps = st.tabs(["📈 Statistiques", "🎯 Objectifs", "🆚 Comparaison EDF", "🏃 Données physiques (GPS)"])

                    with tab_obj:
                        # ── Récupération des objectifs depuis le fichier passerelle ──
                        _obj1 = (info.get("Objectif 1", "") or "") if info else ""
                        _obj2 = (info.get("Objectif 2", "") or "") if info else ""
                        _obj3 = (info.get("Objectif 3", "") or "") if info else ""
                        _objectifs = [(f"Objectif {i+1}", o) for i, o in enumerate([_obj1, _obj2, _obj3]) if o.strip()]

                        if not _objectifs:
                            st.info("Aucun objectif défini pour cette joueuse. Ajoutez les colonnes **Objectif 1**, **Objectif 2**, **Objectif 3** dans le fichier Excel passerelle.")
                        else:
                            # ── Affichage des objectifs texte ──
                            for _onum, _otxt in _objectifs:
                                st.markdown(
                                    f"<div style='background:#0E2B5E; border-left:2px solid #1FA8E0; "
                                    f"border-radius:2px; padding:12px 16px; margin-bottom:8px; color:#C8D8E8; font-size:15px;'>"
                                    f"<span style='color:#1FA8E0; font-family:Oswald,sans-serif; font-weight:600; font-size:11px; text-transform:uppercase; "
                                    f"letter-spacing:0.12em;'>{_onum}</span><br/><span style='font-size:15px;font-family:Inter,sans-serif;'>{_otxt}</span></div>",
                                    unsafe_allow_html=True
                                )

                            # ── Évaluations depuis le CSV Google Forms ──
                            st.markdown("---")
                            st.markdown("**Évaluations du staff**")
                            _evals_df = load_objectifs_evaluations()

                            if _evals_df.empty:
                                st.caption("📋 Aucune évaluation disponible. Une fois le Google Forms créé, synchronisez le CSV via le bouton ci-dessous.")
                            else:
                                _joueur_col = "Joueuse" if "Joueuse" in _evals_df.columns else None
                                _obj_col    = "Objectif évalué" if "Objectif évalué" in _evals_df.columns else None
                                _note_col   = "Note" if "Note" in _evals_df.columns else None

                                if _joueur_col and _obj_col and _note_col:
                                    _sel_norm = normalize_str(selected) if selected else ""
                                    _mask = _evals_df[_joueur_col].apply(
                                        lambda x: _sel_norm in normalize_str(str(x)) or normalize_str(str(x)) in _sel_norm
                                    )
                                    _player_evals = _evals_df[_mask].copy()

                                    if _player_evals.empty:
                                        st.caption(f"Aucune évaluation enregistrée pour **{selected}**.")
                                    else:
                                        _cols_diag = st.columns(min(len(_objectifs), 3))
                                        for _ci, (_onum, _otxt) in enumerate(_objectifs):
                                            _obj_mask = _player_evals[_obj_col].apply(
                                                lambda x: normalize_str(str(x)) in normalize_str(_otxt)
                                                         or normalize_str(_otxt) in normalize_str(str(x))
                                            )
                                            _obj_evals = _player_evals[_obj_mask][_note_col].dropna()
                                            with _cols_diag[_ci % 3]:
                                                if _obj_evals.empty:
                                                    st.caption(f"Pas encore d'évaluation pour **{_onum}**.")
                                                else:
                                                  with MPL_LOCK:
                                                    _moy = _obj_evals.mean()
                                                    _n_evals = len(_obj_evals)
                                                    # Jauge matplotlib (demi-cercle)
                                                    import numpy as _np
                                                    _gfig, _gax = plt.subplots(figsize=(3.5, 2.2), subplot_kw=dict(aspect="equal"))
                                                    _gfig.patch.set_facecolor("#061A40")
                                                    _gax.set_facecolor("#061A40")
                                                    _gfig.set_dpi(90)
                                                    # Zones de couleur
                                                    for _start, _end, _col in [(0,2,"#3A1010"),(2,3.5,"#3A2A00"),(3.5,5,"#003A50")]:
                                                        _th = _np.linspace(_np.pi, _np.pi*(1 - _start/5), 50)
                                                        _th2 = _np.linspace(_np.pi*(1 - _start/5), _np.pi*(1 - _end/5), 50)
                                                        _th_zone = _np.linspace(_np.pi*(1 - _start/5), _np.pi*(1 - _end/5), 50)
                                                        _gax.barh(0, (_end-_start)/5*_np.pi, left=_np.pi*(1-_end/5), height=0.5,
                                                                  color=_col, align="center")
                                                    # Arc de fond
                                                    _theta_bg = _np.linspace(_np.pi, 0, 200)
                                                    _gax.plot(_np.cos(_theta_bg)*0.85, _np.sin(_theta_bg)*0.85, color="#2A4A7A", lw=8)
                                                    # Arc valeur
                                                    _theta_v = _np.linspace(_np.pi, _np.pi*(1 - _moy/5), 200)
                                                    _gax.plot(_np.cos(_theta_v)*0.85, _np.sin(_theta_v)*0.85, color="#1FA8E0", lw=8)
                                                    # Aiguille
                                                    _angle = _np.pi*(1 - _moy/5)
                                                    _gax.annotate("", xy=(_np.cos(_angle)*0.7, _np.sin(_angle)*0.7),
                                                                  xytext=(0,0), arrowprops=dict(arrowstyle="-|>", color="#1FA8E0", lw=2))
                                                    # Texte valeur
                                                    _gax.text(0, -0.15, f"{_moy:.2f}/5", ha="center", va="center",
                                                              fontsize=16, fontweight="bold", color="#1FA8E0")
                                                    _gax.text(0, -0.45, f"{_onum}", ha="center", va="center",
                                                              fontsize=9, color="#C8D8E8", fontfamily="monospace")
                                                    _short_txt = _otxt[:35]+"…" if len(_otxt)>35 else _otxt
                                                    _gax.text(0, -0.65, _short_txt, ha="center", va="center",
                                                              fontsize=7, color="#9FB8D8")
                                                    _gax.set_xlim(-1.1, 1.1)
                                                    _gax.set_ylim(-0.8, 1.1)
                                                    _gax.axis("off")
                                                    _gfig.subplots_adjust(top=1, bottom=0, left=0, right=1)
                                                    st.pyplot(_gfig, width="stretch")
                                                    plt.close(_gfig)
                                                    st.caption(f"Moyenne sur {_n_evals} évaluation{'s' if _n_evals > 1 else ''}")
                                else:
                                    st.caption("⚠️ Format du CSV inattendu — colonnes attendues : Joueuse, Objectif évalué, Note.")


                    with tab_stats:
                        st.subheader("Statistiques joueuse")

                        if not isinstance(pfc_source, pd.DataFrame) or pfc_source.empty:
                            st.warning("Aucune donnée statistiques PFC disponible.")
                        else:
                            player_col = None
                            for col in ["Joueuse", "Player", "Nom", "NOM", "Joueur"]:
                                if col in pfc_source.columns:
                                    player_col = col
                                    break

                            if player_col is None:
                                st.warning("Impossible d'identifier la colonne 'joueuse' dans les statistiques PFC.")
                            else:
                                pfc_player_df = pfc_source[pfc_source[player_col].astype(str) == str(resolved_player)].copy()
                                if pfc_player_df.empty:
                                    try:
                                        base = normalize_str(str(resolved_player))
                                        pfc_player_df = pfc_source[pfc_source[player_col].astype(str).map(lambda x: normalize_str(str(x)) == base)].copy()
                                    except Exception:
                                        pass

                                if pfc_player_df.empty:
                                    st.info("Aucune ligne statistique trouvée pour cette joueuse.")
                                else:
                                    try:
                                        aggregated = aggregate_player_stats(pfc_player_df)
                                    except Exception:
                                        num_cols = pfc_player_df.select_dtypes(include="number").columns.tolist()
                                        aggregated = pfc_player_df[num_cols].mean(numeric_only=True).to_frame().T
                                        aggregated.insert(0, "Joueuse", resolved_player)

                                    try:
                                        _radar_result = create_individual_radar(aggregated)
                                        if _radar_result is not None:
                                          with MPL_LOCK:
                                            fig = _radar_result[0] if isinstance(_radar_result, tuple) else _radar_result
                                            st.pyplot(fig, width="stretch")
                                            plt.close(fig)
                                    except Exception as e:
                                        st.warning(f"Radar indisponible : {e}")

                                    with st.expander("Voir les données agrégées"):
                                        st.dataframe(aggregated, width="stretch")

                    with tab_edf:
                        st.subheader("Comparaison avec le référentiel EDF")

                        if not isinstance(edf_source, pd.DataFrame) or edf_source.empty:
                            st.warning("Aucune donnée EDF disponible.")
                        else:
                            poste_default = str(info.get("Poste 1", "")).strip()
                            postes = []
                            poste_col = None
                            for col in ["Poste", "POSTE", "Position", "POS"]:
                                if col in edf_source.columns:
                                    postes = sorted(edf_source[col].dropna().astype(str).unique().tolist())
                                    poste_col = col
                                    break

                            if poste_col is None or not postes:
                                st.warning("Impossible d'identifier la colonne 'Poste' dans le référentiel EDF.")
                            else:
                                idx_default = 0
                                if poste_default:
                                    try:
                                        m = get_close_matches(poste_default, postes, n=1, cutoff=0.4)
                                        if m:
                                            idx_default = postes.index(m[0])
                                    except Exception:
                                        pass

                                poste_sel = st.selectbox("Poste EDF de référence", postes, index=idx_default, key="passerelle_poste_edf_sel")

                                player_df = prepare_comparison_data(pfc_source, resolved_player, selected_matches=None)

                                edf_line = edf_source[edf_source["Poste"] == poste_sel].copy()
                                if player_df is None or player_df.empty:
                                    st.info("Pas assez de données match pour cette joueuse.")
                                elif edf_line.empty:
                                    st.info("Référentiel EDF indisponible pour ce poste.")
                                else:
                                    edf_label = str(poste_sel)
                                    edf_line = edf_line.copy()
                                    edf_line["Player"] = edf_label
                                    if "Poste" in edf_line.columns:
                                        edf_line = edf_line.drop(columns=["Poste"])
                                    players_data = pd.concat([player_df, edf_line], ignore_index=True, sort=False)

                                    fig = create_comparison_radar(
                                        players_data,
                                        player1_name=str(resolved_player),
                                        player2_name=edf_label,
                                        exclude_creativity=True,
                                    )
                                    if fig is not None:
                                      with MPL_LOCK:
                                        st.pyplot(fig, width="stretch")
                                        plt.close(fig)  # libère la mémoire
                                    else:
                                        st.info("Impossible de générer le radar de comparaison.")

                    with tab_gps:
                        st.subheader("Données physiques (GPS)")

                        gps_raw = st.session_state.get("gps_raw_df", pd.DataFrame())
                        gps_weekly = st.session_state.get("gps_weekly_df", pd.DataFrame())

                        if gps_raw is None or gps_raw.empty:
                            st.warning("Aucune donnée GPS brute trouvée.")
                        else:
                            gps_raw = ensure_date_column(gps_raw)

                            dgps = gps_raw[gps_raw.get("Player", pd.Series(dtype=str)).astype(str) == str(resolved_player)].copy()
                            if dgps.empty:
                                try:
                                    base = normalize_str(str(resolved_player))
                                    dgps = gps_raw[gps_raw.get("Player", pd.Series(dtype=str)).astype(str).map(lambda x: normalize_str(str(x)) == base)].copy()
                                except Exception:
                                    pass

                            if dgps.empty:
                                st.info("Aucune ligne GPS pour cette joueuse.")
                            else:
                                tab_raw_g, tab_week_g, tab_graph_g = st.tabs(
                                    ["🧾 Brutes", "📅 Global", "📈 Microcycle MD-6 → MD"]
                                )

                                with tab_raw_g:
                                    d = ensure_date_column(dgps.copy())

                                    c1, c2 = st.columns(2)
                                    with c1:
                                        if d["DATE"].notna().sum() == 0:
                                            st.info("Aucune date exploitable.")
                                            date_range = None
                                        else:
                                            min_date = d["DATE"].min()
                                            max_date = d["DATE"].max()
                                            default_range = (min_date.date(), max_date.date())
                                            date_range = st.date_input("Période", value=default_range, key="passerelle_gps_raw_date_range")

                                    with c2:
                                        if "__source_file" in d.columns:
                                            srcs = ["Tous"] + sorted(d["__source_file"].dropna().astype(str).unique().tolist())
                                            src_sel = st.selectbox("Fichier source (optionnel)", srcs, key="passerelle_gps_raw_src_sel")
                                        else:
                                            src_sel = "Tous"

                                    if isinstance(date_range, tuple) and len(date_range) == 2 and date_range[0] and date_range[1]:
                                        d = d[(d["DATE"] >= pd.Timestamp(date_range[0])) & (d["DATE"] <= pd.Timestamp(date_range[1]))].copy()
                                    if src_sel != "Tous" and "__source_file" in d.columns:
                                        d = d[d["__source_file"].astype(str) == str(src_sel)].copy()

                                    show_cols = [c for c in [
                                        "DATE", "SEMAINE", "Player", "NOM",
                                        "Durée", "Durée_min",
                                        "Distance (m)", "Distance HID (>13 km/h)", "Distance HID (>19 km/h)",
                                        "Distance 13-19 (m)", "Distance 19-23 (m)", "Distance >23 (m)",
                                        "CHARGE", "RPE",
                                        "Sprints_23", "Sprints_25",
                                        "Vitesse max (km/h)",
                                        "__name_status", "__source_file"
                                    ] if c in d.columns]

                                    st.dataframe(d.sort_values("DATE", ascending=False)[show_cols], width="stretch")

                                with tab_week_g:
                                    tmp = dgps.copy()
                                    tmp = tmp[tmp["DATE"].notna()].copy()
                                    if tmp.empty:
                                        st.info("Pas de dates exploitables pour cette joueuse.")
                                    else:
                                        tmp["DATE"] = pd.to_datetime(tmp["DATE"], errors="coerce")
                                        min_d = tmp["DATE"].min().date()
                                        max_d = tmp["DATE"].max().date()

                                        end_date_ui = st.date_input(
                                            "Date de fin (fenêtre = 7 jours précédents inclus)",
                                            value=max_d,
                                            min_value=min_d,
                                            max_value=max_d,
                                            key="passerelle_gps_end_date_7d",
                                        )

                                        df_7j, summary = gps_last_7_days_summary(gps_raw, resolved_player, end_date=pd.Timestamp(end_date_ui))

                                        if summary is None or summary.empty:
                                            st.info("Aucune donnée sur cette fenêtre de 7 jours.")
                                        else:
                                            st.dataframe(summary, width="stretch")

                                            with st.expander("Voir le détail (lignes brutes sur la période 7 jours)"):
                                                show_cols = [c for c in [
                                                    "DATE", "SEMAINE", "Player", "NOM",
                                                    "Durée", "Durée_min",
                                                    "Distance (m)", "Distance HID (>13 km/h)", "Distance HID (>19 km/h)",
                                                    "Distance 13-19 (m)", "Distance 19-23 (m)", "Distance >23 (m)",
                                                    "CHARGE", "RPE",
                                                    "__name_status", "__source_file"
                                                ] if c in df_7j.columns]
                                                st.dataframe(df_7j.sort_values("DATE", ascending=False)[show_cols], width="stretch")

                                            if gps_weekly is not None and not gps_weekly.empty and "SEMAINE" in gps_weekly.columns:
                                                st.divider()
                                                st.caption("Vue hebdomadaire (somme par semaine ISO)")
                                                dw = gps_weekly[gps_weekly["Player"].astype(str) == str(resolved_player)].copy()
                                                if not dw.empty:
                                                    st.dataframe(dw.sort_values("SEMAINE"), width="stretch")

                                with tab_graph_g:
                                    dg = dgps.copy()
                                    dg = dg[dg["DATE"].notna()].copy()

                                    if dg.empty:
                                        st.info("Pas de dates exploitables pour cette joueuse.")
                                    else:
                                        max_date = dg["DATE"].max().normalize()
                                        min_date = dg["DATE"].min().normalize()

                                        end_date = st.date_input(
                                            "Date de référence (MD)",
                                            value=max_date.date(),
                                            min_value=min_date.date(),
                                            max_value=max_date.date(),
                                            key="passerelle_gps_md_ref_date",
                                        )

                                        summary_md = build_md_window_summary(dg, pd.Timestamp(end_date), days=7)

                                        if summary_md is None or summary_md.empty:
                                            st.info("Aucune donnée sur cette fenêtre de 7 jours.")
                                        else:
                                            st.dataframe(summary_md, width="stretch")
                                            try:
                                                default_lines = [c for c in [
                                                    "Moyenne de Distance (m)",
                                                    "Moyenne de Distance HID (>13 km/h)",
                                                    "Moyenne de Distance 13-19 (m)",
                                                    "Moyenne de Distance 19-23 (m)",
                                                    "Moyenne de Distance >23 (m)",
                                                ] if c in summary_md.columns]
                                                selected_lines = st.multiselect(
                                                    "Courbes affichées (axe droit)",
                                                    [c for c in summary_md.columns if c not in ["MD", "MD_num"]],
                                                    default=default_lines,
                                                    key="passerelle_gps_selected_lines"
                                                )
                                                fig = plot_gps_md_graph(summary_md, selected_lines=selected_lines)
                                                if fig is not None:
                                                  with MPL_LOCK:
                                                    st.pyplot(fig, width="stretch")
                                                    plt.close(fig)  # libère la mémoire
                                            except Exception as e:
                                                st.warning(f"Graphique indisponible : {e}")

    # Page retirée du menu le 02/11/2026 (plus utilisée) : code et données (talent_rdv,
    # programme_talent_players.json) conservés — la remettre dans options pour la réafficher.
    elif page == "Programme talent":
        st.header("✨ Programme talent")
        st.caption("Suivi des rendez-vous (médical/physique, psy, développement) des joueuses du programme talent.")

        _pt_players = retirer_parties(load_programme_talent_players())

        with st.expander("⚙️ Gérer les joueuses du programme talent"):
            _pt_all_players = sorted(pfc_kpi_all["Player"].dropna().apply(nettoyer_nom_joueuse).unique().tolist()) \
                               if pfc_kpi_all is not None and not pfc_kpi_all.empty else []
            _pt_picked = st.multiselect(
                "Joueuses suivies", _pt_all_players,
                default=[p for p in _pt_players if p in _pt_all_players],
                key="pt_players_multiselect"
            )
            if st.button("💾 Enregistrer la liste", key="pt_players_save"):
                if save_programme_talent_players(_pt_picked):
                    st.success("Liste mise à jour.")
                    st.rerun()
                else:
                    st.error("Échec de l'enregistrement.")

        if not _pt_players:
            st.info("Aucune joueuse dans le programme talent pour l'instant. Utilise le panneau ci-dessus pour en ajouter.")
        else:
            _pt_sb = get_supabase_client()
            if _pt_sb is None:
                st.warning("Connexion Supabase non configurée (SUPABASE_URL / SUPABASE_SERVICE_KEY manquants dans les secrets).")
            else:
                _pt_categories = {
                    "Médical / physique": ["Kiné", "Médecin", "Prépa physique", "Ostéo", "Soin", "Autre"],
                    "Psy":                ["Psychologue", "Entretien", "Autre"],
                    "Développement":      ["Scolarité", "Media training", "Langues", "Nutrition", "Autre"],
                }
                _pt_couleurs_cat = {
                    "Médical / physique": "#e74c3c",
                    "Psy":                "#9b59b6",
                    "Développement":      "#3498db",
                }
                _pt_jours_fr = {0: "Lun", 1: "Mar", 2: "Mer", 3: "Jeu", 4: "Ven", 5: "Sam", 6: "Dim"}
                _pt_toute_equipe = "Toute l'équipe"

                @st.cache_data(ttl=60)
                def _pt_load_rdv(_players_key: tuple) -> pd.DataFrame:
                    _res = _pt_sb.table("talent_rdv").select("*").in_("joueuse", list(_players_key)).order("date", desc=True).execute()
                    _df = pd.DataFrame(_res.data)
                    if not _df.empty:
                        _df["date"] = pd.to_datetime(_df["date"])
                    return _df

                def _pt_invalidate():
                    _pt_load_rdv.clear()

                def _pt_saison_de(d) -> int:
                    return d.year if d.month >= 7 else d.year - 1

                def _pt_label_saison(s: int) -> str:
                    return f"{str(s)[-2:]}/{str(s + 1)[-2:]}"

                _pt_palette = ["#e6194B", "#3cb44b", "#4363d8", "#f58231", "#911eb4",
                               "#42d4f4", "#f032e6", "#469990", "#9A6324", "#808000"]
                _pt_couleurs_j = {nom: _pt_palette[i % len(_pt_palette)] for i, nom in enumerate(_pt_players)}

                try:
                    _df_rdv = _pt_load_rdv(tuple(sorted(_pt_players)))
                except Exception as _pt_e:
                    st.error(
                        f"Impossible de charger les RDV depuis Supabase (la table `talent_rdv` "
                        f"existe-t-elle ?) → {_pt_e}"
                    )
                    st.stop()

                _pt_tab_semaine, _pt_tab_saison, _pt_tab_gestion = st.tabs(
                    ["📅 Semaine", "📊 Saison", "🛠️ Gestion des RDV"]
                )

                # ── Semaine ──────────────────────────────────────────────────
                with _pt_tab_semaine:
                    _pt_f_sem = st.selectbox("Joueuse", [_pt_toute_equipe] + _pt_players, key="pt_sem_filtre")
                    _pt_d_view = _df_rdv if (_df_rdv.empty or _pt_f_sem == _pt_toute_equipe) else _df_rdv[_df_rdv["joueuse"] == _pt_f_sem]

                    if "pt_lundi_input" not in st.session_state:
                        _pt_t = date.today()
                        st.session_state["pt_lundi_input"] = _pt_t - timedelta(days=_pt_t.weekday())

                    def _pt_decale_semaine(n):
                        # Callback on_click : s'exécute AVANT le rerun, donc AVANT que le
                        # widget date_input(key="pt_lundi_input") ne soit réinstancié —
                        # modifier st.session_state ici est valide (contrairement à un
                        # simple `if bouton:` qui tenterait de le faire après coup).
                        _cur = st.session_state["pt_lundi_input"]
                        _cur = _cur - timedelta(days=_cur.weekday())
                        st.session_state["pt_lundi_input"] = _cur + timedelta(days=7 * n)

                    _pt_saut = st.date_input("Semaine du", format="DD/MM/YYYY", key="pt_lundi_input")
                    _pt_b1, _pt_b2 = st.columns(2)
                    _pt_b1.button("◀ Semaine précédente", key="pt_wk_prev", width="stretch",
                                  on_click=_pt_decale_semaine, args=(-1,))
                    _pt_b2.button("Semaine suivante ▶", key="pt_wk_next", width="stretch",
                                  on_click=_pt_decale_semaine, args=(1,))

                    _pt_lundi = _pt_saut - timedelta(days=_pt_saut.weekday())
                    _pt_dimanche = _pt_lundi + timedelta(days=6)
                    st.markdown(f"**Semaine du {_pt_lundi.strftime('%d/%m')} au {_pt_dimanche.strftime('%d/%m/%y')}**")

                    _pt_cols = st.columns(7)
                    for _pt_c, _pt_jour in zip(_pt_cols, [_pt_lundi + timedelta(days=i) for i in range(7)]):
                        with _pt_c:
                            st.markdown(f"**{_pt_jours_fr[_pt_jour.weekday()]} {_pt_jour.strftime('%d/%m')}**")
                            _pt_rdv_jour = (
                                _pt_d_view[_pt_d_view["date"].dt.date == _pt_jour].sort_values("joueuse")
                                if not _pt_d_view.empty else _pt_d_view
                            )
                            if _pt_rdv_jour.empty:
                                st.caption("—")
                            for _, _pt_r in _pt_rdv_jour.iterrows():
                                _pt_c_hex = _pt_couleurs_j.get(_pt_r["joueuse"], "#888")
                                _pt_nom = "" if _pt_f_sem != _pt_toute_equipe else f"<b>{_esc(str(_pt_r['joueuse']))}</b><br>"
                                _pt_com = f"<br><span style='opacity:.7'>{_esc(str(_pt_r['commentaire']))}</span>" if pd.notna(_pt_r["commentaire"]) else ""
                                st.markdown(
                                    f"<div style='background:{_pt_c_hex}22;border-left:3px solid {_pt_c_hex};"
                                    f"padding:4px 6px;margin-bottom:5px;border-radius:4px;"
                                    f"font-size:0.8em;line-height:1.25'>{_pt_nom}"
                                    f"{_esc(str(_pt_r['type'] or _pt_r['categorie']))}"
                                    f"<br><span style='opacity:.6;font-size:.9em'>{_esc(str(_pt_r['categorie']))}</span>"
                                    f"{_pt_com}</div>",
                                    unsafe_allow_html=True,
                                )

                # ── Saison ───────────────────────────────────────────────────
                with _pt_tab_saison:
                    if _df_rdv.empty:
                        st.info("Aucun RDV enregistré pour l'instant.")
                    else:
                        _pt_df_s = _df_rdv.copy()
                        _pt_df_s["saison"] = _pt_df_s["date"].apply(lambda d: _pt_saison_de(d.date()))
                        _pt_saisons = sorted(_pt_df_s["saison"].unique(), reverse=True)

                        _pt_sc1, _pt_sc2 = st.columns(2)
                        _pt_sais = _pt_sc1.selectbox("Saison", _pt_saisons, format_func=_pt_label_saison, key="pt_saison_sel")
                        _pt_f2 = _pt_sc2.selectbox("Joueuse", [_pt_toute_equipe] + _pt_players, key="pt_sais_filtre")

                        _pt_d_sais = _pt_df_s[_pt_df_s["saison"] == _pt_sais]
                        if _pt_f2 != _pt_toute_equipe:
                            _pt_d_sais = _pt_d_sais[_pt_d_sais["joueuse"] == _pt_f2]

                        if _pt_d_sais.empty:
                            st.info("Aucun RDV pour cette sélection.")
                        else:
                            st.markdown("#### Timeline des rendez-vous")
                            _pt_fig = px.scatter(
                                _pt_d_sais, x="date", y="joueuse", color="categorie",
                                color_discrete_map=_pt_couleurs_cat,
                                category_orders={"categorie": list(_pt_categories.keys()), "joueuse": _pt_players},
                                hover_data={"type": True, "commentaire": True,
                                            "date": "|%d/%m/%Y", "joueuse": False},
                                labels={"categorie": "Catégorie", "joueuse": "", "date": "Date"},
                            )
                            _pt_fig.update_traces(marker=dict(size=13, line=dict(width=1, color="white")))
                            _pt_fig.update_layout(
                                height=max(280, 60 * _pt_d_sais["joueuse"].nunique()),
                                legend_title_text="Catégorie", margin=dict(l=0, r=0, t=10, b=0),
                                plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
                                font=dict(color="#C8D8E8"),
                            )
                            _pt_fig.update_xaxes(tickformat="%d/%m")
                            st.plotly_chart(_pt_fig, width="stretch")

                            st.markdown("#### Récapitulatif de la saison")
                            _pt_recap = (
                                _pt_d_sais.pivot_table(
                                    index="joueuse", columns="categorie",
                                    values="id", aggfunc="count", fill_value=0,
                                )
                                .reindex(columns=list(_pt_categories.keys()), fill_value=0)
                            )
                            _pt_recap["Total"] = _pt_recap.sum(axis=1)
                            _pt_recap = _pt_recap.reset_index().rename(columns={"joueuse": "Joueuse"})
                            st.dataframe(_pt_recap, width="stretch", hide_index=True)

                # ── Gestion des RDV ──────────────────────────────────────────
                with _pt_tab_gestion:
                    st.markdown("#### Ajouter un rendez-vous")
                    _pt_a1, _pt_a2 = st.columns(2)
                    _pt_j_nom = _pt_a1.selectbox("Joueuse", _pt_players, key="pt_add_joueuse")
                    _pt_a_date = _pt_a2.date_input("Date", value=date.today(), format="DD/MM/YYYY", key="pt_add_date")
                    _pt_cats = list(_pt_categories.keys())
                    _pt_a_cat = _pt_a1.selectbox("Catégorie", _pt_cats, key="pt_add_cat")
                    _pt_a_types = _pt_categories[_pt_a_cat]
                    _pt_a_type = _pt_a2.selectbox("Type", _pt_a_types, key="pt_add_type")
                    if _pt_a_type == "Autre":
                        _pt_a_type = st.text_input("Préciser le type", key="pt_add_type_libre")
                    _pt_a_com = st.text_area("Commentaire (facultatif)", key="pt_add_com")

                    if st.button("➕ Ajouter le RDV", type="primary", key="pt_add_btn"):
                        if _pt_a_type == "Autre" or not str(_pt_a_type).strip():
                            st.warning("Précise un type de rendez-vous.")
                        else:
                            _pt_sb.table("talent_rdv").insert({
                                "joueuse": _pt_j_nom,
                                "date": _pt_a_date.isoformat(),
                                "categorie": _pt_a_cat,
                                "type": str(_pt_a_type).strip(),
                                "commentaire": _pt_a_com.strip() or None,
                            }).execute()
                            _pt_invalidate()
                            st.success(f"RDV ajouté pour {_pt_j_nom} le {_pt_a_date.strftime('%d/%m/%Y')}.")
                            st.rerun()

                    st.divider()
                    st.markdown("#### Modifier ou supprimer un rendez-vous")
                    if _df_rdv.empty:
                        st.info("Aucun RDV à modifier.")
                    else:
                        def _pt_row_label(r):
                            return (f"{r['date'].strftime('%d/%m/%y')} — {r['joueuse']} — "
                                    f"{r['type'] or r['categorie']}")
                        _pt_options = {_pt_row_label(r): int(r["id"]) for _, r in _df_rdv.iterrows()}
                        _pt_choix = st.selectbox("RDV", list(_pt_options.keys()), key="pt_edit_pick")
                        _pt_rid = _pt_options[_pt_choix]
                        _pt_ligne = _df_rdv[_df_rdv["id"] == _pt_rid].iloc[0]

                        _pt_e1, _pt_e2 = st.columns(2)
                        _pt_new_date = _pt_e1.date_input("Date", value=_pt_ligne["date"].date(),
                                                          format="DD/MM/YYYY", key=f"pt_ed_date_{_pt_rid}")
                        _pt_new_cat = _pt_e2.selectbox(
                            "Catégorie", _pt_cats,
                            index=_pt_cats.index(_pt_ligne["categorie"]) if _pt_ligne["categorie"] in _pt_cats else 0,
                            key=f"pt_ed_cat_{_pt_rid}",
                        )
                        _pt_types = _pt_categories[_pt_new_cat]
                        _pt_new_type = st.selectbox(
                            "Type", _pt_types,
                            index=_pt_types.index(_pt_ligne["type"]) if _pt_ligne["type"] in _pt_types else len(_pt_types) - 1,
                            key=f"pt_ed_type_{_pt_rid}",
                        )
                        if _pt_new_type == "Autre":
                            _pt_new_type = st.text_input("Préciser le type", value=_pt_ligne["type"] or "",
                                                          key=f"pt_ed_typelibre_{_pt_rid}")
                        _pt_new_com = st.text_area("Commentaire",
                                                    value=_pt_ligne["commentaire"] if pd.notna(_pt_ligne["commentaire"]) else "",
                                                    key=f"pt_ed_com_{_pt_rid}")

                        _pt_eb1, _pt_eb2 = st.columns(2)
                        if _pt_eb1.button("💾 Enregistrer", type="primary", key=f"pt_ed_save_{_pt_rid}"):
                            _pt_sb.table("talent_rdv").update({
                                "date": _pt_new_date.isoformat(),
                                "categorie": _pt_new_cat,
                                "type": _pt_new_type or None,
                                "commentaire": _pt_new_com.strip() or None,
                            }).eq("id", _pt_rid).execute()
                            _pt_invalidate()
                            st.success("RDV mis à jour.")
                            st.rerun()
                        if _pt_eb2.button("🗑️ Supprimer", key=f"pt_ed_del_{_pt_rid}"):
                            _pt_sb.table("talent_rdv").delete().eq("id", _pt_rid).execute()
                            _pt_invalidate()
                            st.success("RDV supprimé.")
                            st.rerun()

    # ══════════════════════════════════════════════════════
    # PAGE MÉDICAL
    # ══════════════════════════════════════════════════════
    elif page == "Médical":
        st.header("🏥 Médical")

        _med_sb = get_supabase_client()
        if _med_sb is None:
            st.warning("Connexion Supabase non configurée (SUPABASE_URL / SUPABASE_SERVICE_KEY manquants dans les secrets).")
        else:
            def _med_get_roster():
                return liste_effectif()  # Gestion → 👥 Effectif

            _MED_MOIS_FR = ["Janvier", "Février", "Mars", "Avril", "Mai", "Juin",
                            "Juillet", "Août", "Septembre", "Octobre", "Novembre", "Décembre"]
            _MED_JOURS_FR = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"]

            _med_df = load_visites_medicales()
            _med_kine_df = load_seances_kine()  # séances kiné (trame du classeur de suivi kiné)
            _med_tab_cal, _med_tab_mesures, _med_tab_bilan = st.tabs(["📅 Calendrier", "📏 Mesures", "📊 Bilan"])

            # ── Calendrier ──────────────────────────────────────────────────
            with _med_tab_cal:
                _med_dates = medical_visit_dates(_med_df) | medical_visit_dates(_med_kine_df)
                _med_today = date.today()

                if "_med_cal_year" not in st.session_state:
                    st.session_state["_med_cal_year"] = _med_today.year
                if "_med_cal_month" not in st.session_state:
                    st.session_state["_med_cal_month"] = _med_today.month

                _mnc1, _mnc2, _mnc3, _mnc4 = st.columns([1, 2, 3, 1])
                with _mnc1:
                    if st.button("◀", key="med_cal_prev_month", width="stretch"):
                        _m, _y = st.session_state["_med_cal_month"] - 1, st.session_state["_med_cal_year"]
                        if _m < 1:
                            _m, _y = 12, _y - 1
                        st.session_state["_med_cal_month"], st.session_state["_med_cal_year"] = _m, _y
                        st.rerun()
                with _mnc2:
                    _med_years_avail = sorted({d.year for d in _med_dates} | {_med_today.year, st.session_state["_med_cal_year"]})
                    st.session_state["_med_cal_year"] = st.selectbox(
                        "Année", _med_years_avail,
                        index=_med_years_avail.index(st.session_state["_med_cal_year"]),
                        key="med_cal_year_sel", label_visibility="collapsed",
                    )
                with _mnc3:
                    st.markdown(
                        f"<div style='text-align:center;font-family:Oswald,sans-serif;font-size:18px;"
                        f"font-weight:600;letter-spacing:0.05em;padding-top:6px;color:#FFFFFF'>"
                        f"{_MED_MOIS_FR[st.session_state['_med_cal_month'] - 1]} {st.session_state['_med_cal_year']}</div>",
                        unsafe_allow_html=True
                    )
                with _mnc4:
                    if st.button("▶", key="med_cal_next_month", width="stretch"):
                        _m, _y = st.session_state["_med_cal_month"] + 1, st.session_state["_med_cal_year"]
                        if _m > 12:
                            _m, _y = 1, _y + 1
                        st.session_state["_med_cal_month"], st.session_state["_med_cal_year"] = _m, _y
                        st.rerun()

                _med_year, _med_month = st.session_state["_med_cal_year"], st.session_state["_med_cal_month"]

                _calmod.setfirstweekday(_calmod.MONDAY)
                _med_weeks = _calmod.monthcalendar(_med_year, _med_month)

                _mhcols = st.columns(7)
                for _mhc, _mlbl in zip(_mhcols, _MED_JOURS_FR):
                    _mhc.markdown(
                        f"<div style='text-align:center;font-size:11px;color:#9FB8D8;"
                        f"font-weight:600;text-transform:uppercase'>{_mlbl}</div>",
                        unsafe_allow_html=True
                    )

                for _mweek in _med_weeks:
                    _mwcols = st.columns(7)
                    for _mwc, _mday in zip(_mwcols, _mweek):
                        with _mwc:
                            if _mday == 0:
                                st.write("")
                                continue
                            _md_date = date(_med_year, _med_month, _mday)
                            _has_data = _md_date in _med_dates
                            _is_sel = st.session_state.get("_med_dialog_date") == _md_date
                            if st.button(
                                f"{'🩺 ' if _has_data else ''}{_mday}", key=f"med_day_{_md_date.isoformat()}",
                                type="primary" if _is_sel else "secondary",
                                width="stretch",
                            ):
                                # Pas de st.rerun() explicite : le clic déclenche déjà un rerun
                                # naturel, le bloc dialog ci-dessous relit _med_dialog_date dans
                                # ce même rerun (même raisonnement que pour Présence).
                                st.session_state["_med_dialog_date"] = _md_date
                                st.session_state["_active_dialog_id"] = "medical"

                st.caption("🩺 Jour avec visite(s) médicale(s) ou séance(s) de kiné — clique sur une date pour "
                           "saisir/consulter (professionnel « Kiné » : trame du classeur de suivi kiné).")
                with st.expander("📥 Importer le classeur de suivi kiné (historique des séances)"):
                    render_kine_import(_med_kine_df, user_profile)

                _med_dialog_date = st.session_state.get("_med_dialog_date")
                if _med_dialog_date and st.session_state.get("_active_dialog_id") == "medical":
                    _med_roster = _med_get_roster()
                    _med_date_iso = _med_dialog_date.isoformat()

                    def _medical_fermer():  # fermeture par la croix
                        st.session_state.pop("_med_dialog_date", None)
                        st.session_state.pop("_active_dialog_id", None)

                    @st.dialog(f"Visites médicales du {_med_dialog_date.strftime('%d/%m/%Y')}", on_dismiss=_medical_fermer,
                               width="large")
                    def _medical_dialog():
                        st.markdown("#### Ajouter une visite")
                        _ma1, _ma2 = st.columns(2)
                        _ma_joueuse = _ma1.selectbox("Joueuse", _med_roster, key="med_add_joueuse")
                        _ma_pro = _ma2.selectbox("Professionnel", MEDICAL_PROFESSIONNELS, key="med_add_pro")
                        if _ma_pro == "Kiné":
                            # Séance de kiné / réathlétisation : trame de l'onglet « Saisie Séances »
                            # du classeur de suivi kiné (table seances_kine).
                            import kine_utils as _KU
                            _kines = _KU.KINES + sorted(set(_med_kine_df["kine"].dropna()) - set(_KU.KINES)) \
                                if not _med_kine_df.empty else list(_KU.KINES)
                            _k_prec = (_med_kine_df[_med_kine_df["joueuse"] == _ma_joueuse]
                                       if not _med_kine_df.empty else pd.DataFrame())
                            _k_def = {}
                            if not _k_prec.empty:
                                _kp = _k_prec.iloc[0]
                                _k_def = {k: _kp.get(k) for k in ("type_seance", "zone", "type_blessure", "kine")}
                                st.caption(f"Dernière séance : {_kp['date']:%d/%m/%Y} · {_kp.get('type_seance') or ''} · "
                                           f"{_kp.get('zone') or ''} · lendemain : {_kp.get('disponibilite') or '—'} "
                                           "(zone, blessure et kiné repris par défaut)")
                            _k_champs = _kine_champs(f"med_add_kine_{_ma_joueuse}", _k_def, _kines)
                            if st.button("➕ Ajouter la séance", type="primary", key="med_add_kine_btn"):
                                _k_err = enregistrer_seance_kine({"date": _med_dialog_date, "joueuse": _ma_joueuse,
                                                                  **_k_champs}, user_profile)
                                if _k_err:
                                    st.error(_k_err)
                                else:
                                    st.success(f"Séance de kiné ajoutée pour {_ma_joueuse}.")
                                    st.rerun()
                        else:
                            _ma_soin = _ma1.selectbox("Type de soin", MEDICAL_TYPES_SOIN, key="med_add_soin")
                            if _ma_soin == "Autre":
                                _ma_soin = st.text_input("Préciser le type de soin", key="med_add_soin_libre")
                            _ma_zone = _ma2.selectbox("Partie du corps", MEDICAL_ZONES_CORPS, key="med_add_zone")
                            _ma_arret = st.number_input("Durée de l'arrêt complet (jours, 0 si aucun)",
                                                         min_value=0, value=0, step=1, key="med_add_arret")
                            _ma_com = st.text_area("Commentaire (facultatif)", key="med_add_com")
                            _ma_rdv, _ma_rdv_err = medical_rdv_inputs("med_add")

                            if st.button("➕ Ajouter", type="primary", key="med_add_btn"):
                                if _ma_soin == "Autre" or not str(_ma_soin).strip():
                                    st.warning("Précise un type de soin.")
                                elif _ma_rdv_err:
                                    st.warning(_ma_rdv_err)
                                else:
                                    if insert_visite_medicale(
                                        joueuse=_ma_joueuse, date_iso=_med_date_iso, professionnel=_ma_pro,
                                        type_soin=str(_ma_soin).strip(), partie_corps=_ma_zone,
                                        duree_arret_jours=_ma_arret, commentaire=_ma_com, rdv=_ma_rdv,
                                    ):
                                        st.success(f"Visite ajoutée pour {_ma_joueuse}.")
                                        st.rerun()
                                    else:
                                        st.error(_MED_RDV_ERREUR if _ma_rdv else
                                                 "Échec de l'enregistrement (Supabase indisponible ?).")

                        st.divider()
                        st.markdown("#### Visites déjà enregistrées ce jour")
                        _med_day_visits = medical_visits_for_date(_med_df, _med_dialog_date)
                        if _med_day_visits.empty:
                            st.caption("Aucune visite enregistrée.")
                        else:
                            def _med_row_label(r):
                                _rdv = " — 📌 Rdv complémentaire" if r.get("rdv_complementaire") == True else ""  # == : numpy.bool_ / NaN
                                return f"{r['joueuse']} — {r['professionnel']} — {r['type_soin']}{_rdv}"
                            _med_options = {_med_row_label(r): int(r["id"]) for _, r in _med_day_visits.iterrows()}
                            _med_choix = st.selectbox("Visite", list(_med_options.keys()), key="med_edit_pick")
                            _med_vid = _med_options[_med_choix]
                            _med_ligne = _med_day_visits[_med_day_visits["id"] == _med_vid].iloc[0]

                            _me1, _me2 = st.columns(2)
                            _me_joueuse = _me1.selectbox(
                                "Joueuse", _med_roster,
                                index=_med_roster.index(_med_ligne["joueuse"]) if _med_ligne["joueuse"] in _med_roster else 0,
                                key=f"med_ed_joueuse_{_med_vid}",
                            )
                            _me_pro = _me2.selectbox(
                                "Professionnel", MEDICAL_PROFESSIONNELS,
                                index=MEDICAL_PROFESSIONNELS.index(_med_ligne["professionnel"]) if _med_ligne["professionnel"] in MEDICAL_PROFESSIONNELS else 0,
                                key=f"med_ed_pro_{_med_vid}",
                            )
                            _me_zone = _me1.selectbox(
                                "Partie du corps", MEDICAL_ZONES_CORPS,
                                index=MEDICAL_ZONES_CORPS.index(_med_ligne["partie_corps"]) if _med_ligne["partie_corps"] in MEDICAL_ZONES_CORPS else 0,
                                key=f"med_ed_zone_{_med_vid}",
                            )
                            _me_arret = _me2.number_input(
                                "Durée de l'arrêt (jours)", min_value=0,
                                value=int(_med_ligne["duree_arret_jours"]) if pd.notna(_med_ligne["duree_arret_jours"]) else 0,
                                step=1, key=f"med_ed_arret_{_med_vid}",
                            )
                            _me_soin = st.text_input("Type de soin", value=_med_ligne["type_soin"] or "",
                                                      key=f"med_ed_soin_{_med_vid}")
                            _me_com = st.text_area(
                                "Commentaire",
                                value=_med_ligne["commentaire"] if pd.notna(_med_ligne["commentaire"]) else "",
                                key=f"med_ed_com_{_med_vid}",
                            )
                            _me_rdv, _me_rdv_err = medical_rdv_inputs(f"med_ed_{_med_vid}", _med_ligne)

                            _meb1, _meb2 = st.columns(2)
                            if _meb1.button("💾 Enregistrer", type="primary", key=f"med_ed_save_{_med_vid}", width="stretch"):
                                if _me_rdv_err:
                                    st.warning(_me_rdv_err)
                                elif update_visite_medicale(
                                    _med_vid, joueuse=_me_joueuse, professionnel=_me_pro,
                                    type_soin=(_me_soin or "").strip() or _med_ligne["type_soin"],
                                    partie_corps=_me_zone, duree_arret_jours=int(_me_arret),
                                    commentaire=_me_com.strip() or None, **(_me_rdv or {}),
                                ):
                                    st.success("Visite mise à jour.")
                                    st.rerun()
                                else:
                                    st.error(_MED_RDV_ERREUR if _me_rdv else "Échec de la mise à jour.")
                            if _meb2.button("🗑️ Supprimer", key=f"med_ed_del_{_med_vid}", width="stretch"):
                                if delete_visite_medicale(_med_vid):
                                    st.success("Visite supprimée.")
                                    st.rerun()
                                else:
                                    st.error("Échec de la suppression.")

                        st.divider()
                        st.markdown("#### Séances de kiné ce jour")
                        _k_jour = (_med_kine_df[_med_kine_df["date"].dt.date == _med_dialog_date]
                                   if not _med_kine_df.empty else pd.DataFrame())
                        if _k_jour.empty:
                            st.caption("Aucune séance de kiné enregistrée.")
                        else:
                            import kine_utils as _KU
                            _kines_j = _KU.KINES + sorted(set(_med_kine_df["kine"].dropna()) - set(_KU.KINES))
                            _k_opts = {f"{r['joueuse']} — {r.get('type_seance') or ''} — {r.get('zone') or ''} — "
                                       f"{r.get('kine') or ''}": int(r["id"]) for _, r in _k_jour.iterrows()}
                            _k_choix = st.selectbox("Séance", list(_k_opts), key="med_kine_edit_pick")
                            _k_id = _k_opts[_k_choix]
                            _k_l = _k_jour[_k_jour["id"] == _k_id].iloc[0]
                            _k_ed = _kine_champs(f"med_kine_ed_{_k_id}", _k_l.to_dict(), _kines_j)
                            _kb1, _kb2 = st.columns(2)
                            if _kb1.button("💾 Enregistrer", type="primary", key=f"med_kine_save_{_k_id}", width="stretch"):
                                _k_err = enregistrer_seance_kine({"date": _med_dialog_date, "joueuse": _k_l["joueuse"],
                                                                  **_k_ed}, user_profile, seance_id=_k_id)
                                if _k_err:
                                    st.error(_k_err)
                                else:
                                    st.success("Séance mise à jour.")
                                    st.rerun()
                            if _kb2.button("🗑️ Supprimer", key=f"med_kine_del_{_k_id}", width="stretch"):
                                if supprimer_seance_kine(_k_id):
                                    st.success("Séance supprimée.")
                                    st.rerun()
                                else:
                                    st.error("Échec de la suppression.")

                        st.divider()
                        if st.button("Fermer", key="med_dialog_close"):
                            st.session_state.pop("_med_dialog_date", None)
                            st.session_state.pop("_active_dialog_id", None)
                            st.rerun()

                    _medical_dialog()

            # ── Mesures ──────────────────────────────────────────────────────
            with _med_tab_mesures:
                _med_mes_roster = _med_get_roster()
                if not _med_mes_roster:
                    st.info("Aucune joueuse disponible.")
                else:
                    _med_df_mesures = load_mesures_corporelles()
                    _med_mes_player = st.selectbox("Joueuse", _med_mes_roster, key="med_mesures_player_sel")
                    _med_mes_hist = mesures_for_player(_med_df_mesures, _med_mes_player)

                    st.markdown("#### Ajouter une mesure")
                    _mm1, _mm2, _mm3 = st.columns(3)
                    _mm_date = _mm1.date_input("Date", value=date.today(), format="DD/MM/YYYY", key="med_mes_date")
                    _mm_poids = _mm2.number_input("Poids (kg)", min_value=0.0, value=None, step=0.1, key="med_mes_poids")
                    _mm_grasse = _mm3.number_input("% Masse grasse", min_value=0.0, value=None, step=0.1, key="med_mes_grasse")
                    if st.button("➕ Ajouter", type="primary", key="med_mes_add_btn"):
                        if _mm_poids is None and _mm_grasse is None:
                            st.warning("Renseigne au moins le poids ou le % de masse grasse.")
                        else:
                            if insert_mesure_corporelle(_med_mes_player, _mm_date.isoformat(), _mm_poids, _mm_grasse):
                                st.success(f"Mesure ajoutée pour {_med_mes_player}.")
                                st.rerun()
                            else:
                                st.error("Échec de l'enregistrement (Supabase indisponible ?).")

                    st.divider()
                    if _med_mes_hist.empty:
                        st.info("Aucune mesure enregistrée pour cette joueuse.")
                    else:
                        st.markdown("#### Historique")
                        _mes_display = _med_mes_hist[["date", "poids_kg", "masse_grasse_pct"]].rename(
                            columns={"date": "Date", "poids_kg": "Poids (kg)", "masse_grasse_pct": "% Masse grasse"}
                        )
                        st.dataframe(_mes_display, width="stretch", hide_index=True)

                        _mes_key = tuple(sorted(
                            (r["date"].date().isoformat(), r["poids_kg"], r["masse_grasse_pct"])
                            for _, r in _med_mes_hist.iterrows()
                        ))
                        _mes_png = render_health_curves_png(_mes_key)
                        if _mes_png:
                            st.image(_mes_png)

                        st.divider()
                        st.markdown("#### Modifier ou supprimer une mesure")

                        def _mes_row_label(r):
                            _p = f"{r['poids_kg']:.1f} kg" if pd.notna(r["poids_kg"]) else "—"
                            _g = f"{r['masse_grasse_pct']:.1f} %" if pd.notna(r["masse_grasse_pct"]) else "—"
                            return f"{r['date'].strftime('%d/%m/%y')} — {_p} / {_g}"

                        _mes_options = {_mes_row_label(r): int(r["id"]) for _, r in _med_mes_hist.iterrows()}
                        _mes_choix = st.selectbox("Mesure", list(_mes_options.keys()), key="med_mes_edit_pick")
                        _mes_id = _mes_options[_mes_choix]
                        _mes_ligne = _med_mes_hist[_med_mes_hist["id"] == _mes_id].iloc[0]

                        _me1, _me2, _me3 = st.columns(3)
                        _me_date = _me1.date_input("Date", value=_mes_ligne["date"].date(),
                                                    format="DD/MM/YYYY", key=f"med_mes_ed_date_{_mes_id}")
                        _me_poids = _me2.number_input(
                            "Poids (kg)", min_value=0.0,
                            value=float(_mes_ligne["poids_kg"]) if pd.notna(_mes_ligne["poids_kg"]) else None,
                            step=0.1, key=f"med_mes_ed_poids_{_mes_id}",
                        )
                        _me_grasse = _me3.number_input(
                            "% Masse grasse", min_value=0.0,
                            value=float(_mes_ligne["masse_grasse_pct"]) if pd.notna(_mes_ligne["masse_grasse_pct"]) else None,
                            step=0.1, key=f"med_mes_ed_grasse_{_mes_id}",
                        )

                        _meb1, _meb2 = st.columns(2)
                        if _meb1.button("💾 Enregistrer", type="primary", key=f"med_mes_ed_save_{_mes_id}", width="stretch"):
                            if update_mesure_corporelle(_mes_id, date=_me_date.isoformat(),
                                                         poids_kg=_me_poids, masse_grasse_pct=_me_grasse):
                                st.success("Mesure mise à jour.")
                                st.rerun()
                            else:
                                st.error("Échec de la mise à jour.")
                        if _meb2.button("🗑️ Supprimer", key=f"med_mes_ed_del_{_mes_id}", width="stretch"):
                            if delete_mesure_corporelle(_mes_id):
                                st.success("Mesure supprimée.")
                                st.rerun()
                            else:
                                st.error("Échec de la suppression.")

            # ── Bilan ────────────────────────────────────────────────────────
            with _med_tab_bilan:
                # Visites médicales + séances de kiné cumulées (zones du classeur ramenées à celles
                # du schéma corporel par kine_utils.zone_corps).
                import kine_utils as _KU
                if _med_df.empty and _med_kine_df.empty:
                    st.info("Aucune visite médicale ni séance de kiné enregistrée pour l'instant.")
                else:
                    st.markdown("#### Synthèse équipe")
                    _syn = medical_team_summary(_med_df)
                    _kst = _KU.statut_equipe(_med_kine_df)
                    if not _kst.empty:
                        _kst = _kst.rename(columns={"Total": "Séances kiné", "Dernière séance": "Dernière séance kiné",
                                                    "Disponibilité": "Dispo. lendemain", "Zone": "Zone kiné",
                                                    "7 j": "Kiné 7 j"})[
                            ["Joueuse", "Séances kiné", "Kiné 7 j", "Dernière séance kiné", "Dispo. lendemain", "Zone kiné"]]
                        _syn = _syn.merge(_kst, on="Joueuse", how="outer")
                        for _c in ("Nb visites", "Jours d'arrêt", "Séances kiné", "Kiné 7 j"):
                            if _c in _syn.columns:
                                _syn[_c] = pd.to_numeric(_syn[_c], errors="coerce").fillna(0).astype(int)
                        _o = {"Indisponible": 0, "À réévaluer": 1}
                        _syn["_o"] = _syn["Dispo. lendemain"].map(_o).fillna(2)
                        _syn = _syn.sort_values(["_o", "Séances kiné", "Nb visites"], ascending=[True, False, False]) \
                            .drop(columns="_o").reset_index(drop=True)
                        _syn["Dispo. lendemain"] = _syn["Dispo. lendemain"].fillna("")
                        _syn["Zone kiné"] = _syn["Zone kiné"].fillna("")

                        def _col_dispo(v):
                            _c = _KINE_COUL_DISPO.get(v)
                            return f"color:{_c};font-weight:700;" if _c else ""
                        _sty = _syn.style
                        _sty = (_sty.map if hasattr(_sty, "map") else _sty.applymap)(_col_dispo, subset=["Dispo. lendemain"])
                        st.dataframe(_sty, width="stretch", hide_index=True, column_config={
                            "Dernière séance kiné": st.column_config.DateColumn(format="DD/MM/YYYY")})
                        st.caption("Dispo. lendemain : disponibilité indiquée à la dernière séance de kiné. "
                                   "Kiné 7 j : séances des 7 derniers jours.")
                    else:
                        st.dataframe(_syn, width="stretch", hide_index=True)

                    st.divider()
                    st.markdown("#### Détail par joueuse")
                    _med_roster_bilan = _med_get_roster()
                    _avec = set(_med_df["joueuse"]) if not _med_df.empty else set()
                    _avec |= set(_med_kine_df["joueuse"]) if not _med_kine_df.empty else set()
                    _med_players_with_data = [p for p in _med_roster_bilan if p in _avec]
                    if not _med_players_with_data:
                        st.info("Aucune joueuse de l'effectif n'a de visite ou de séance enregistrée.")
                    else:
                        _med_bilan_player = st.selectbox("Joueuse", _med_players_with_data, key="med_bilan_player_sel")
                        _med_summary = medical_player_summary(_med_df, _med_bilan_player)
                        _dk = (_med_kine_df[_med_kine_df["joueuse"] == _med_bilan_player]
                               if not _med_kine_df.empty else pd.DataFrame())
                        _kres = _KU.resume_joueuse(_dk)

                        _mc1, _mc2, _mc3, _mc4 = st.columns(4)
                        _mc1.metric("Visites médicales", _med_summary["nb_visites"])
                        _mc2.metric("Jours d'arrêt total", _med_summary["jours_arret"])
                        _mc3.metric("Séances kiné", _kres["n"])
                        _mc4.metric("Dispo. lendemain", _kres["dispo"] or "—")

                        # Zones : visites + séances kiné (zone du classeur → zone du schéma)
                        _dk_corps = _dk.assign(_corps=_dk["zone"].map(_KU.zone_corps)) if not _dk.empty else _dk
                        _zones_tot = Counter(_med_summary["zones"])
                        if not _dk.empty:
                            _zones_tot.update(_dk_corps["_corps"].dropna().tolist())

                        # Schéma interactif : clic sur une pastille (ou choix dans la liste) →
                        # détail des visites et séances de kiné de cette zone.
                        _med_fig = medical_body_figure(dict(_zones_tot))
                        if _med_fig is None:
                            st.caption("Aucune zone du corps enregistrée pour cette joueuse.")
                        else:
                            _k_zone = f"med_bilan_zone_{_med_bilan_player}"
                            _ev = st.plotly_chart(_med_fig, width="stretch", on_select="rerun",
                                                  selection_mode="points", key=f"med_body_{_med_bilan_player}",
                                                  config={"displayModeBar": False})
                            try:
                                _pts = _ev.selection.points if _ev else []
                            except Exception:
                                _pts = []
                            _clic = next((p.get("customdata") for p in _pts if p.get("customdata")), None)
                            if isinstance(_clic, (list, tuple)):
                                _clic = _clic[0] if _clic else None
                            _zones_j = sorted(_zones_tot.items(), key=lambda kv: (-kv[1], kv[0]))
                            _zone_opts = [z for z, _ in _zones_j]
                            if _clic in _zone_opts:
                                st.session_state[_k_zone] = _clic
                            if st.session_state.get(_k_zone) not in _zone_opts:
                                st.session_state[_k_zone] = _zone_opts[0]
                            _zone_sel = st.selectbox(
                                "Zone (ou cliquer sur une pastille)", _zone_opts, key=_k_zone,
                                format_func=lambda z: f"{z} · {_zones_tot[z]}")
                            _dfz = (_med_df[(_med_df["joueuse"] == _med_bilan_player) & (_med_df["partie_corps"] == _zone_sel)]
                                    if not _med_df.empty else pd.DataFrame())
                            _dkz = _dk_corps[_dk_corps["_corps"] == _zone_sel] if not _dk.empty else pd.DataFrame()
                            _arr = (int(pd.to_numeric(_dfz["duree_arret_jours"], errors="coerce").fillna(0).sum())
                                    if not _dfz.empty else 0)
                            st.markdown(f"**{_zone_sel}** — {len(_dfz)} visite(s) médicale(s), {len(_dkz)} séance(s) de kiné"
                                        + (f" · {_arr} jour(s) d'arrêt" if _arr else ""))
                            if not _dfz.empty:
                                st.markdown(medical_zone_detail_html(_dfz), unsafe_allow_html=True)
                            if not _dkz.empty:
                                with st.expander(f"Séances de kiné · {_zone_sel} ({len(_dkz)})", expanded=_dfz.empty):
                                    st.markdown("".join(_kine_carte_html(r) for _, r in _dkz.iterrows()),
                                                unsafe_allow_html=True)

                        if not _dk.empty:
                            st.divider()
                            st.markdown("#### Séances de kiné")
                            render_kine_joueuse(_dk, _med_bilan_player)

    # ══════════════════════════════════════════════════════
    # PAGE STAFF PRO
    # ══════════════════════════════════════════════════════
    elif page == "Staff Pro":
        if not _is_staff_pro:
            st.error("⛔ Accès réservé au profil Staff Pro.")
        else:
            st.markdown(
                "<div style='font-family:Oswald,sans-serif;font-size:20px;font-weight:700;"
                "letter-spacing:0.08em;text-transform:uppercase;color:#FFFFFF;margin-bottom:16px;'>"
                "⭐ Espace Staff Pro</div>",
                unsafe_allow_html=True
            )
            st.caption("Application de préparation physique — connectez-vous avec vos identifiants.")
            st.iframe(
                "https://parisfc-prepa.streamlit.app/?embed=true",
                height=900,
            )


# =========================
# MAIN
# =========================
# =========================
# CHARTE GRAPHIQUE DE L'APP — reprise des rapports individuels (v5)
# Fond #0A2453 + plan de Paris en filigrane, bandeaux #061A40 soulignés #1FA8E0,
# cartes translucides arrondies, titres Unbounded, texte Inter.
# =========================
FOND_APP_PATH = os.path.join("assets", "fond_app.jpg")


@functools.lru_cache(maxsize=1)
def _fond_app_uri() -> str:
    try:
        import base64 as _b64fa
        with open(FOND_APP_PATH, "rb") as f:
            return "data:image/jpeg;base64," + _b64fa.b64encode(f.read()).decode()
    except Exception:
        return ""


_CSS_APP = """
@import url('https://fonts.googleapis.com/css2?family=Unbounded:wght@500;700;800&family=Inter:wght@300;400;500;600;700&display=swap');
:root {
    --pfc-page:   #0A2453;
    --pfc-bande:  #061A40;
    --pfc-blue:   #1FA8E0;
    --pfc-blue2:  #9FD8F2;
    --pfc-white:  #FFFFFF;
    --pfc-text:   #E6EEF8;
    --pfc-muted:  #9FB8D8;
    --pfc-border: rgba(255, 255, 255, 0.16);
    --pfc-card:   rgba(16, 46, 100, 0.42);
    --pfc-card2:  rgba(12, 40, 92, 0.55);
}
/* ── Fond général : navy + plan de Paris en filigrane (comme les rapports) ── */
.stApp {
    background: linear-gradient(rgba(10,36,83,0.86), rgba(10,36,83,0.93)), url("__FOND__") center / cover fixed, var(--pfc-page) !important;
    font-family: 'Inter', sans-serif;
    color: var(--pfc-text);
}
[data-testid="stHeader"] { background: transparent !important; }
.main .block-container { background: transparent !important; padding: 1.5rem 2.5rem 3rem 2.5rem !important; max-width: 1440px; }
/* ── Sidebar = bandeau des rapports ── */
[data-testid="stSidebar"] { background: var(--pfc-bande) !important; border-right: 2px solid var(--pfc-blue) !important; }
[data-testid="stSidebar"] * { color: var(--pfc-text) !important; }
[data-testid="stSidebar"] h1, [data-testid="stSidebar"] h2, [data-testid="stSidebar"] h3 {
    font-family: 'Unbounded', sans-serif !important; font-weight: 700 !important; color: var(--pfc-white) !important;
}
/* ── Boutons = pastilles ── */
.stButton > button, .stDownloadButton > button, .stFormSubmitButton > button {
    background: var(--pfc-blue) !important; color: var(--pfc-bande) !important; border: none !important;
    border-radius: 999px !important; font-family: 'Inter', sans-serif !important; font-weight: 700 !important;
    font-size: 13px !important; letter-spacing: 0.04em !important; padding: 8px 20px !important; transition: all 0.18s ease !important;
}
.stButton > button:hover, .stDownloadButton > button:hover, .stFormSubmitButton > button:hover {
    background: #4CC0EE !important; transform: translateY(-1px) !important; box-shadow: 0 4px 16px rgba(31,168,224,0.35) !important;
}
.stButton > button[kind="secondary"], .stButton > button[kind="tertiary"] {
    background: transparent !important; color: var(--pfc-blue2) !important; border: 1.5px solid var(--pfc-blue) !important;
}
/* ── Onglets ── */
.stTabs [data-baseweb="tab-list"] { background: transparent !important; border-bottom: 1px solid var(--pfc-border) !important; gap: 0 !important; }
.stTabs [data-baseweb="tab"] {
    background: transparent !important; color: var(--pfc-muted) !important; font-family: 'Inter', sans-serif !important;
    font-weight: 700 !important; font-size: 12.5px !important; letter-spacing: 0.12em !important; text-transform: uppercase !important;
    padding: 10px 20px !important; border-bottom: 3px solid transparent !important;
}
.stTabs [data-baseweb="tab"]:hover { color: var(--pfc-blue) !important; }
.stTabs [aria-selected="true"] { color: var(--pfc-white) !important; border-bottom: 3px solid var(--pfc-blue) !important; }
.stTabs [data-baseweb="tab-panel"] { background: transparent !important; padding-top: 1.6rem !important; }
/* ── Métriques = cartes des rapports ── */
[data-testid="stMetric"] {
    background: var(--pfc-card) !important; border: 1px solid var(--pfc-border) !important;
    border-top: 3px solid var(--pfc-blue) !important; border-radius: 12px !important; padding: 14px 18px !important;
}
[data-testid="stMetric"] label, [data-testid="stMetricLabel"] {
    color: var(--pfc-blue) !important; font-family: 'Inter', sans-serif !important; font-size: 10.5px !important;
    font-weight: 700 !important; letter-spacing: 0.14em !important; text-transform: uppercase !important;
}
[data-testid="stMetric"] [data-testid="stMetricValue"] {
    color: var(--pfc-white) !important; font-family: 'Unbounded', sans-serif !important; font-size: 24px !important; font-weight: 700 !important;
}
/* ── Champs de saisie ── */
.stSelectbox > div > div, .stMultiSelect > div > div, .stTextInput > div > div > input,
.stDateInput > div > div > input, .stNumberInput input, .stTextArea textarea {
    background: rgba(6, 26, 64, 0.75) !important; color: var(--pfc-white) !important;
    border: 1px solid var(--pfc-border) !important; border-radius: 8px !important;
}
.stSelectbox svg, .stMultiSelect svg { fill: var(--pfc-blue) !important; }
/* ── Tableaux, expanders, conteneurs à bordure ── */
.stDataFrame, [data-testid="stDataFrame"] { border: 1px solid var(--pfc-border) !important; border-radius: 12px !important; overflow: hidden !important; }
[data-testid="stExpander"] details, .streamlit-expanderHeader {
    background: var(--pfc-card) !important; border: 1px solid var(--pfc-border) !important; border-radius: 12px !important;
}
[data-testid="stExpander"] summary p, .streamlit-expanderHeader p {
    font-family: 'Inter', sans-serif !important; font-weight: 700 !important; letter-spacing: 0.06em !important; color: var(--pfc-text) !important;
}
[data-testid="stVerticalBlockBorderWrapper"] { border-color: var(--pfc-border) !important; border-radius: 12px !important; }
/* ── Titres : noms en Unbounded, sections en capitales bleu ciel (comme « STATISTIQUES ») ── */
h1, h2 { font-family: 'Unbounded', sans-serif !important; font-weight: 800 !important; color: var(--pfc-white) !important; letter-spacing: 0.01em !important; }
h1 { font-size: 1.9rem !important; }
h2 { font-size: 1.45rem !important; border-bottom: 2px solid var(--pfc-blue); padding-bottom: 8px; }
h3 { font-family: 'Inter', sans-serif !important; font-size: 1.05rem !important; font-weight: 700 !important;
     letter-spacing: 0.16em !important; text-transform: uppercase !important; color: var(--pfc-blue) !important; }
h4, h5 { font-family: 'Inter', sans-serif !important; font-weight: 700 !important; color: var(--pfc-white) !important; }
/* ── Alertes ── */
.stAlert, [data-testid="stAlert"] { background: var(--pfc-card2) !important; border-radius: 12px !important; border-left: 3px solid var(--pfc-blue) !important; color: var(--pfc-text) !important; }
hr { border-color: var(--pfc-border) !important; margin: 1rem 0 !important; }
::-webkit-scrollbar { width: 6px; height: 6px; }
::-webkit-scrollbar-track { background: var(--pfc-bande); }
::-webkit-scrollbar-thumb { background: rgba(31,168,224,0.6); border-radius: 3px; }
::-webkit-scrollbar-thumb:hover { background: var(--pfc-blue); }
.stCaption, [data-testid="stCaptionContainer"] { color: var(--pfc-muted) !important; font-size: 12px !important; }
/* ── Accueil : boutons en cercle autour du logo (cf. _render_accueil) ── */
.pfc-accueil-tete { margin: 0.2rem 0 0.4rem 0; text-align: center; }
.pfc-accueil-salut { font-family: 'Inter', sans-serif; font-size: 12px; font-weight: 700; letter-spacing: 0.18em;
                     text-transform: uppercase; color: var(--pfc-blue); }
.pfc-accueil-titre { font-family: 'Unbounded', sans-serif; font-size: 1.6rem; font-weight: 800; color: var(--pfc-white);
                     margin-top: 6px; line-height: 1.15; }
.st-key-pfc_cercle { position: relative; width: min(860px, 100%, calc(100vh - 190px)); aspect-ratio: 1 / 1;
                     margin: 0 auto; gap: 0 !important; container-type: inline-size; }
.st-key-pfc_cercle .stElementContainer:has(.pfc-centre) { position: absolute !important; inset: 0; margin: 0 !important; pointer-events: none; }
.pfc-centre { position: absolute; inset: 0; }
.pfc-orbite { position: absolute; inset: 11%; border-radius: 50%; border: 1px dashed rgba(31,168,224,0.35); }
.pfc-orbite::before { content: ""; position: absolute; inset: 22%; border-radius: 50%;
    background: radial-gradient(circle, rgba(31,168,224,0.22) 0%, rgba(31,168,224,0.06) 55%, transparent 72%); }
.pfc-centre-logo { position: absolute; left: 50%; top: 50%; transform: translate(-50%, -50%); width: 34%; aspect-ratio: 1 / 1;
    border-radius: 50%; display: flex; align-items: center; justify-content: center;
    background: radial-gradient(circle at 35% 30%, rgba(31,168,224,0.28), rgba(6,26,64,0.92) 70%);
    border: 2px solid rgba(31,168,224,0.65); box-shadow: 0 0 0 10px rgba(31,168,224,0.07), 0 0 48px rgba(31,168,224,0.35); }
.pfc-centre-logo img { width: 68%; height: 68%; object-fit: contain; }
[class*="st-key-pfc_tuile_"] { position: absolute !important; width: 17.2cqw !important; transform: translate(-50%, -50%); z-index: 1; }
[class*="st-key-pfc_tuile_"]:hover { z-index: 20; }
[class*="st-key-pfc_tuile_"] .stElementContainer:has(.stButton) { position: absolute !important; inset: 0; z-index: 2; margin: 0 !important; }
[class*="st-key-pfc_tuile_"] .stButton, [class*="st-key-pfc_tuile_"] .stButton > button {
    width: 100% !important; height: 100% !important; min-height: 0 !important; }
[class*="st-key-pfc_tuile_"] .stButton > button { opacity: 0 !important; cursor: pointer !important; }
.pfc-tuile { position: relative; width: 100%; height: 15.6cqw; border-radius: 20px; display: flex; flex-direction: column;
    align-items: center; justify-content: center; gap: 1.1cqw;
    background: linear-gradient(150deg, rgba(31,168,224,0.18) 0%, rgba(12,40,92,0.7) 50%, rgba(6,26,64,0.9) 100%);
    border: 1px solid var(--pfc-border); box-shadow: 0 6px 20px rgba(0,0,0,0.28);
    transition: transform .18s ease, border-color .18s ease, box-shadow .18s ease; }
.pfc-tuile-icone { width: 6.7cqw; height: 6.7cqw; border-radius: 15px; display: flex; align-items: center; justify-content: center;
    background: rgba(31,168,224,0.16); border: 1px solid rgba(31,168,224,0.35); color: var(--pfc-blue);
    transition: background .18s ease, color .18s ease; }
.pfc-tuile-icone svg { width: 3.7cqw; height: 3.7cqw; }
.pfc-tuile-titre { font-family: 'Unbounded', sans-serif; font-size: clamp(10px, 1.63cqw, 14px); font-weight: 700; color: var(--pfc-white);
                   letter-spacing: 0.01em; text-align: center; }
.pfc-bulle { position: absolute; left: 50%; bottom: calc(100% + 12px); transform: translate(-50%, 6px); width: max-content;
    max-width: 220px; padding: 9px 13px; border-radius: 10px; background: var(--pfc-bande); border: 1px solid rgba(31,168,224,0.6);
    box-shadow: 0 10px 28px rgba(0,0,0,0.4); font-family: 'Inter', sans-serif; font-size: 12.5px; line-height: 1.4;
    color: var(--pfc-text); text-align: center; opacity: 0; visibility: hidden; pointer-events: none;
    transition: opacity .16s ease, transform .16s ease; }
.pfc-bulle::after { content: ""; position: absolute; left: 50%; top: 100%; transform: translateX(-50%);
    border: 7px solid transparent; border-top-color: rgba(31,168,224,0.6); }
.pfc-bulle b { color: var(--pfc-blue); font-weight: 700; }
.pfc-bulle-bas { bottom: auto; top: calc(100% + 12px); transform: translate(-50%, -6px); }
.pfc-bulle-bas::after { top: auto; bottom: 100%; border-top-color: transparent; border-bottom-color: rgba(31,168,224,0.6); }
[class*="st-key-pfc_tuile_"]:hover .pfc-bulle { opacity: 1; visibility: visible; transform: translate(-50%, 0); }
[class*="st-key-pfc_tuile_"]:hover .pfc-tuile:not(.pfc-tuile-off) { transform: translateY(-4px) scale(1.04);
    border-color: rgba(31,168,224,0.8); box-shadow: 0 12px 30px rgba(31,168,224,0.28); }
[class*="st-key-pfc_tuile_"]:hover .pfc-tuile:not(.pfc-tuile-off) .pfc-tuile-icone { background: var(--pfc-blue); color: var(--pfc-bande); }
.pfc-tuile-off { background: rgba(12,40,92,0.35); border-color: rgba(255,255,255,0.08); box-shadow: none; }
.pfc-tuile-off .pfc-tuile-icone, .pfc-tuile-off .pfc-tuile-titre { opacity: 0.45; filter: grayscale(0.6); }
@media (max-width: 900px) {
    .st-key-pfc_cercle { aspect-ratio: auto; display: grid !important; grid-template-columns: repeat(3, 1fr); gap: 12px !important;
                         justify-items: center; align-items: start; grid-auto-rows: min-content; padding-top: 150px; }
    .st-key-pfc_cercle .stElementContainer:has(.pfc-centre) { inset: 0 0 auto 0; height: 140px; }
    .pfc-orbite { display: none; }
    .pfc-centre-logo { top: 70px; width: 120px; }
    [class*="st-key-pfc_tuile_"] { position: relative !important; transform: none; width: 100% !important; max-width: 116px;
                                    height: 104px; margin-bottom: 12px; }
    .pfc-tuile { width: 100%; height: 104px !important; gap: 8px; }
    .pfc-tuile-icone { width: 42px; height: 42px; border-radius: 12px; }
    .pfc-tuile-icone svg { width: 23px; height: 23px; }
    .pfc-tuile-titre { font-size: 11.5px; }
    .pfc-accueil-titre { font-size: 1.3rem; }
}
/* ── Bouton « ← Accueil » en haut de chaque rubrique ── */
.st-key-pfc_retour .stButton > button { border-radius: 999px !important; padding: 4px 16px !important; min-height: 0 !important;
    background: transparent !important; border: 1px solid rgba(31,168,224,0.55) !important; color: var(--pfc-blue) !important;
    font-family: 'Inter', sans-serif !important; font-size: 12px !important; font-weight: 700 !important;
    letter-spacing: 0.12em !important; text-transform: uppercase !important; }
.st-key-pfc_retour .stButton > button:hover { background: var(--pfc-blue) !important; color: var(--pfc-bande) !important; }
.st-key-pfc_retour .stButton > button p { color: inherit !important; }
"""


def main():
    st.set_page_config(page_title="Paris FC - Centre de Formation Féminin", layout="wide")

    # Hors accueil, le menu circulaire est masqué dès le début du rerun : sans cela ses
    # tuiles (périmées, sans leur positionnement) restent empilées à gauche le temps
    # que la rubrique se charge. Cette balise <style> est le 1er élément de la page,
    # donc remplacée immédiatement au rerun.
    _css_hors_accueil = ""
    if st.session_state.get("pfc_rubrique") is not None:
        # Streamlit réutilise le bloc du cercle pour le 1er conteneur de la rubrique (bouton
        # « ← Accueil ») : les tuiles périmées y restent, d'où le ciblage des tuiles elles-mêmes.
        _css_hors_accueil = (".st-key-pfc_cercle, [class*='st-key-pfc_tuile_'], .stElementContainer:has(.pfc-centre), "
                             ".stElementContainer:has(.pfc-accueil-tete) { display: none !important; }")
    st.markdown(
        "<style>" + _CSS_APP.replace("__FOND__", _fond_app_uri()) + _css_hors_accueil + "</style>",
        unsafe_allow_html=True,
    )

    # Bandeau masqué sur l'accueil (le logo est déjà au centre du menu circulaire)
    if not (st.session_state.get("authenticated") and st.session_state.get("pfc_rubrique") is None):
        st.markdown(
            "<div style='background:#061A40;border-bottom:2px solid #1FA8E0;border-radius:12px;padding:0.8rem 2rem;margin:-0.5rem 0 1.5rem 0;display:flex;align-items:center;justify-content:center;gap:1.5rem;position:relative;overflow:hidden;'>"
            "<img src='https://i.postimg.cc/J4vyzjXG/Logo-Paris-FC.png' alt='Paris FC' style='width:52px;height:52px;object-fit:contain;flex-shrink:0;position:relative;z-index:1;'>"
            "<div style='position:relative;z-index:1;text-align:center;'>"
            "<div style='font-family:Unbounded,sans-serif;font-size:21px;font-weight:800;letter-spacing:0.02em;line-height:1;color:#FFFFFF;'>Centre de Formation F&eacute;minin</div>"
            "<div style='font-family:Inter,sans-serif;font-size:11px;font-weight:700;letter-spacing:0.18em;color:#1FA8E0;margin-top:6px;text-transform:uppercase;'>Analyse &amp; Suivi des Joueuses</div>"
            "</div></div>",
            unsafe_allow_html=True,
        )

    permissions = load_permissions()
    if not permissions:
        st.error("Impossible de charger les permissions. Vérifie le fichier de permissions sur Drive.")
        st.stop()

    if "authenticated" not in st.session_state:
        st.session_state.authenticated = False
    if "user_profile" not in st.session_state:
        st.session_state.user_profile = None

    if not st.session_state.authenticated:
        with st.form("login_form"):
            username = st.text_input("Nom d'utilisateur (profil)")
            password = st.text_input("Mot de passe", type="password")
            submitted = st.form_submit_button("Valider")
            if submitted:
                _pwd_attendu = permissions.get(username, {}).get("password", "") if username else ""
                if _pwd_attendu and _pwd_attendu.lower() != "nan" and password \
                        and hmac.compare_digest(password.encode("utf-8"), _pwd_attendu.encode("utf-8")):
                    st.session_state.authenticated = True
                    st.session_state.user_profile = username
                    st.rerun()
                else:
                    st.error("Nom d'utilisateur ou mot de passe incorrect")
        st.stop()

    # ── Sync Drive ────────────────────────────────────────────────────────
    # Si données locales disponibles → afficher l'app immédiatement.
    # La sync se fait en arrière-plan dans un thread séparé.
    # Seule la toute première installation (dossier vide) reste bloquante.
    if "gps_drive_found" not in st.session_state:
        st.session_state["gps_drive_found"] = 0
    if "gps_drive_downloaded" not in st.session_state:
        st.session_state["gps_drive_downloaded"] = 0

    _has_local_data = (
        os.path.exists(DATA_FOLDER)
        and any(
            f.endswith(".csv") or f.endswith(".xlsx")
            for f in os.listdir(DATA_FOLDER)
            if not f.startswith(".")
        )
    )

    if not st.session_state.get("_sync_done"):
        if _has_local_data:
            # Données locales présentes → sync en arrière-plan (non bloquante)
            if not st.session_state.get("_sync_thread_started"):
                _coord = _sync_coordinateur()
                _force = st.session_state.pop("_sync_force", False)   # bouton « Mettre à jour la base »
                with _coord["lock"]:
                    _now = time.time()
                    if _coord["en_cours"]:
                        _lancer = False      # une sync tourne déjà (autre session) : attendre son signal
                    elif not _force and _now - _coord["fin"] < SYNC_INTERVALLE_MIN_S:
                        _lancer = None       # sync récente : données déjà à jour
                    else:
                        _lancer = True
                        _coord["en_cours"], _coord["debut"] = True, _now
                if _lancer is None:
                    st.session_state["_sync_done"] = True
                else:
                    if _lancer:
                        def _bg_sync():
                            # ⚠️ Ce thread n'a PAS de ScriptRunContext — écrire dans
                            # st.session_state depuis ici est non fiable. Fin de sync signalée
                            # par fichier, lu par le thread principal de chaque session.
                            # Le cache global est vidé UNE fois, à la fin de _run_initial_sync.
                            try:
                                _run_initial_sync()
                            except Exception:
                                logging.exception("Sync Drive en arrière-plan échouée")
                            finally:
                                try:
                                    _write_bytes_atomic(SYNC_SIGNAL_PATH, str(time.time()).encode())
                                except Exception:
                                    logging.exception("Écriture du signal de sync échouée")
                                with _coord["lock"]:
                                    _coord["en_cours"], _coord["fin"] = False, time.time()
                        _t = threading.Thread(target=_bg_sync, daemon=True, name="pfc_bg_sync")
                        _t.start()
                    st.session_state["_sync_thread_started"] = True
                    st.session_state["_sync_pending"] = True
                    # Seul un signal POSTÉRIEUR au début de cette sync compte (avant : le signal
                    # laissé par une sync précédente vidait le cache de tous dès la connexion).
                    st.session_state["_sync_t0"] = _coord["debut"]
        else:
            # Première installation : sync bloquante nécessaire
            with st.spinner("⏳ Première synchronisation Drive…"):
                _run_initial_sync()
                st.cache_data.clear()

    # ── Détection de fin de sync (thread principal — contexte fiable) ──────
    # Le thread _bg_sync ne peut pas écrire dans st.session_state de façon
    # fiable. On lit ici le fichier-signal qu'il dépose en fin de sync, et
    # c'est CE thread (avec le bon ScriptRunContext) qui fait le nettoyage —
    # sans bloquer l'affichage : si le signal est nouveau, on nettoie puis on
    # continue normalement (le collect_data() qui suit récupère déjà les
    # données fraîches dans cette même exécution, pas besoin de rerun/sleep).
    if st.session_state.get("_sync_pending"):
        _signal_ts = None
        if os.path.exists(SYNC_SIGNAL_PATH):
            try:
                with open(SYNC_SIGNAL_PATH, "r") as _f:
                    _signal_ts = float(_f.read().strip())
            except Exception:
                _signal_ts = None

        if _signal_ts is not None and _signal_ts > st.session_state.get("_sync_t0", 0.0):
            # Sync terminée (cache global déjà vidé par la sync) → caches de session seulement
            st.session_state["_sync_pending"] = False
            st.session_state["_sync_thread_started"] = False
            st.session_state["_sync_done"] = True
            st.session_state.pop("_tactical_files_cache", None)
        else:
            st.sidebar.caption("🔄 Mise à jour Drive en cours…")

    # Haut de la sidebar réservé avant le chargement des données (rempli par script_streamlit)
    _sb_haut = st.sidebar.container()

    with st.spinner("Chargement des données…"):
        pfc_kpi, edf_kpi, gps_raw_df, gps_week_df, gps_match_df, name_report_df = collect_data()
    # Noms des joueuses ramenés au nom officiel de l'Effectif (canon_joueuse)
    pfc_kpi = canon_df(pfc_kpi.copy() if isinstance(pfc_kpi, pd.DataFrame) else pfc_kpi, "Player")
    gps_raw_df, gps_week_df, gps_match_df = (
        canon_df(d.copy() if isinstance(d, pd.DataFrame) else d, "Player") for d in (gps_raw_df, gps_week_df, gps_match_df))
    st.session_state["name_report_df"] = name_report_df
    st.session_state["gps_raw_df"] = gps_raw_df
    st.session_state["gps_weekly_df"] = gps_week_df
    st.session_state["gps_match_df"] = gps_match_df

    script_streamlit(pfc_kpi, edf_kpi, permissions, st.session_state.user_profile, sidebar=_sb_haut)


if __name__ == "__main__":
    main()
