"""
sauvegarde_utils.py

Sauvegarde des fichiers du serveur (data/) dans Supabase Storage, bucket privé « sauvegardes ».
Lancée chaque nuit par maj_quotidienne.py, après la sync Drive.

Ce qui est sauvegardé (SELECTION) :
  - les fichiers qui n'existent que sur le serveur : JSON de data/ (Effectif, fiches, scores
    des matchs Bepro, sources analyste / Bepro, corrections Bepro, templates…), Recrutement ;
  - les données de match : CSV tactiques (data/, data/tactical), exports Bepro (data/bepro),
    GPS match (data/gps_match), classeurs Excel de data/.
Exclus : caches (_cache_*, .parquet, états de sync), GPS d'entraînement et photos (sur le Drive,
volumineux) et le classeur des permissions (mots de passe en clair).

Stockage « par contenu » : chaque fichier est enregistré sous fichiers/<sha256> (aucun problème
d'accents ou d'espaces dans les noms, un fichier identique n'est envoyé qu'une fois, les
anciennes versions restent). Le manifeste du jour manifestes/AAAA-MM-JJ.json (+ dernier.json)
associe chaque chemin à son empreinte : restaurer(…, date) reconstitue data/ tel qu'il était.

Sans dépendance Streamlit (tests : tests/test_sauvegarde_utils.py).
"""

from __future__ import annotations

import fnmatch
import hashlib
import json
import os
from datetime import date
from typing import Callable, Dict, Optional

BUCKET = "sauvegardes"

# (dossier relatif à la racine data/, motifs, récursif)
SELECTION = [
    ("", ["*.json", "*.csv", "*.xlsx", "*.xls"], False),
    ("tactical", ["*.csv"], False),
    ("bepro", ["*"], False),
    ("gps_match", ["*.csv"], True),
    ("recrutement", ["*"], True),
]
EXCLUS = ["_*", "*.parquet", "*sync_state*", "Classeurs permissions*", "*.tmp", ".*"]


def _exclu(nom: str) -> bool:
    return any(fnmatch.fnmatch(nom, m) for m in EXCLUS)


def lister_fichiers(racine: str = "data") -> Dict[str, str]:
    """{chemin relatif à racine (séparateur /): chemin absolu} des fichiers à sauvegarder."""
    out: Dict[str, str] = {}
    for sous, motifs, recursif in SELECTION:
        base = os.path.join(racine, sous) if sous else racine
        if not os.path.isdir(base):
            continue
        if recursif:
            parcours = os.walk(base)
        else:
            parcours = [(base, [], os.listdir(base))]
        for dossier, _, fichiers in parcours:
            for f in fichiers:
                chemin = os.path.join(dossier, f)
                if not os.path.isfile(chemin) or _exclu(f):
                    continue
                if any(fnmatch.fnmatch(f, m) for m in motifs):
                    rel = os.path.relpath(chemin, racine).replace(os.sep, "/")
                    out[rel] = chemin
    return out


def empreinte(chemin: str) -> str:
    h = hashlib.sha256()
    with open(chemin, "rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def _assurer_bucket(sb) -> None:
    try:
        sb.storage.get_bucket(BUCKET)
    except Exception:
        sb.storage.create_bucket(BUCKET, options={"public": False})


def _lire_json(store, cle: str) -> Optional[dict]:
    try:
        return json.loads(store.download(cle))
    except Exception:
        return None


def _envoyer(store, cle: str, contenu: bytes, type_mime: str = "application/octet-stream") -> None:
    store.upload(cle, contenu, {"content-type": type_mime, "upsert": "true"})


def sauvegarder(sb, racine: str = "data", jour: Optional[date] = None,
                log: Callable[[str], None] = print) -> dict:
    """Envoie les fichiers nouveaux ou modifiés et écrit le manifeste du jour.
    Retourne {"fichiers", "envoyes", "octets_envoyes", "octets_total"}."""
    _assurer_bucket(sb)
    store = sb.storage.from_(BUCKET)
    jour = jour or date.today()
    precedent = _lire_json(store, "manifestes/dernier.json") or {}
    deja = {v["sha256"] for v in (precedent.get("fichiers") or {}).values()}

    manifeste, envoyes, octets_env, octets_tot = {}, 0, 0, 0
    for rel, chemin in sorted(lister_fichiers(racine).items()):
        sha = empreinte(chemin)
        taille = os.path.getsize(chemin)
        octets_tot += taille
        if sha not in deja:
            with open(chemin, "rb") as f:
                _envoyer(store, f"fichiers/{sha}", f.read())
            deja.add(sha)
            envoyes += 1
            octets_env += taille
        manifeste[rel] = {"sha256": sha, "taille": taille,
                          "modifie": os.path.getmtime(chemin)}

    doc = json.dumps({"date": jour.isoformat(), "fichiers": manifeste},
                     ensure_ascii=False, indent=1).encode("utf-8")
    _envoyer(store, f"manifestes/{jour.isoformat()}.json", doc, "application/json")
    _envoyer(store, "manifestes/dernier.json", doc, "application/json")
    res = {"fichiers": len(manifeste), "envoyes": envoyes,
           "octets_envoyes": octets_env, "octets_total": octets_tot}
    log(f"Sauvegarde Supabase : {res['fichiers']} fichiers ({octets_tot / 1e6:.1f} Mo), "
        f"{envoyes} envoyés ({octets_env / 1e6:.1f} Mo).")
    return res


def restaurer(sb, destination: str, jour: Optional[str] = None,
              seulement: Optional[Callable[[str], bool]] = None) -> int:
    """Reconstitue dans `destination` les fichiers du manifeste du jour (AAAA-MM-JJ, défaut :
    le dernier). `seulement(chemin)` filtre les fichiers à restaurer. Retourne leur nombre.
    À lancer de préférence vers un dossier vide, puis recopier ce qui est utile dans data/."""
    store = sb.storage.from_(BUCKET)
    man = _lire_json(store, f"manifestes/{jour}.json" if jour else "manifestes/dernier.json")
    if not man:
        raise FileNotFoundError(f"Aucun manifeste pour {jour or 'la dernière sauvegarde'}")
    n = 0
    for rel, info in man["fichiers"].items():
        if seulement and not seulement(rel):
            continue
        cible = os.path.join(destination, *rel.split("/"))
        if os.path.commonpath([os.path.abspath(cible), os.path.abspath(destination)]) != os.path.abspath(destination):
            continue  # chemin hors du dossier de destination
        os.makedirs(os.path.dirname(cible), exist_ok=True)
        with open(cible, "wb") as f:
            f.write(store.download(f"fichiers/{info['sha256']}"))
        n += 1
    return n
