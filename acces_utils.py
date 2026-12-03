"""
acces_utils.py

Profils d'accès gérés dans l'app (table Supabase `profils_acces`, cf.
sql/2026-12-03_profils_acces.sql) au lieu du fichier Excel « Classeurs permissions
streamlit.xlsx » du Drive. Mots de passe hachés (PBKDF2-SHA256, sel aléatoire), jamais
stockés en clair. Les profils du fichier Drive se reprennent une fois (`lignes_depuis_excel`) :
leurs mots de passe actuels restent valables.

Structure renvoyée à l'app (même forme que l'ancien load_permissions) :
{profil: {"password_hash", "permissions", "player", "role", "doit_changer_mdp"}}.

Sans dépendance Streamlit (tests : tests/test_acces_utils.py).
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import string
from typing import Optional

ROLES = ["Admin", "Staff", "Joueuse"]
# Droits complémentaires (colonne « Permissions ») ; « all » = administrateur (rôle Admin)
DROITS = {
    "update_data": "Mise à jour des données (bouton « Mettre à jour la base »)",
    "medical": "Médical : médecin (dossier complet, saisie)",
    "kine": "Médical : kiné (séances, dossier en lecture)",
}
ITERATIONS = 200_000
MDP_MIN = 8


def hacher(mdp: str, sel: Optional[str] = None, iterations: int = ITERATIONS) -> str:
    """« pbkdf2_sha256$200000$<sel hex>$<hachage hex> »."""
    sel = sel or secrets.token_hex(16)
    h = hashlib.pbkdf2_hmac("sha256", mdp.encode("utf-8"), bytes.fromhex(sel), iterations).hex()
    return f"pbkdf2_sha256${iterations}${sel}${h}"


def verifier(mdp: str, empreinte: str) -> bool:
    try:
        algo, it, sel, h = str(empreinte).split("$")
        if algo != "pbkdf2_sha256" or not mdp:
            return False
        calc = hashlib.pbkdf2_hmac("sha256", mdp.encode("utf-8"), bytes.fromhex(sel), int(it)).hex()
        return hmac.compare_digest(calc, h)
    except (ValueError, TypeError):
        return False


def generer_mot_de_passe(n: int = 12) -> str:
    """Mot de passe aléatoire lisible (sans caractères ambigus 0/O, 1/l/I)."""
    alpha = "".join(c for c in string.ascii_letters + string.digits if c not in "0O1lI")
    return "".join(secrets.choice(alpha) for _ in range(n))


def erreur_mot_de_passe(mdp: str, confirmation: Optional[str] = None) -> str:
    """Message d'erreur, ou "" si le mot de passe convient."""
    if not mdp or len(mdp) < MDP_MIN:
        return f"Le mot de passe doit faire au moins {MDP_MIN} caractères."
    if confirmation is not None and mdp != confirmation:
        return "Les deux mots de passe ne correspondent pas."
    return ""


def normaliser_droits(role: str, droits) -> list:
    """« all » ⇔ rôle Admin ; doublons retirés ; droits connus d'abord (ordre de DROITS), les
    autres conservés à la suite (droits propres à l'ancien fichier)."""
    d = []
    for x in droits or []:
        x = str(x or "").strip()
        if x and x != "all" and x not in d:
            d.append(x)
    out = [x for x in DROITS if x in d] + [x for x in d if x not in DROITS]
    return (["all"] + out) if role == "Admin" else out


def role_depuis(role: Optional[str], droits: list, joueuse: Optional[str]) -> str:
    if role in ROLES:
        return role
    if "all" in (droits or []):
        return "Admin"
    return "Joueuse" if joueuse else "Staff"


def permissions_depuis_lignes(lignes: list) -> dict:
    """Lignes de profils_acces → structure des permissions de l'app (profils actifs seulement)."""
    out = {}
    for r in lignes or []:
        if not r.get("actif", True):
            continue
        p = str(r.get("profil") or "").strip()
        if not p or not r.get("mdp_hash"):
            continue
        droits = list(r.get("permissions") or [])
        role = role_depuis(r.get("role"), droits, r.get("joueuse"))
        out[p] = {"password_hash": r["mdp_hash"], "permissions": normaliser_droits(role, droits),
                  "player": r.get("joueuse") or None, "role": role,
                  "doit_changer_mdp": bool(r.get("doit_changer_mdp"))}
    return out


def lignes_depuis_excel(permissions_excel: dict, maj_par: str = "") -> list:
    """Profils du fichier Drive (structure de l'ancien load_permissions, mots de passe en clair)
    → lignes à insérer dans profils_acces, mots de passe hachés. Profils sans mot de passe
    ignorés (ils ne pouvaient pas se connecter)."""
    rows = []
    for p, d in (permissions_excel or {}).items():
        mdp = str(d.get("password") or "").strip()
        if not p or not mdp or mdp.lower() == "nan":
            continue
        droits = list(d.get("permissions") or [])
        role = role_depuis(d.get("role"), droits, d.get("player"))
        rows.append({"profil": p, "mdp_hash": hacher(mdp), "role": role,
                     "permissions": normaliser_droits(role, droits),
                     "joueuse": d.get("player") or None, "actif": True, "doit_changer_mdp": False,
                     "maj_par": maj_par or None})
    return rows


def derniers_admins(lignes: list, profil: str) -> bool:
    """True si `profil` est le dernier admin actif (on ne peut ni le supprimer, ni le désactiver,
    ni lui retirer le rôle Admin)."""
    admins = [r for r in lignes or [] if r.get("actif", True)
              and role_depuis(r.get("role"), list(r.get("permissions") or []), r.get("joueuse")) == "Admin"]
    return len(admins) == 1 and admins[0].get("profil") == profil
