import os
import sys
import tempfile
import unittest
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import sauvegarde_utils as S


class _Store:
    def __init__(self, objets):
        self.objets = objets
        self.envois = []

    def upload(self, cle, contenu, options):
        self.objets[cle] = bytes(contenu)
        self.envois.append(cle)

    def download(self, cle):
        if cle not in self.objets:
            raise KeyError(cle)
        return self.objets[cle]


class _Storage:
    def __init__(self):
        self.objets, self.buckets = {}, set()
        self.store = _Store(self.objets)

    def get_bucket(self, nom):
        if nom not in self.buckets:
            raise KeyError(nom)

    def create_bucket(self, nom, options=None):
        self.buckets.add(nom)

    def from_(self, nom):
        return self.store


class _SB:
    def __init__(self):
        self.storage = _Storage()


def _ecrire(racine, rel, contenu):
    chemin = os.path.join(racine, *rel.split("/"))
    os.makedirs(os.path.dirname(chemin), exist_ok=True)
    with open(chemin, "w", encoding="utf-8") as f:
        f.write(contenu)


class TestSauvegarde(unittest.TestCase):
    def test_selection_increment_et_restauration(self):
        with tempfile.TemporaryDirectory() as d:
            data = os.path.join(d, "data")
            _ecrire(data, "scores_matchs.json", '{"2026-12-05|U19": "2-1"}')
            _ecrire(data, "PFC_VS__2627_U19F_SAR_J10_U19_05-12-2026.csv", "Row;Action\n")
            _ecrire(data, "bepro/2026-12-05_Paris FC vs Sarcelles.zip", "zip")
            _ecrire(data, "gps_match/12/match é.csv", "gps")
            _ecrire(data, "recrutement/joueuses.json", "{}")
            # exclus
            _ecrire(data, "_cache_meta.json", "{}")
            _ecrire(data, "supabase_sync_state.json", "{}")
            _ecrire(data, "Classeurs permissions streamlit.xlsx", "mdp")
            _ecrire(data, "gps/seance.csv", "gps entraînement")
            _ecrire(data, "photos/x.jpg", "img")

            liste = S.lister_fichiers(data)
            self.assertEqual(sorted(liste), [
                "PFC_VS__2627_U19F_SAR_J10_U19_05-12-2026.csv",
                "bepro/2026-12-05_Paris FC vs Sarcelles.zip",
                "gps_match/12/match é.csv",
                "recrutement/joueuses.json",
                "scores_matchs.json",
            ])

            sb = _SB()
            r1 = S.sauvegarder(sb, data, date(2026, 12, 17), log=lambda m: None)
            self.assertEqual((r1["fichiers"], r1["envoyes"]), (5, 5))
            self.assertIn(S.BUCKET, sb.storage.buckets)

            # nuit suivante : seul le fichier modifié est renvoyé ; l'ancienne version reste
            _ecrire(data, "scores_matchs.json", '{"2026-12-05|U19": "3-1"}')
            r2 = S.sauvegarder(sb, data, date(2026, 12, 18), log=lambda m: None)
            self.assertEqual(r2["envoyes"], 1)

            dest = os.path.join(d, "restau")
            self.assertEqual(S.restaurer(sb, dest, "2026-12-17"), 5)
            with open(os.path.join(dest, "scores_matchs.json"), encoding="utf-8") as f:
                self.assertIn("2-1", f.read())
            dest2 = os.path.join(d, "restau2")
            S.restaurer(sb, dest2, seulement=lambda p: p.endswith(".json"))
            with open(os.path.join(dest2, "scores_matchs.json"), encoding="utf-8") as f:
                self.assertIn("3-1", f.read())
            self.assertFalse(os.path.exists(os.path.join(dest2, "bepro")))


if __name__ == "__main__":
    unittest.main()
