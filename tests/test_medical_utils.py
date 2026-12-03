import os
import sys
import unittest
from datetime import date

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import medical_utils as M  # noqa: E402


def visites():
    return pd.DataFrame([
        {"id": 1, "joueuse": "A", "date": "2026-11-01", "partie_corps": "Genou", "cote": "Gauche",
         "conclusion": "Off", "date_retour_prevue": "2026-11-20", "pathologie_id": 10, "commentaire": "secret"},
        {"id": 2, "joueuse": "A", "date": "2026-11-15", "partie_corps": "Genou", "cote": "Gauche",
         "conclusion": "Réathlé", "date_retour_prevue": "2026-11-30", "pathologie_id": 10, "commentaire": "secret"},
        {"id": 3, "joueuse": "B", "date": "2026-11-10", "partie_corps": "Cheville/Pied", "cote": "Droit",
         "conclusion": "Terrain", "date_retour_prevue": None, "pathologie_id": None, "commentaire": None},
        {"id": 4, "joueuse": "C", "date": "2026-11-10", "partie_corps": "Dos", "cote": None,
         "conclusion": None, "date_retour_prevue": None, "pathologie_id": None, "commentaire": "x"},
    ])


def pathologies():
    return pd.DataFrame([
        {"id": 10, "joueuse": "A", "libelle": "Entorse LLI", "zone": "Genou", "cote": "Gauche",
         "nature": "Traumatique", "statut": "En cours", "date_debut": "2026-11-01"},
        {"id": 11, "joueuse": "A", "libelle": "Virose", "zone": "Thorax/Abdomen", "cote": "Non applicable",
         "nature": "Atraumatique", "statut": "Guérie", "date_debut": "2026-10-01"},
        {"id": 12, "joueuse": "D", "libelle": "Tendinopathie", "zone": "Genou", "cote": "Droit",
         "nature": "Traumatique", "statut": "En cours", "date_debut": "2026-11-20"},
    ])


class TestAcces(unittest.TestCase):
    def test_niveaux(self):
        self.assertEqual(M.niveau_acces(["all"], "Admin"), M.MEDECIN)
        self.assertEqual(M.niveau_acces(["Medical"], "Staff"), M.MEDECIN)
        self.assertEqual(M.niveau_acces(["kine"], "Staff"), M.KINE)
        self.assertEqual(M.niveau_acces([], "Staff"), M.STAFF)
        self.assertIsNone(M.niveau_acces([], "Joueuse"))


class TestDossier(unittest.TestCase):
    def test_date_retour(self):
        self.assertEqual(M.date_retour("2026-11-01", 14), date(2026, 11, 15))
        self.assertIsNone(M.date_retour("2026-11-01", 0))
        self.assertIsNone(M.date_retour("2026-11-01", None))

    def test_etat_actuel(self):
        e = M.etat_actuel(visites(), "A", date(2026, 12, 3))
        self.assertEqual((e["etat"], e["retour_prevu"], e["pathologie_id"]), ("Réathlé", date(2026, 11, 30), 10))
        self.assertTrue(e["en_retard"])
        self.assertFalse(M.etat_actuel(visites(), "A", date(2026, 11, 20))["en_retard"])
        self.assertEqual(M.etat_actuel(visites(), "C"), {})

    def test_resume_staff_sans_texte_libre(self):
        r = M.resume_staff(visites(), pathologies(), ["A", "B", "C", "D"], date(2026, 12, 3))
        self.assertEqual(r["Joueuse"].tolist(), ["D", "A"])  # B rétablie, C sans conclusion
        a = r.set_index("Joueuse").loc["A"]
        self.assertEqual((a["État"], a["Localisation"], a["Côté"]), ("Réathlé", "Genou", "Gauche"))
        d = r.set_index("Joueuse").loc["D"]
        self.assertEqual((d["État"], d["Localisation"]), ("À évaluer", "Genou"))
        texte = r.astype(str).to_string()
        self.assertNotIn("secret", texte)
        self.assertNotIn("Entorse", texte)

    def test_pathologie_et_antecedents(self):
        self.assertEqual(M.consultations_pathologie(visites(), 10)["id"].tolist(), [1, 2])
        self.assertEqual(M.antecedents_traumatiques(pathologies(), "A")["libelle"].tolist(), ["Entorse LLI"])
        self.assertIn("Genou gauche", M.libelle_pathologie(pathologies().iloc[0]))


if __name__ == "__main__":
    unittest.main()
