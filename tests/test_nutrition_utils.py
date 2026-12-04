import os
import sys
import unittest
from datetime import date

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import nutrition_utils as N  # noqa: E402


class TestParametres(unittest.TestCase):
    def test_defauts_du_classeur(self):
        p = N.parametres(None)
        self.assertEqual(p["proteines_gkg"], 1.6)
        self.assertEqual(p["creatine_g"], 5)
        self.assertEqual(p["gluc_standard_gkg"], 6)   # 6 g/kg du classeur = entraînement standard

    def test_valeurs_stockees_prioritaires_et_inconnues_ignorees(self):
        p = N.parametres({"proteines_gkg": 1.8, "inconnu": 3, "nb_gels": None})
        self.assertEqual(p["proteines_gkg"], 1.8)
        self.assertNotIn("inconnu", p)
        self.assertEqual(p["nb_gels"], 2)


class TestBesoins(unittest.TestCase):
    def setUp(self):
        self.p = N.parametres(None)

    def test_formules_du_classeur(self):
        b = N.besoins_jour(60, "standard", self.p)
        self.assertAlmostEqual(b["glucides_g"], 360)        # 60 × 6
        self.assertAlmostEqual(b["proteines_g"], 96)        # 60 × 1,6
        self.assertAlmostEqual(b["portions_prot"], 3.84)    # 96 / 25
        self.assertAlmostEqual(b["prot_par_prise_g"], 24)   # 96 / 4
        self.assertAlmostEqual(b["prot_par_prise_gkg"], 0.4)
        self.assertAlmostEqual(b["energie_kcal"], 1824)     # (360 + 96) × 4
        self.assertEqual(b["creatine_g"], 0)                # pas prescrite

    def test_type_de_jour(self):
        self.assertAlmostEqual(N.besoins_jour(60, "match", self.p)["glucides_g"], 420)   # 7 g/kg
        self.assertAlmostEqual(N.besoins_jour(60, "leger", self.p)["glucides_g"], 240)   # 4 g/kg

    def test_reglages_individuels(self):
        b = N.besoins_jour(60, "match", self.p, {"glucides_gkg": 5, "proteines_gkg": 2, "creatine": True})
        self.assertAlmostEqual(b["glucides_g"], 300)
        self.assertTrue(b["glucides_individuel"])
        self.assertTrue(b["hors_fourchette"])               # 5 < 6–8 g/kg un jour de match
        self.assertAlmostEqual(b["proteines_g"], 120)
        self.assertEqual(b["creatine_g"], 5)

    def test_sans_poids(self):
        b = N.besoins_jour(None, "standard", self.p)
        self.assertIsNone(b["glucides_g"])
        self.assertEqual(b["glucides_gkg"], 6)


class TestMatch(unittest.TestCase):
    def setUp(self):
        self.p = N.parametres(None)

    def test_plan(self):
        m = N.plan_match(60, self.p)
        self.assertAlmostEqual(m["repas_pre_g"], 120)
        self.assertAlmostEqual(m["hydra_pre_ml"], 360)
        self.assertIsNone(m["cafeine_mg"])                  # pas prescrite
        self.assertEqual(m["gels_g"], 50)
        self.assertTrue(m["gel_sous_uefa"])                 # 25 g < 30 g
        self.assertAlmostEqual(m["recup_g_h"], 60)

    def test_cafeine_prescrite_et_match_le_soir(self):
        m = N.plan_match(60, self.p, {"cafeine": True}, match_soir=True)
        self.assertAlmostEqual(m["cafeine_mg"], 180)
        self.assertTrue(m["alerte_cafeine"])
        self.assertFalse(N.plan_match(60, self.p, {"cafeine": True})["alerte_cafeine"])

    def test_pesee(self):
        r = N.pesee(60, 58.5, self.p)
        self.assertAlmostEqual(r["perte_kg"], 1.5)
        self.assertAlmostEqual(r["perte_pct"], 2.5)
        self.assertAlmostEqual(r["boisson_l"], 2.25)
        self.assertEqual(r["controle"], "Perte élevée : surveiller")
        self.assertEqual(N.pesee(60, 59.5, self.p)["controle"], "OK")
        self.assertEqual(N.pesee(60, 60.4, self.p)["boisson_l"], 0)   # prise de poids : rien à boire
        self.assertIsNone(N.pesee(60, None, self.p)["perte_kg"])


class TestDivers(unittest.TestCase):
    def test_age(self):
        self.assertEqual(N.age("15/01/2008", date(2026, 12, 4)), 18)
        self.assertEqual(N.age("31/12/2008", date(2026, 12, 4)), 17)
        self.assertIsNone(N.age("", date(2026, 12, 4)))
        self.assertIsNone(N.age("pas une date"))

    def test_alerte_complement(self):
        self.assertIn("moins de 18 ans", N.alerte_complement(17))
        self.assertEqual(N.alerte_complement(19), "")
        self.assertIn("Âge inconnu", N.alerte_complement(None))

    def test_dernier_poids(self):
        m = pd.DataFrame([
            {"joueuse": "A", "date": pd.Timestamp("2026-10-01"), "poids_kg": 60.0},
            {"joueuse": "A", "date": pd.Timestamp("2026-11-01"), "poids_kg": 61.0},
            {"joueuse": "A", "date": pd.Timestamp("2026-11-15"), "poids_kg": None},
            {"joueuse": "B", "date": pd.Timestamp("2026-11-20"), "poids_kg": 55.0},
        ])
        self.assertEqual(N.dernier_poids(m, "A"), (61.0, date(2026, 11, 1)))
        self.assertEqual(N.dernier_poids(m, "C"), (None, None))
        self.assertEqual(N.dernier_poids(pd.DataFrame(), "A"), (None, None))


if __name__ == "__main__":
    unittest.main()
