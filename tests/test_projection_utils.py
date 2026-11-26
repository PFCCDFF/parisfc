import os
import sys
import unittest
from datetime import date

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import projection_utils as P  # noqa: E402


class TestSaisons(unittest.TestCase):
    def test_saison(self):
        self.assertEqual(P.saison_courante(date(2026, 11, 26)), 2026)
        self.assertEqual(P.saison_courante(date(2027, 3, 1)), 2026)
        self.assertEqual(P.code_saison(2027), "2728")
        self.assertEqual(P.libelle_saison("2728"), "2027-28")

    def test_naissance(self):
        self.assertEqual(P.annee_naissance("12/03/2009"), 2009)
        self.assertEqual(P.annee_naissance(pd.Timestamp("2008-01-05")), 2008)
        self.assertEqual(P.annee_naissance(2010.0), 2010)
        self.assertIsNone(P.annee_naissance(""))
        self.assertIsNone(P.annee_naissance(float("nan")))
        self.assertIsNone(P.annee_naissance(None))

    def test_categorie(self):
        # 2027-28 : U19 = nées en 2009 et après
        self.assertEqual(P.categorie_age(2009, "2728"), "U19")
        self.assertEqual(P.categorie_age(2008, "2728"), "Seniors")
        self.assertEqual(P.annee_u19(2009, "2728"), "3e année")
        self.assertEqual(P.annee_u19(2011, "2728"), "1re année")
        self.assertEqual(P.categorie_age(None, "2728"), "")

    def test_ligne(self):
        self.assertEqual(P.ligne_poste("Gardienne de But"), "Gardiennes")
        self.assertEqual(P.ligne_poste("Latérale Gauche"), "Défenseures")
        self.assertEqual(P.ligne_poste("Défenseure Centrale Droit"), "Défenseures")
        self.assertEqual(P.ligne_poste("Milieu Défensif"), "Milieux")
        self.assertEqual(P.ligne_poste("Attaquante Excentrée Droit"), "Attaquantes")
        self.assertEqual(P.ligne_poste(""), "")


class TestTableau(unittest.TestCase):
    def setUp(self):
        self.fiches = {"A": {"ddn": "01/02/2009", "poste1": "Milieu Défensif"},
                       "B": {"ddn": "2008-05-05", "poste1": "Attaquante"}}
        self.enr = pd.DataFrame([
            {"saison": "2728", "joueuse": "B", "statut": "Reste", "poste": None, "commentaire": "x",
             "recrue": False, "annee_naissance": None},
            {"saison": "2728", "joueuse": "R", "statut": "Recrue signée", "poste": "Gardienne de But",
             "commentaire": None, "recrue": True, "annee_naissance": 2010},
            {"saison": "2829", "joueuse": "A", "statut": "Départ", "poste": None, "commentaire": None,
             "recrue": False, "annee_naissance": None},
        ])

    def test_tableau(self):
        df = P.tableau_projection(["A", "B"], self.fiches, self.enr, "2728")
        self.assertEqual(df["joueuse"].tolist(), ["A", "B", "R"])
        a, b, r = (df.set_index("joueuse").loc[n] for n in "ABR")
        self.assertEqual((a["statut"], a["categorie"], a["ligne"]), (P.A_DEFINIR, "U19", "Milieux"))
        self.assertEqual((b["statut"], b["categorie"], b["commentaire"]), ("Reste", "Seniors", "x"))
        self.assertEqual((bool(r["recrue"]), r["ligne"], r["categorie"]), (True, "Gardiennes", "U19"))

    def test_synthese_et_alertes(self):
        df = P.tableau_projection(["A", "B"], self.fiches, self.enr, "2728")
        s = P.synthese(df)
        self.assertEqual((s["presentes"], s["pistes"], s["sortantes"]), (2, 1, 0))
        self.assertEqual(s["par_ligne"]["Gardiennes"]["presentes"], 1)
        self.assertEqual(len(P.alertes(df)), 1)  # B « Reste » mais Seniors

    def test_lignes_supabase(self):
        df = P.tableau_projection(["A", "B"], self.fiches, self.enr, "2728")
        rows = P.lignes_supabase(df, "2728", "staff")
        self.assertEqual(len(rows), 3)
        r = next(x for x in rows if x["joueuse"] == "R")
        self.assertEqual((r["saison"], r["recrue"], r["annee_naissance"], r["maj_par"]), ("2728", True, 2010, "staff"))
        a = next(x for x in rows if x["joueuse"] == "A")
        self.assertIsNone(a["commentaire"])


if __name__ == "__main__":
    unittest.main()
