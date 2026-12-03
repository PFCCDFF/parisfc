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


class TestTerrain(unittest.TestCase):
    def test_terrain_433(self):
        self.assertEqual(len(P.TERRAIN_433), 11)
        self.assertTrue(set(P.TERRAIN_433) <= set([
            "Gardienne de But", "Défenseure Centrale Droit", "Défenseure Centrale Gauche", "Latérale Droit",
            "Latérale Gauche", "Milieu Défensif", "Milieu Offensive Droit", "Milieu Offensive Gauche",
            "Attaquante", "Attaquante Excentrée Droit", "Attaquante Excentrée Gauche"]))

    def test_composition(self):
        df = pd.DataFrame([
            {"joueuse": "J3", "naissance": 2010, "poste": "Attaquante", "statut": "Reste", "niveau": "Niveau 2"},
            {"joueuse": "J1", "naissance": 2009, "poste": "Attaquante", "statut": "Reste", "niveau": "Niveau 1"},
            {"joueuse": "J2", "naissance": 2008, "poste": "Attaquante", "statut": "Incertaine", "niveau": "Niveau 2"},
            {"joueuse": "X", "naissance": 2008, "poste": "Attaquante", "statut": "Départ", "niveau": "Niveau 1"},
            {"joueuse": "Y", "naissance": 2008, "poste": "Attaquante", "statut": "Reste", "niveau": ""},
        ])
        c = P.composition(df)
        self.assertEqual([r["joueuse"] for r in c["Attaquante"]], ["J1", "J2", "J3"])
        self.assertEqual(c["Gardienne de But"], [])

    def test_composition_equipe_et_tri(self):
        df = pd.DataFrame([
            {"joueuse": "A", "naissance": 2009, "poste": "Attaquante", "statut": "Reste", "niveau": "Niveau 2", "equipe": "U19"},
            {"joueuse": "B", "naissance": 2011, "poste": "Attaquante", "statut": "Reste", "niveau": "Niveau 1", "equipe": "U19"},
            {"joueuse": "C", "naissance": 2007, "poste": "Attaquante", "statut": "Reste", "niveau": "", "equipe": "U19"},
            {"joueuse": "D", "naissance": 2006, "poste": "Attaquante", "statut": "Reste", "niveau": "Niveau 1", "equipe": "D1"},
        ])
        noms = lambda eq, tri: [r["joueuse"] for r in P.composition(df, eq, tri)["Attaquante"]]
        self.assertEqual(noms("U19", "Niveau (1 → 3)"), ["B", "A", "C"])
        self.assertEqual(noms("U19", "Niveau (3 → 1)"), ["A", "B", "C"])
        self.assertEqual(noms("U19", "Âge (plus âgée → plus jeune)"), ["C", "A", "B"])
        self.assertEqual(noms("U19", "Âge (plus jeune → plus âgée)"), ["B", "A", "C"])
        self.assertEqual(noms("D1", "Niveau (1 → 3)"), ["D"])
        self.assertEqual(len(noms(None, "Niveau (1 → 3)")), 4)

    def test_equipe_contrat_enregistres(self):
        enr = pd.DataFrame([{"saison": "2728", "joueuse": "A", "statut": "Reste", "niveau": None, "equipe": "U23",
                             "contrat": "Convention", "poste": None, "commentaire": None, "recrue": False,
                             "annee_naissance": None}])
        df = P.tableau_projection(["A"], {"A": {"ddn": "2009", "poste1": "Attaquante"}}, enr, "2728")
        self.assertEqual((df["equipe"].iloc[0], df["contrat"].iloc[0]), ("U23", "Convention"))
        r = P.lignes_supabase(df, "2728")[0]
        self.assertEqual((r["equipe"], r["contrat"], r["niveau"]), ("U23", "Convention", None))

    def test_teinte(self):
        vieille, _ = P.teinte(2007, 2007, 2011)
        jeune, _ = P.teinte(2011, 2007, 2011)
        milieu, _ = P.teinte(2009, 2007, 2011)
        lum = lambda h: sum(int(h[i:i + 2], 16) for i in (1, 3, 5))
        self.assertLess(lum(vieille), lum(milieu))
        self.assertLess(lum(milieu), lum(jeune))
        self.assertEqual(P.teinte(None, 2007, 2011)[0], "#B8C2D1")
        self.assertEqual(P.teinte(2009, 2009, 2009)[1], "#FFFFFF")

    def test_niveau_enregistre(self):
        enr = pd.DataFrame([{"saison": "2728", "joueuse": "A", "statut": "Reste", "niveau": "Niveau 1",
                             "poste": None, "commentaire": None, "recrue": False, "annee_naissance": None}])
        df = P.tableau_projection(["A"], {"A": {"ddn": "2009", "poste1": "Attaquante"}}, enr, "2728")
        self.assertEqual(df["niveau"].iloc[0], "Niveau 1")
        self.assertEqual(P.lignes_supabase(df, "2728")[0]["niveau"], "Niveau 1")


if __name__ == "__main__":
    unittest.main()
