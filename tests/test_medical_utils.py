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

    def test_antecedents(self):
        man = pd.DataFrame([
            {"id": 1, "joueuse": "A", "type": "Chirurgical", "libelle": "Appendicectomie", "date_evt": "2019-05-01",
             "pertinence": "Mineure", "commentaire": None},
            {"id": 2, "joueuse": "A", "type": "Médical", "libelle": "Asthme d'effort", "date_evt": None,
             "pertinence": "Majeure", "commentaire": "Ventoline"},
            {"id": 3, "joueuse": "B", "type": "Médical", "libelle": "X", "date_evt": None,
             "pertinence": "Majeure", "commentaire": None},
        ])
        a = M.antecedents_joueuse(man, pathologies(), "A")
        self.assertEqual(a["Type"].tolist(), ["Médical", "Chirurgical", "Traumatique"])
        self.assertEqual(a["Source"].tolist(), ["Saisie", "Saisie", "Pathologie"])
        self.assertNotIn("Virose", " ".join(a["Libellé"]))  # atraumatique exclue
        maj = M.antecedents_joueuse(man, pathologies(), "A", "Majeure")
        self.assertEqual(maj["Libellé"].tolist()[:1], ["Asthme d'effort"])
        self.assertEqual(len(maj), 2)  # + la pathologie traumatique, toujours affichée

    def test_examens_et_rdv(self):
        ex = pd.DataFrame([{"id": 1, "joueuse": "A", "examen": "IRM", "statut": "RDV pris"},
                           {"id": 2, "joueuse": "A", "examen": "Radiographie", "statut": "Résultats reçus"},
                           {"id": 3, "joueuse": "B", "examen": "Bilan sanguin", "statut": "À prescrire"}])
        self.assertEqual(M.examens_en_attente(ex)["id"].tolist(), [1, 3])
        self.assertEqual(M.examens_en_attente(ex, "A")["examen"].tolist(), ["IRM"])
        v = pd.DataFrame([
            {"joueuse": "A", "rdv_date": "2026-12-10", "rdv_heure": "14:30", "rdv_specialiste": "Gynécologue",
             "rdv_medecin": None, "rdv_adresse": "Clinique"},
            {"joueuse": "B", "rdv_date": "2026-12-05", "rdv_heure": None, "rdv_specialiste": "Radiologue (imagerie)",
             "rdv_medecin": None, "rdv_adresse": None},
            {"joueuse": "C", "rdv_date": "2026-11-01", "rdv_heure": "09:00", "rdv_specialiste": "X",
             "rdv_medecin": None, "rdv_adresse": None},
            {"joueuse": "D", "rdv_date": None, "rdv_heure": None, "rdv_specialiste": None,
             "rdv_medecin": None, "rdv_adresse": None},
        ])
        r = M.rdv_a_venir(v, date(2026, 12, 3))
        self.assertEqual(r["Joueuse"].tolist(), ["B", "A"])
        self.assertEqual(list(r.columns), ["Joueuse", "Date", "Heure"])  # pas de spécialiste pour le staff
        self.assertEqual(M.rdv_a_venir(v, date(2026, 12, 3), details=True)["Spécialiste"].tolist()[1], "Gynécologue")

    def test_kine_axes_et_alertes(self):
        k = pd.DataFrame([
            {"id": 1, "joueuse": "A", "date": "2026-11-02", "action": "Travail de mobilité", "axes": None,
             "pathologie_id": None, "alerte_medecin": False, "alerte_traitee": False},
            {"id": 2, "joueuse": "A", "date": "2026-11-05", "action": "Renforcement musculaire",
             "axes": ["Renforcement musculaire", "Pliométrie"], "pathologie_id": 10, "alerte_medecin": True,
             "alerte_traitee": False},
            {"id": 3, "joueuse": "A", "date": "2026-11-09", "action": "Réathlétisation",
             "axes": ["Renforcement musculaire", "Course"], "pathologie_id": 10, "alerte_medecin": True,
             "alerte_traitee": True},
            {"id": 4, "joueuse": "B", "date": "2026-11-09", "action": "Repos général", "axes": None,
             "pathologie_id": None, "alerte_medecin": False, "alerte_traitee": False},
        ])
        r = M.resume_axes(k, "A")
        self.assertEqual(r.iloc[0]["Axe"], "Renforcement musculaire")
        self.assertEqual(int(r.iloc[0]["Séances"]), 2)
        self.assertIn("Mobilité", r["Axe"].tolist())  # déduit du type de séance
        self.assertEqual(set(M.resume_axes(k, "A", pathologie_id=10)["Axe"]),
                         {"Renforcement musculaire", "Pliométrie", "Course"})
        self.assertTrue(M.resume_axes(k, "B").empty)
        self.assertEqual(M.alertes_kine(k)["id"].tolist(), [2])
        self.assertEqual(M.axes_seance({"axes": "{Course,Mobilité}"}), ["Course", "Mobilité"])

    def test_disponibilites(self):
        k = pd.DataFrame([
            {"id": 1, "joueuse": "B", "date": "2026-11-28", "statut": "Indisponible"},   # après le « Terrain » du 10/11
            {"id": 2, "joueuse": "E", "date": "2026-12-01", "statut": "À réévaluer"},   # sans consultation
            {"id": 3, "joueuse": "F", "date": "2026-10-01", "statut": "Indisponible"},  # trop ancienne
        ])
        d = M.disponibilites(visites(), k, ["A", "B", "C", "E", "F"], date(2026, 12, 3)).set_index("Joueuse")
        self.assertEqual(d.loc["A", "Statut"], M.INDISPONIBLE)   # Réathlé
        self.assertEqual(d.loc["B", "Statut"], M.INDISPONIBLE)   # kiné plus récent
        self.assertTrue(d.loc["B", "Source"].startswith("Kiné"))
        self.assertEqual(d.loc["C", "Statut"], M.DISPONIBLE)     # pas de conclusion
        self.assertEqual(d.loc["E", "Statut"], M.INDISPONIBLE)
        self.assertEqual(d.loc["F", "Statut"], M.DISPONIBLE)

    def test_projection(self):
        dispo = pd.DataFrame([
            {"Joueuse": "A", "Statut": M.INDISPONIBLE, "Retour prévu": date(2026, 12, 10), "Source": ""},
            {"Joueuse": "B", "Statut": M.AMENAGEE, "Retour prévu": None, "Source": ""},
            {"Joueuse": "C", "Statut": M.DISPONIBLE, "Retour prévu": None, "Source": ""},
        ])
        p = M.projection_disponibilites(dispo, date(2026, 12, 3), semaines=4, marge_jours=14)
        self.assertEqual(p["Disponibles"].tolist(), [1, 1, 1, 2, 2])  # A : 10/12 + 14 j = 24/12
        self.assertEqual(p["Aménagées"].tolist(), [1] * 5)             # B : retour non daté
        p0 = M.projection_disponibilites(dispo, date(2026, 12, 3), semaines=1, marge_jours=0)
        self.assertEqual(p0["Disponibles"].tolist(), [1, 2])


if __name__ == "__main__":
    unittest.main()
