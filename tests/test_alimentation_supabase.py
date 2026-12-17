import itertools
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import alimentation_supabase as A


class _Req:
    def __init__(self, db, table):
        self.db, self.t = db, table
        self.op, self.payload, self.filtres, self.plage = "select", None, [], None
        self.not_ = self

    def select(self, cols, **_):
        return self

    def insert(self, lignes):
        self.op, self.payload = "insert", lignes if isinstance(lignes, list) else [lignes]
        return self

    def update(self, ligne):
        self.op, self.payload = "update", ligne
        return self

    def delete(self):
        self.op = "delete"
        return self

    def eq(self, c, v):
        self.filtres.append(lambda r: r.get(c) == v)
        return self

    def in_(self, c, vs):
        self.filtres.append(lambda r: r.get(c) in set(vs))
        return self

    def is_(self, c, v):  # utilisé via not_.is_("id", "null") : toutes les lignes
        return self

    def range(self, a, b):
        self.plage = (a, b)
        return self

    def execute(self):
        rows = self.db.setdefault(self.t, [])
        sel = [r for r in rows if all(f(r) for f in self.filtres)]
        if self.op == "insert":
            out = []
            for p in self.payload:
                r = {"id": next(self.db["_id"]), **p}
                rows.append(r)
                out.append(r)
            return type("R", (), {"data": out})
        if self.op == "update":
            for r in sel:
                r.update(self.payload)
            return type("R", (), {"data": sel})
        if self.op == "delete":
            self.db[self.t] = [r for r in rows if r not in sel]
            return type("R", (), {"data": sel})
        a, b = self.plage or (0, len(sel))
        return type("R", (), {"data": sel[a:b + 1]})


class _SB:
    def __init__(self):
        self.db = {"_id": itertools.count(1)}

    def table(self, t):
        return _Req(self.db, t)


def _prep(score="2-1", n_actions=3):
    gps = {"joueuse": "DUPONT Léa", "capteur": "GF1", "nom_gps": "Lea Dupont",
           "metriques": {"distance_totale": 9000.0, "donnees_brutes": {}},
           "zones": [{"vitesse_min": 0, "vitesse_max": 7, "distance": 3000.0}]}
    m = {"ligne": {"cle": "2026-12-05|U19", "date": "2026-12-05", "categorie": "U19", "score_pfc": 2},
         "evenements": [{"action": "Passe", "row_brut": "DUPONT Léa", "joueuse": "DUPONT Léa", "tags": {}}] * n_actions,
         "bepro": [{"joueuse_bepro": "Lea Dupont", "joueuse": "DUPONT Léa", "evenements": []}],
         "gps": [gps], "_score": score}
    e = {"ligne": {"cle": "2026-12-03|U19", "date": "2026-12-03", "categorie": "U19"}, "gps": [gps]}
    return {"joueuses": ["DUPONT Léa", "MARTIN Zoé"], "matchs": {"2026-12-05|U19": m},
            "entrainements": {"2026-12-03|U19": e}}


class TestEcrire(unittest.TestCase):
    def test_premier_remplissage_puis_increment(self):
        sb = _SB()
        sb.db["matchs"] = [{"id": 999, "cle": None, "date": "2002-07-03"}]  # ligne de l'ancien script
        st = A.ecrire(sb, _prep(), reconstruire=True, log=lambda m: None)
        self.assertEqual(st["matchs_ecrits"], 1)
        self.assertEqual(len(sb.db["matchs"]), 1)               # l'ancienne ligne a été vidée
        self.assertEqual(len(sb.db["evenements_match"]), 3)
        jid = next(r["id"] for r in sb.db["joueuses"] if r["nom_complet"] == "DUPONT Léa")
        self.assertTrue(all(r["joueuse_id"] == jid for r in sb.db["evenements_match"]))
        self.assertNotIn("joueuse", sb.db["evenements_match"][0])
        self.assertEqual(len(sb.db["sessions_gps"]), 2)          # match + séance
        self.assertEqual(len(sb.db["zones_vitesse_gps"]), 2)
        self.assertEqual(len(sb.db["evenements_bepro"]), 1)
        self.assertTrue(all(r["joueuse_id"] for r in sb.db["sessions_gps"]))

        # Nuit suivante sans changement : rien n'est réécrit
        st = A.ecrire(sb, _prep(), log=lambda m: None)
        self.assertEqual((st["matchs_inchanges"], st["seances_inchangees"], st["matchs_ecrits"]), (1, 1, 0))
        self.assertEqual(len(sb.db["evenements_match"]), 3)

        # Codage modifié : le match est réécrit, sans doublon ; même identifiant de match
        mid = sb.db["matchs"][0]["id"]
        st = A.ecrire(sb, _prep(n_actions=5), log=lambda m: None)
        self.assertEqual(st["matchs_ecrits"], 1)
        self.assertEqual(len(sb.db["evenements_match"]), 5)
        self.assertEqual(sb.db["matchs"][0]["id"], mid)
        self.assertEqual(len(sb.db["sessions_gps"]), 2)
        self.assertEqual(len(sb.db["zones_vitesse_gps"]), 2)

        # Match retiré du serveur : supprimé avec tout ce qui en dépend
        p = _prep()
        p["matchs"] = {}
        st = A.ecrire(sb, p, log=lambda m: None)
        self.assertEqual(st["matchs_supprimes"], 1)
        self.assertEqual((len(sb.db["matchs"]), len(sb.db["evenements_match"]), len(sb.db["evenements_bepro"])), (0, 0, 0))
        self.assertEqual(len(sb.db["sessions_gps"]), 1)          # reste la séance

    def test_echec_partiel_reecrit_la_nuit_suivante(self):
        sb = _SB()
        orig = A._ecrire_gps
        A._ecrire_gps = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("GPS refusé"))
        try:
            with self.assertRaises(RuntimeError):
                A.ecrire(sb, _prep(), reconstruire=True, log=lambda m: None)
        finally:
            A._ecrire_gps = orig
        self.assertTrue(all(r.get("empreinte") is None for r in sb.db["matchs"]))
        st = A.ecrire(sb, _prep(), log=lambda m: None)
        self.assertEqual((st["matchs_ecrits"], st["seances_ecrites"]), (1, 1))
        self.assertEqual(len(sb.db["evenements_match"]), 3)   # pas de doublon

    def test_gps_non_rattache_ignore(self):
        sb = _SB()
        p = _prep()
        p["entrainements"]["2026-12-03|U19"]["gps"].append(
            {"joueuse": None, "capteur": "GF1", "metriques": {}, "zones": []})
        st = A.ecrire(sb, p, reconstruire=True, log=lambda m: None)
        self.assertEqual((st["gps"], st["gps_non_rattaches"]), (2, 1))

    def test_json_ok(self):
        self.assertIsNone(A.json_ok(float("nan")))
        self.assertEqual(A.json_ok({"a": (1, 2.5)}), {"a": [1, 2.5]})
        self.assertEqual(A.cle("2026-12-05", ""), "2026-12-05|U")
        self.assertEqual(A.categorie("PFC_VS__2627_U19F_SAR"), "U19")


if __name__ == "__main__":
    unittest.main()
