import os
import sys
import unittest

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import gardiennes_utils as G  # noqa: E402

PFC = "Paris FC U19 Féminines"


def ev(t, joueuse, events, x=5.0, y=34.0, to_x=None, to_y=None):
    return {"match_id": "m", "period": "1st Half", "time_ms": t, "team": PFC, "player": joueuse, "shirt": "",
            "events": [{"event_name": n, "property": p} for n, p in events],
            "x": x, "y": y, "to_x": to_x, "to_y": to_y}


def match():
    return pd.DataFrame([
        ev(1000, "GK", [("Saves", {"Type": "Catches"})]),
        ev(4000, "GK", [("Ball In Hand", {"Type": "Throw"}),
                        ("Passes", {"Outcome": "Succeeded", "Distance": "Short Passes"})], to_x=20, to_y=10),
        ev(5000, "A", [("Passes Received", {})], x=20, y=10),
        ev(7000, "A", [("Passes", {"Outcome": "Succeeded"})], x=20, y=10, to_x=50, to_y=20),
        ev(9000, "B", [("Passes Received", {})], x=50, y=20),
        ev(60000, "GK", [("Saves", {"Type": "Parries"})], x=3, y=30),
        ev(90000, "GK", [("Goals Conceded", {})], x=2, y=34),
        ev(120000, "GK", [("Set Pieces", {"Type": "Goal Kicks"}),
                          ("Passes", {"Outcome": "Failed", "Distance": "Long Passes"})], to_x=70, to_y=60),
        ev(150000, "GK", [("Aerial Control", {"Outcome": "Succeeded"})], x=6, y=40),
        ev(180000, "GK", [("Defensive Line Supports", {"Outcome": "Succeeded"}), ("Recoveries", {})], x=20, y=34),
    ])


class TestGardiennes(unittest.TestCase):
    def test_poste(self):
        self.assertTrue(G.est_gardienne("Gardienne de But"))
        self.assertFalse(G.est_gardienne("Attaquante"))

    def test_stats_match(self):
        s = G.stats_match(match(), "GK", 90)
        self.assertEqual((s["arrets"], s["captes"], s["repousses"], s["buts"]), (2, 1, 1, 1))
        self.assertEqual((s["aeriens"], s["aeriens_ok"], s["couvertures"]), (1, 1, 1))
        self.assertEqual(s["dist_couv"], [21.0])
        self.assertEqual((s["passes"], s["passes_ok"]), (2, 1))
        self.assertEqual(s["par_distance"], {"Courte": [1, 1], "Longue": [1, 0]})
        self.assertEqual(s["receveuses"], {"A": 1})
        self.assertEqual(s["relances"]["Main"], 1)
        self.assertEqual(s["relances"]["Dégagement 6 m"], 1)
        self.assertEqual(s["par_tiers"]["Tiers offensif"], 1)
        # Arrêt capté → relance main → A → B en x = 50 : une seule possession, qui atteint le milieu
        self.assertEqual(s["possessions"], 3)  # + dégagement manqué + sortie aérienne
        self.assertEqual(s["poss_milieu"], 1)

    def test_cumul(self):
        c = G.cumul([G.stats_match(match(), "GK", 90), G.stats_match(match(), "GK", 45)])
        self.assertEqual(c["matchs"], 2)
        self.assertEqual(c["tirs_cadres"], 6)
        self.assertAlmostEqual(c["pct_arrets"], 66.7)
        self.assertEqual(c["pct_captes"], 50.0)
        self.assertEqual(c["buts_90"], 1.33)
        self.assertEqual(c["sans_encaisser"], 0)
        t = G.tableau_passes(c)
        self.assertEqual(t["Distance"].tolist(), ["Courte", "Longue"])

    def test_sans_encaisser(self):
        d = match()
        d = d[~d["events"].apply(lambda e: any(x["event_name"] == "Goals Conceded" for x in e))]
        self.assertEqual(G.cumul([G.stats_match(d, "GK", 90)])["sans_encaisser"], 1)
        self.assertEqual(G.cumul([G.stats_match(d, "GK", 30)])["sans_encaisser"], 0)

    def test_charge(self):
        rpe = pd.DataFrame({"DATE": pd.to_datetime(["2026-11-02", "2026-11-04"]), "RPE": [5, 7]})
        dur = pd.Series({pd.Timestamp("2026-11-02"): 80.0, pd.Timestamp("2026-11-04"): 60.0})
        q = G.charge_quotidienne(rpe, dur, "2026-11-01", "2026-11-14")
        self.assertEqual(len(q), 14)
        self.assertEqual(q["SRPE"].sum(), 5 * 80 + 7 * 60)
        m = G.monotonie(q)
        self.assertEqual(len(m), 2)
        self.assertEqual(m["Charge"].tolist(), [820, 0])
        self.assertIsNotNone(m["Monotonie"].iloc[0])
        self.assertTrue(pd.isna(m["Monotonie"].iloc[1]))


if __name__ == "__main__":
    unittest.main()
