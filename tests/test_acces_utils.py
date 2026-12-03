import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import acces_utils as A  # noqa: E402


class TestAcces(unittest.TestCase):
    def test_hachage(self):
        h = A.hacher("Secret123")
        self.assertTrue(h.startswith("pbkdf2_sha256$"))
        self.assertNotIn("Secret123", h)
        self.assertTrue(A.verifier("Secret123", h))
        self.assertFalse(A.verifier("secret123", h))
        self.assertFalse(A.verifier("", h))
        self.assertFalse(A.verifier("x", "nimporte quoi"))
        self.assertNotEqual(A.hacher("Secret123"), h)  # sel aléatoire

    def test_mot_de_passe(self):
        m = A.generer_mot_de_passe()
        self.assertEqual(len(m), 12)
        self.assertFalse(set(m) & set("0O1lI"))
        self.assertTrue(A.erreur_mot_de_passe("court"))
        self.assertTrue(A.erreur_mot_de_passe("assezlong1", "autre"))
        self.assertEqual(A.erreur_mot_de_passe("assezlong1", "assezlong1"), "")

    def test_droits_et_roles(self):
        self.assertEqual(A.normaliser_droits("Admin", ["medical"]), ["all", "medical"])
        self.assertEqual(A.normaliser_droits("Staff", ["all", "kine", "kine", "perso"]), ["kine", "perso"])
        self.assertEqual(A.role_depuis(None, ["all"], None), "Admin")
        self.assertEqual(A.role_depuis(None, [], "X"), "Joueuse")
        self.assertEqual(A.role_depuis("Staff", ["all"], None), "Staff")

    def test_reprise_excel(self):
        excel = {"Coach": {"password": "abc12345", "permissions": ["update_data"], "player": None, "role": "Staff"},
                 "Boss": {"password": "admin!234", "permissions": ["all"], "player": None, "role": "Admin"},
                 "Vide": {"password": "", "permissions": [], "player": None, "role": "Staff"},
                 "Joueuse1": {"password": "j1j1j1j1", "permissions": [], "player": "DUPONT ANNA", "role": "Joueuse"}}
        rows = A.lignes_depuis_excel(excel, "olivier")
        self.assertEqual(sorted(r["profil"] for r in rows), ["Boss", "Coach", "Joueuse1"])
        perms = A.permissions_depuis_lignes(rows)
        self.assertTrue(A.verifier("abc12345", perms["Coach"]["password_hash"]))
        self.assertEqual(perms["Boss"]["permissions"], ["all"])
        self.assertEqual((perms["Joueuse1"]["role"], perms["Joueuse1"]["player"]), ("Joueuse", "DUPONT ANNA"))
        self.assertNotIn("password", perms["Coach"])

    def test_inactif_et_dernier_admin(self):
        rows = [{"profil": "A", "mdp_hash": A.hacher("aaaaaaaa"), "role": "Admin", "permissions": ["all"], "actif": True},
                {"profil": "B", "mdp_hash": A.hacher("bbbbbbbb"), "role": "Staff", "permissions": [], "actif": False}]
        self.assertEqual(list(A.permissions_depuis_lignes(rows)), ["A"])
        self.assertTrue(A.derniers_admins(rows, "A"))
        rows.append({"profil": "C", "mdp_hash": "x", "role": "Admin", "permissions": ["all"], "actif": True})
        self.assertFalse(A.derniers_admins(rows, "A"))


if __name__ == "__main__":
    unittest.main()
