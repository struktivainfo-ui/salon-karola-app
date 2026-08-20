import sqlite3
import unittest

import salon_karola_legacy as salon


class BonusCardCycleTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.executescript(
            """
            CREATE TABLE _Customers (
                _id INTEGER PRIMARY KEY,
                _firstname TEXT,
                _name TEXT DEFAULT '',
                bonus_card_token TEXT,
                bonus_visits INTEGER DEFAULT 0,
                bonus_rewards_redeemed INTEGER DEFAULT 0
            );
            CREATE TABLE bonus_stamps (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id INTEGER NOT NULL,
                stamped_at TEXT NOT NULL,
                visit_date TEXT NOT NULL,
                stamped_by TEXT,
                source TEXT,
                voided INTEGER DEFAULT 0,
                note TEXT
            );
            CREATE UNIQUE INDEX one_bonus_stamp_per_day
            ON bonus_stamps(customer_id, visit_date)
            WHERE voided = 0;
            CREATE TABLE appointments (
                id INTEGER PRIMARY KEY,
                customer_id INTEGER,
                appointment_at TEXT,
                status TEXT
            );
            """
        )
        self.db.execute(
            "INSERT INTO _Customers VALUES (?, ?, ?, ?, ?, ?)",
            (1, "Testkundin", "Muster", "stable-token", 11, 3),
        )
        self.original_get_db = salon.get_db
        salon.get_db = lambda: self.db

    def tearDown(self):
        salon.get_db = self.original_get_db
        self.db.close()

    def customer(self):
        return self.db.execute("SELECT * FROM _Customers WHERE _id = 1").fetchone()

    def test_twelfth_visit_stays_visible_until_reward_is_redeemed(self):
        success, message = salon.confirm_bonus_visit(
            self.db,
            self.customer(),
            stamped_by="Test",
        )

        self.assertTrue(success)
        self.assertIn("12 Besuche geschafft", message)
        full_customer = self.customer()
        self.assertEqual(full_customer["bonus_visits"], 12)
        self.assertEqual(full_customer["bonus_card_token"], "stable-token")

        context = salon.public_bonus_card_context(full_customer)
        self.assertTrue(context["reward_available"])
        self.assertEqual(context["filled_stamps"], 12)

    def test_redeeming_reward_restarts_same_card_at_zero(self):
        self.db.execute("UPDATE _Customers SET bonus_visits = 12 WHERE _id = 1")

        redeemed = salon.redeem_bonus_reward(self.db, 1)
        restarted_customer = self.customer()

        self.assertTrue(redeemed)
        self.assertEqual(restarted_customer["bonus_visits"], 0)
        self.assertEqual(restarted_customer["bonus_rewards_redeemed"], 4)
        self.assertEqual(restarted_customer["bonus_card_token"], "stable-token")

    def test_incomplete_card_cannot_be_redeemed(self):
        redeemed = salon.redeem_bonus_reward(self.db, 1)

        self.assertFalse(redeemed)
        self.assertEqual(self.customer()["bonus_visits"], 11)

    def test_public_full_card_has_celebration_and_install_manifest(self):
        self.db.execute("UPDATE _Customers SET bonus_visits = 12 WHERE _id = 1")

        with salon.app.test_client() as client:
            card_response = client.get("/bonuscard/stable-token")
            manifest_response = client.get("/bonuscard/stable-token/manifest.webmanifest")
            worker_response = client.get("/bonuscard/service-worker.js")

        self.assertEqual(card_response.status_code, 200)
        self.assertIn("12 Besuche geschafft!", card_response.get_data(as_text=True))
        self.assertIn("Auf dem Handy speichern", card_response.get_data(as_text=True))
        self.assertEqual(manifest_response.status_code, 200)
        self.assertEqual(manifest_response.json["start_url"], "/bonuscard/stable-token")
        self.assertEqual(manifest_response.json["scope"], "/bonuscard/")
        self.assertNotIn("caches", worker_response.get_data(as_text=True))


if __name__ == "__main__":
    unittest.main()
