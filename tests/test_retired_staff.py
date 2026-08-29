import sqlite3
import unittest

import salon_karola_legacy as salon


class RetiredStaffTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.executescript(
            """
            CREATE TABLE staff_users (
                id INTEGER PRIMARY KEY,
                staff_name TEXT,
                is_active INTEGER,
                created_at TEXT
            );
            INSERT INTO staff_users VALUES (1, 'Ute', 0, '2025-01-01');
            INSERT INTO staff_users VALUES (2, 'Jessi', 1, '2025-01-02');
            INSERT INTO staff_users VALUES (3, 'Sven', 1, '2025-01-03');
            """
        )

    def tearDown(self):
        self.db.close()

    def test_retired_staff_is_not_available_for_new_appointments(self):
        self.assertEqual(salon.get_staff_members(self.db), ["Jessi", "Sven"])
        self.assertEqual(salon.get_staff_options(self.db), ["Alle", "Jessi", "Sven"])
        self.assertEqual(salon._normalize_staff_name("Ute", default="Jessi", db=self.db), "Jessi")

    def test_historical_staff_name_is_preserved_but_neutral_in_the_ui(self):
        self.assertEqual(salon.staff_display_name("Ute"), "Ehemalige Mitarbeiterin")


if __name__ == "__main__":
    unittest.main()
