import sqlite3
import unittest

import salon_karola_legacy as salon


class WhatsAppBookingBotTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.executescript(
            """
            CREATE TABLE whatsapp_bot_sessions (
                sender_phone TEXT PRIMARY KEY,
                state TEXT NOT NULL,
                requested_date TEXT,
                staff_name TEXT,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE whatsapp_booking_requests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_message_id TEXT UNIQUE,
                sender_phone TEXT NOT NULL,
                sender_name TEXT,
                requested_date TEXT NOT NULL,
                requested_time TEXT NOT NULL,
                staff_name TEXT,
                service_text TEXT,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        self.original_slots = salon.quick_free_slots_for_staff
        salon.quick_free_slots_for_staff = lambda _date, _staff, limit=5: ["10:00", "11:30"][:limit]

    def tearDown(self):
        salon.quick_free_slots_for_staff = self.original_slots
        self.db.close()

    def test_bot_creates_team_request_but_never_an_appointment(self):
        first_reply = salon.whatsapp_bot_reply(
            self.db, "491701234567", "Testkunde", "Termin 18.09.2099", "message-1"
        )
        self.assertIn("10:00", first_reply)

        second_reply = salon.whatsapp_bot_reply(
            self.db, "491701234567", "Testkunde", "10:00", "message-2"
        )
        request_row = self.db.execute("SELECT * FROM whatsapp_booking_requests").fetchone()

        self.assertIn("beim Salon-Team eingegangen", second_reply)
        self.assertEqual(request_row["requested_date"], "2099-09-18")
        self.assertEqual(request_row["requested_time"], "10:00")
        self.assertEqual(request_row["status"], "offen")
        self.assertIsNone(
            self.db.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'appointments'"
            ).fetchone()
        )

    def test_bot_rejects_time_that_is_no_longer_free(self):
        salon.whatsapp_bot_reply(self.db, "491701234567", "Testkunde", "Termin 18.09.2099", "message-3")
        reply = salon.whatsapp_bot_reply(self.db, "491701234567", "Testkunde", "12:00", "message-4")

        self.assertIn("nicht mehr frei", reply)
        self.assertIsNone(self.db.execute("SELECT * FROM whatsapp_booking_requests").fetchone())


if __name__ == "__main__":
    unittest.main()
