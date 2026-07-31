import sqlite3
import unittest

import salon_karola_legacy as salon


class CustomerPhoneStorageTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.execute(
            """
            CREATE TABLE _Customers (
                _id INTEGER PRIMARY KEY,
                Customer_PersönlichesTelefon TEXT,
                Customer_PersoenlichesTelefon TEXT,
                Customer_Mobiltelefon TEXT
            )
            """
        )
        self.original_customer_columns = salon.customer_columns
        salon.customer_columns = lambda: {
            row[1] for row in self.db.execute("PRAGMA table_info(_Customers)")
        }

    def tearDown(self):
        salon.customer_columns = self.original_customer_columns
        self.db.close()

    def test_canonical_phone_column_is_used_for_new_values(self):
        phone_column = salon.customer_personal_phone_column()
        self.assertEqual(phone_column, "Customer_PersönlichesTelefon")

        self.db.execute(
            f'INSERT INTO _Customers ("{phone_column}", Customer_Mobiltelefon) VALUES (?, ?)',
            ("0341 123456", ""),
        )
        customer = self.db.execute("SELECT * FROM _Customers").fetchone()

        self.assertEqual(salon.customer_phone(customer), "0341 123456")

    def test_historical_phone_column_remains_readable(self):
        self.db.execute(
            """
            INSERT INTO _Customers (
                Customer_PersönlichesTelefon,
                Customer_PersoenlichesTelefon,
                Customer_Mobiltelefon
            )
            VALUES (?, ?, ?)
            """,
            ("", "0170 987654", ""),
        )
        phone_sql = salon.customer_personal_phone_reference()
        stored_phone = self.db.execute(
            f"SELECT {phone_sql} AS phone FROM _Customers"
        ).fetchone()["phone"]

        self.assertEqual(stored_phone, "0170 987654")


if __name__ == "__main__":
    unittest.main()
