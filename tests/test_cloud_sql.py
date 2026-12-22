import unittest

from retail_elt.cloud import copy_sql


class CloudSQLSafetyTest(unittest.TestCase):
    def test_copy_sql_uses_validated_entity_and_date(self):
        sql = copy_sql("returns", "2026-01-01")
        self.assertIn("RETAIL.RAW.RETURNS",sql)
        self.assertIn("/returns/date=2026-01-01/",sql)
        self.assertIn("ON_ERROR=ABORT_STATEMENT",sql)
        for entity,day in [("sales; DROP TABLE RAW.SALES;", "2026-01-01"), ("sales", "2026-01-01\nSELECT 1")]:
            with self.assertRaises(ValueError):
                copy_sql(entity,day)


if __name__ == "__main__":
    unittest.main()
