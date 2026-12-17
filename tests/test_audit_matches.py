import unittest

from scripts.audit_matches import audit, summary_query


class FakeCursor:
    def __init__(self):
        self.queries = []
        self.description = []
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, query):
        self.queries.append(query)
        if "information_schema.columns" in query:
            self.result = [("url",), ("applywizz_id",), ("posted_at",)]
        elif "duplicate_pairs" in query:
            self.result = [(2,)]
        else:
            self.description = [("total_rows",), ("missing_url",), ("missing_applywizz_id",), ("missing_posted_at",)]
            self.result = [(100, 0, 0, 7)]

    def fetchall(self):
        return self.result

    def fetchone(self):
        return self.result[0]


class FakeConnection:
    def __init__(self):
        self.cursor_instance = FakeCursor()
        self.readonly = None
        self.rolled_back = False

    def set_session(self, readonly, autocommit):
        self.readonly = (readonly, autocommit)

    def cursor(self):
        return self.cursor_instance

    def rollback(self):
        self.rolled_back = True

    def commit(self):
        raise AssertionError("audit must not commit")


class AuditTests(unittest.TestCase):
    def test_audit_uses_read_only_transaction_and_aggregate_queries(self):
        connection = FakeConnection()
        report = audit(connection)

        self.assertEqual(connection.readonly, (True, False))
        self.assertTrue(connection.rolled_back)
        self.assertEqual(report["counts"]["total_rows"], 100)
        self.assertEqual(report["counts"]["missing_posted_at"], 7)
        self.assertEqual(report["counts"]["duplicate_pair_groups"], 2)
        self.assertTrue(all(query.lstrip().upper().startswith("SELECT ") for query in connection.cursor_instance.queries))
        self.assertNotIn("personal_email", str(report).lower())

    def test_summary_query_only_uses_columns_found_in_schema(self):
        query = summary_query({"url", "posted_at"})
        self.assertIn("missing_url", query)
        self.assertIn("missing_posted_at", query)
        self.assertNotIn("missing_company", query)


if __name__ == "__main__":
    unittest.main()
