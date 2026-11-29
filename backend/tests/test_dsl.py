import unittest
from datetime import datetime, timedelta, timezone

from app.dsl import DSLError, compile_query, evaluate, parse_dsl

TENANT = "11111111-1111-1111-1111-111111111111"
START = datetime(2026, 1, 1, tzinfo=timezone.utc)
END = START + timedelta(hours=1)


class TestDSL(unittest.TestCase):
    def test_simple_equality_is_parameterized(self):
        sql, params = compile_query(parse_dsl("level:ERROR"), TENANT, START, END, 10)
        self.assertIn("level = {p", sql)
        self.assertIn("ERROR", params.values())
        self.assertNotIn("ERROR", sql)

    def test_injection_attempt_stays_a_parameter(self):
        malicious = 'message~"x\\" OR 1=1 --"'
        sql, params = compile_query(parse_dsl(malicious), TENANT, START, END, 10)
        self.assertNotIn("OR 1=1", sql)
        self.assertTrue(any("OR 1=1" in str(v) for v in params.values()))

    def test_unknown_field_rejected(self):
        with self.assertRaises(DSLError):
            parse_dsl("password:secret")

    def test_invalid_level_rejected(self):
        with self.assertRaises(DSLError):
            parse_dsl("level:CRITICAL")

    def test_invalid_operator_for_ts_rejected(self):
        with self.assertRaises(DSLError):
            parse_dsl('ts~"yesterday"')

    def test_and_or_parentheses(self):
        node = parse_dsl("(level:ERROR OR level:FATAL) AND service:api")
        event = {"level": "ERROR", "service": "api", "message": "boom", "fields": {}}
        self.assertTrue(evaluate(node, event))
        event["service"] = "worker"
        self.assertFalse(evaluate(node, event))

    def test_message_contains_and_fields(self):
        node = parse_dsl('message~"timeout" AND fields.region:us-east')
        event = {"level": "WARN", "service": "api", "message": "Timeout calling db",
                 "fields": {"region": "us-east"}}
        self.assertTrue(evaluate(node, event))

    def test_relative_ts_compiles_to_interval(self):
        sql, _params = compile_query(parse_dsl("ts > now()-1h"), TENANT, START, END, 10)
        self.assertIn("INTERVAL 1 HOUR", sql)

    def test_tenant_is_always_scoped(self):
        sql, params = compile_query(parse_dsl("level:INFO"), TENANT, START, END, 10)
        self.assertIn("tenant_id = {", sql)
        self.assertIn(TENANT, params.values())

    def test_empty_dsl_matches_all(self):
        self.assertIsNone(parse_dsl(""))
        self.assertTrue(evaluate(None, {"level": "INFO"}))


if __name__ == "__main__":
    unittest.main()
