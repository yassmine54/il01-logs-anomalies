import json
import re
import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone

from ingestion import generator as g
from shared.contract import PATTERN

START = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)


def parse(event):
    m = re.fullmatch(PATTERN, event["raw_line"])
    assert m, "ligne invalide : %r" % event["raw_line"]
    return m.groups()  # (timestamp, niveau, service, message)


def counts(events):
    total, errors = Counter(), Counter()
    for e in events:
        _, level, service, _ = parse(e)
        total[service] += 1
        errors[service] += level == "ERROR"
    return total, errors


class MakeEventTests(unittest.TestCase):
    def test_envelope_roundtrip_and_pattern(self):
        e = g.make_event("auth", "ERROR", "Invalid token", START, event_id="e002")
        self.assertEqual(e, {"event_id": "e002", "raw_line": "2026-12-10T10:00:00Z ERROR auth Invalid token"})
        self.assertEqual(json.loads(json.dumps(e)), e)
        self.assertEqual(set(e), {"event_id", "raw_line"})
        self.assertEqual(parse(e), ("2026-12-10T10:00:00Z", "ERROR", "auth", "Invalid token"))

    def test_timestamp_is_converted_to_utc(self):
        plus_two = timezone(timedelta(hours=2))
        e = g.make_event("auth", "INFO", "Login succeeded", datetime(2026, 12, 10, 12, 0, tzinfo=plus_two))
        self.assertTrue(e["raw_line"].startswith("2026-12-10T10:00:00Z "))

    def test_rejects_invalid_parameters(self):
        bad = [
            dict(service="billing", level="INFO", message="x", ts=START),
            dict(service="auth", level="DEBUG", message="x", ts=START),
            dict(service="auth", level="INFO", message="", ts=START),
            dict(service="auth", level="INFO", message="a\nb", ts=START),
            dict(service="auth", level="INFO", message="x", ts=datetime(2026, 12, 10, 10, 0)),  # sans fuseau
        ]
        for kwargs in bad:
            with self.subTest(**{k: str(v) for k, v in kwargs.items()}):
                with self.assertRaises(ValueError):
                    g.make_event(**kwargs)

    def test_new_ids_are_unique_and_retry_keeps_id_and_line(self):
        a = g.make_event("auth", "INFO", "Login succeeded", START)
        b = g.make_event("auth", "INFO", "Login succeeded", START)
        self.assertNotEqual(a["event_id"], b["event_id"])
        retry = g.make_event("auth", "INFO", "Login succeeded", START, event_id=a["event_id"])
        self.assertEqual(retry, a)


class GenerateMinuteTests(unittest.TestCase):
    def test_same_seed_reproduces_exactly(self):
        self.assertEqual(g.generate_minute(START, 7), g.generate_minute(START, 7))
        self.assertNotEqual(g.generate_minute(START, 7), g.generate_minute(START, 8))

    def test_lines_match_contract_and_stay_in_the_minute(self):
        events = g.generate_minute(START, 1)
        stamps = []
        for e in events:
            ts, level, service, _ = parse(e)
            self.assertIn(service, g.SERVICES)
            self.assertIn(level, g.LEVELS)
            stamps.append(ts)
            self.assertTrue(START.strftime("%Y-%m-%dT%H:%M:") <= ts[:17] <= START.strftime("%Y-%m-%dT%H:%M:") + "59Z")
        self.assertEqual(stamps, sorted(stamps))
        self.assertEqual(set(counts(events)[0]), set(g.SERVICES))

    def test_normal_volumes_match_baseline_ranges(self):
        for seed in range(40):
            total, errors = counts(g.generate_minute(START + timedelta(minutes=seed), seed))
            for service in g.SERVICES:
                self.assertTrue(15 <= total[service] <= 35, (seed, service, total[service]))
                self.assertTrue(0 <= errors[service] <= 3, (seed, service, errors[service]))

    def test_spike_payment_25_errors_out_of_30_and_others_normal(self):
        total, errors = counts(g.generate_minute(START, 3, mode="spike"))
        self.assertEqual((total["payment"], errors["payment"]), (30, 25))
        for service in ("auth", "catalog"):
            self.assertTrue(15 <= total[service] <= 35)
            self.assertTrue(0 <= errors[service] <= 3)

    def test_no_anomaly_label_in_messages_or_ids(self):
        for e in g.generate_minute(START, 3, mode="spike", run_id="r1"):
            blob = (e["raw_line"] + e["event_id"]).lower()
            for word in ("spike", "anomaly", "incident", "attack"):
                self.assertNotIn(word, blob)

    def test_ids_unique_within_and_across_minutes_and_runs(self):
        ids = []
        for minute in range(3):
            ids += [e["event_id"] for e in g.generate_minute(START + timedelta(minutes=minute), 5, run_id="runA")]
        ids += [e["event_id"] for e in g.generate_minute(START, 5, run_id="runB")]
        self.assertEqual(len(ids), len(set(ids)))

    def test_no_sensitive_data(self):
        for seed in range(10):
            for e in g.generate_minute(START, seed, mode="spike"):
                low = e["raw_line"].lower()
                for word in ("password", "secret", "token=", "@", "card number"):
                    self.assertNotIn(word, low)

    def test_rejects_unknown_mode_and_naive_start(self):
        with self.assertRaises(ValueError):
            g.generate_minute(START, 1, mode="replay")
        with self.assertRaises(ValueError):
            g.generate_minute(datetime(2026, 12, 10, 10, 0), 1)

    def test_mean_error_rate_is_close_to_baseline(self):
        rates = []
        for minute in range(120):
            total, errors = counts(g.generate_minute(START + timedelta(minutes=minute), 11))
            rates += [errors[s] / total[s] for s in g.SERVICES]
        mean = sum(rates) / len(rates)
        self.assertTrue(0.03 <= mean <= 0.09, mean)  # baseline des fixtures : environ 0.06


if __name__ == "__main__":
    unittest.main()
