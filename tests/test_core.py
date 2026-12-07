import unittest
from datetime import datetime
from generator import MarketGenerator, ASSETS
from metrics import calculate_metrics

class CoreTests(unittest.TestCase):
    def test_event_contract(self):
        g = MarketGenerator(seed=123)
        events = [g.next_event() for _ in range(400)]
        self.assertEqual(len({e['event_id'] for e in events}), 400)
        self.assertEqual(set(events[0]), {'event_id','event_time','symbol','sector','price','quantity','side','exchange'})
        for e in events:
            self.assertIn(e['symbol'], ASSETS)
            self.assertGreater(e['price'], 0)
            self.assertGreater(e['quantity'], 0)
            self.assertIsNotNone(datetime.fromisoformat(e['event_time']).tzinfo)
    def test_first_event(self):
        r = calculate_metrics(100, [])
        self.assertIsNone(r['return_pct'])
        self.assertEqual(r['rolling_avg_price'], 100)
        self.assertFalse(r['is_anomaly'])
    def test_alert_no_lookahead(self):
        history = [(100, 0.1 if i % 2 else -0.1) for i in range(20)]
        normal = calculate_metrics(100.05, history)
        unusual = calculate_metrics(105, history)
        self.assertFalse(normal['is_anomaly'])
        self.assertTrue(unusual['is_anomaly'])
        self.assertEqual(unusual['baseline_count'], 20)
        self.assertAlmostEqual(unusual['rolling_avg_price'], 100.25)
        self.assertEqual(normal['baseline_return_std'], unusual['baseline_return_std'])
    def test_warmup_and_zero_variance(self):
        self.assertIsNone(calculate_metrics(105, [(100, .1)] * 5)['z_score'])
        self.assertIsNone(calculate_metrics(105, [(100, .1)] * 20)['z_score'])

if __name__ == '__main__':
    unittest.main()
