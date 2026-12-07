import unittest
from collections import defaultdict, deque
from generator import MarketGenerator, ASSETS
from metrics import calculate_metrics, WINDOW


class SequentialSimulationTests(unittest.TestCase):
    def test_3000_events_in_order(self):
        source = MarketGenerator(seed=7)
        histories = defaultdict(lambda: deque(maxlen=WINDOW))
        counts = defaultdict(int)
        seen = set()
        alerts = 0
        for _ in range(3000):
            event = source.next_event()
            symbol = event['symbol']
            history = histories[symbol]
            result = calculate_metrics(event['price'], list(history))
            self.assertNotIn(event['event_id'], seen)
            seen.add(event['event_id'])
            self.assertGreater(event['price'], 0)
            self.assertGreater(event['quantity'], 0)
            self.assertLessEqual(result['baseline_count'], WINDOW)
            if history:
                self.assertAlmostEqual(result['return_pct'], (event['price']/history[0][0]-1)*100)
            else:
                self.assertIsNone(result['return_pct'])
            if result['is_anomaly']:
                self.assertGreaterEqual(abs(result['z_score']), 3)
                alerts += 1
            history.appendleft((event['price'], result['return_pct']))
            counts[symbol] += 1
        self.assertEqual(set(counts), set(ASSETS))
        self.assertGreater(alerts, 0)
        self.assertTrue(all(n > 20 for n in counts.values()))

if __name__ == '__main__':
    unittest.main()
