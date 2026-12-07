"""Synthetic, stateful stock trading events; no live financial data."""
from datetime import datetime, timezone
import math
import random
import uuid

# Arbitrary simulation starting prices, not current quotes.
ASSETS = {
    'AAPL': ('Technology', 185.0, 0.0014, 'NASDAQ'),
    'MSFT': ('Technology', 420.0, 0.0012, 'NASDAQ'),
    'NVDA': ('Technology', 130.0, 0.0022, 'NASDAQ'),
    'JPM': ('Financials', 215.0, 0.0011, 'NYSE'),
    'XOM': ('Energy', 110.0, 0.0015, 'NYSE'),
}

class MarketGenerator:
    def __init__(self, seed=None):
        self.rng = random.Random(seed)
        self.prices = {s: v[1] for s, v in ASSETS.items()}

    def next_event(self):
        symbol = self.rng.choices(list(ASSETS), weights=[24, 22, 24, 15, 15])[0]
        sector, _, volatility, exchange = ASSETS[symbol]
        shock = self.rng.random() < 0.025
        change = self.rng.gauss(0, volatility)
        if shock:
            change += self.rng.choice([-1, 1]) * self.rng.uniform(0.015, 0.04)
        price = round(max(0.01, self.prices[symbol] * math.exp(change)), 2)
        self.prices[symbol] = price
        quantity = min(20000, max(1, round(self.rng.lognormvariate(4.6, 0.95) * (3 if shock else 1))))
        return {
            'event_id': str(uuid.uuid4()),
            'event_time': datetime.now(timezone.utc).isoformat(),
            'symbol': symbol, 'sector': sector, 'price': price,
            'quantity': quantity, 'side': self.rng.choice(['BUY', 'SELL']),
            'exchange': exchange,
        }
