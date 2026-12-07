"""Pure sequential features; history is newest-first and excludes current event."""
from statistics import mean, stdev

WINDOW = 20
MIN_BASELINE = 10
Z_THRESHOLD = 3.0


def calculate_metrics(price, history):
    previous_prices = [row[0] for row in history[:WINDOW-1]]
    previous_returns = [row[1] for row in history[:WINDOW] if row[1] is not None]
    current_return = (price / history[0][0] - 1) * 100 if history else None
    baseline_mean = mean(previous_returns) if previous_returns else None
    baseline_std = stdev(previous_returns) if len(previous_returns) >= 2 else None
    z_score = None
    if current_return is not None and len(previous_returns) >= MIN_BASELINE and baseline_std and baseline_std > 1e-9:
        z_score = (current_return - baseline_mean) / baseline_std
    return {
        'return_pct': current_return,
        'rolling_avg_price': mean([price] + previous_prices),
        'baseline_return_mean': baseline_mean,
        'baseline_return_std': baseline_std,
        'baseline_count': len(previous_returns),
        'z_score': z_score,
        'is_anomaly': z_score is not None and abs(z_score) >= Z_THRESHOLD,
    }
