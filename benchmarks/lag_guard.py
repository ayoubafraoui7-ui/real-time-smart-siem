"""Separate a single committed-offset spike from sustained lag."""


def lag_safe(samples, rate, confirm=False):
    last = samples[-1]
    lag = sum(last["lag"])
    if lag <= 22 * rate:
        return True
    if not confirm or lag >= 30 * rate or len(samples) < 2:
        return False
    previous = samples[-2]
    return ("lag" in previous and 0 < last["time"] - previous["time"] <= 6
            and sum(previous["lag"]) <= 22 * rate)
