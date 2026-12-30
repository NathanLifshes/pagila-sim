"""Tests for Zipfian (skewed) vs Uniform discrete sampling."""

import random
from collections import Counter

from pagila_sim.sampler import DiscreteSampler


def test_skewed_sampler_creates_hotspots() -> None:
    items = list(range(1, 201))
    sampler = DiscreteSampler(items, zipf_exponent=1.25, seed=99)
    rng = random.Random(123)

    counts = Counter(sampler.sample("skewed", rng) for _ in range(5000))
    top_20_hits = sum(c for _, c in counts.most_common(20))
    # Top 10% of items should receive well over half of all traffic under Zipf(1.25)
    assert top_20_hits / 5000 > 0.55


def test_uniform_sampler_spreads_evenly() -> None:
    items = list(range(1, 51))
    sampler = DiscreteSampler(items, zipf_exponent=1.25, seed=99)
    rng = random.Random(123)

    counts = Counter(sampler.sample("uniform", rng) for _ in range(5000))
    top_5_hits = sum(c for _, c in counts.most_common(5))
    # Top 10% of items should stay close to ~10-15% under uniform random
    assert top_5_hits / 5000 < 0.20
