"""Zipfian (skewed) and uniform samplers seeded from live Pagila reference IDs."""

from __future__ import annotations

import bisect
import random
from dataclasses import dataclass
from typing import TYPE_CHECKING, Generic, Literal, Sequence, TypeVar

if TYPE_CHECKING:
    from psycopg import AsyncConnection

T = TypeVar("T")


class DiscreteSampler(Generic[T]):
    """Samples elements using either a Zipfian hotspot distribution or uniform distribution."""

    def __init__(
        self,
        items: Sequence[T],
        *,
        zipf_exponent: float = 1.15,
        seed: int | None = None,
    ) -> None:
        if not items:
            raise ValueError("DiscreteSampler requires at least one item.")
        self._items: list[T] = list(items)
        self._zipf_exponent: float = 1.15
        self._cdf: list[float] = []
        # Shuffle ranking once so hotspots are realistic rather than clustered at IDs 1..20.
        rng = random.Random(seed if seed is not None else 42)
        self._ranked: list[T] = list(items)
        rng.shuffle(self._ranked)
        self.set_exponent(zipf_exponent)

    @property
    def size(self) -> int:
        return len(self._items)

    def set_exponent(self, exponent: float) -> None:
        s = max(1.01, float(exponent))
        if self._cdf and abs(s - self._zipf_exponent) < 1e-6:
            return
        self._zipf_exponent = s
        n = len(self._ranked)
        weights = [1.0 / ((rank + 1) ** s) for rank in range(n)]
        total = sum(weights)
        cdf: list[float] = []
        running = 0.0
        for w in weights:
            running += w / total
            cdf.append(running)
        cdf[-1] = 1.0
        self._cdf = cdf

    def sample(
        self,
        distribution: Literal["skewed", "uniform"] = "skewed",
        rng: random.Random | None = None,
    ) -> T:
        r = rng or random
        if distribution == "uniform" or len(self._ranked) == 1:
            return r.choice(self._items)
        u = r.random()
        idx = bisect.bisect_left(self._cdf, u)
        if idx >= len(self._ranked):
            idx = len(self._ranked) - 1
        return self._ranked[idx]


@dataclass
class PagilaCatalog:
    """In-memory snapshot of valid Pagila IDs and search terms loaded before a run."""

    film_ids: DiscreteSampler[int]
    customer_ids: DiscreteSampler[int]
    inventory_ids: DiscreteSampler[int]
    staff_by_store: dict[int, list[int]]
    all_staff_ids: list[int]
    category_names: DiscreteSampler[str]
    actor_last_names: DiscreteSampler[str]
    search_terms: DiscreteSampler[str]

    def set_zipf_exponent(self, exponent: float) -> None:
        self.film_ids.set_exponent(exponent)
        self.customer_ids.set_exponent(exponent)
        self.inventory_ids.set_exponent(exponent)
        self.category_names.set_exponent(exponent)
        self.actor_last_names.set_exponent(exponent)
        self.search_terms.set_exponent(exponent)

    def pick_staff_for_store(self, store_id: int, rng: random.Random) -> int:
        staff = self.staff_by_store.get(store_id)
        if staff:
            return rng.choice(staff)
        return rng.choice(self.all_staff_ids)


async def load_pagila_catalog(
    conn: AsyncConnection,
    *,
    zipf_exponent: float = 1.15,
) -> PagilaCatalog:
    """Query Pagila reference tables once at run startup to seed realistic samplers."""
    async with conn.cursor() as cur:
        await cur.execute("SELECT film_id FROM public.film ORDER BY film_id")
        film_ids = [r[0] for r in await cur.fetchall()]

        await cur.execute("SELECT customer_id FROM public.customer ORDER BY customer_id")
        customer_ids = [r[0] for r in await cur.fetchall()]

        await cur.execute("SELECT inventory_id FROM public.inventory ORDER BY inventory_id")
        inventory_ids = [r[0] for r in await cur.fetchall()]

        await cur.execute("SELECT staff_id, store_id FROM public.staff ORDER BY staff_id")
        staff_rows = await cur.fetchall()
        staff_by_store: dict[int, list[int]] = {}
        all_staff_ids: list[int] = []
        for staff_id, store_id in staff_rows:
            all_staff_ids.append(staff_id)
            staff_by_store.setdefault(store_id, []).append(staff_id)

        await cur.execute("SELECT name FROM public.category ORDER BY name")
        category_names = [r[0] for r in await cur.fetchall()]

        await cur.execute(
            "SELECT DISTINCT last_name FROM public.actor ORDER BY last_name"
        )
        actor_last_names = [r[0] for r in await cur.fetchall()]

        await cur.execute("SELECT title FROM public.film LIMIT 400")
        words: set[str] = set()
        for (title,) in await cur.fetchall():
            for token in title.split():
                clean = "".join(ch for ch in token if ch.isalpha())
                if len(clean) >= 4:
                    words.add(clean.lower())
        search_terms = sorted(words) or ["action", "drama", "dinosaur", "love"]

    if not film_ids or not customer_ids or not inventory_ids or not all_staff_ids:
        raise RuntimeError(
            "Pagila reference tables appear empty (film, customer, inventory, or staff)."
        )

    return PagilaCatalog(
        film_ids=DiscreteSampler(film_ids, zipf_exponent=zipf_exponent, seed=101),
        customer_ids=DiscreteSampler(customer_ids, zipf_exponent=zipf_exponent, seed=202),
        inventory_ids=DiscreteSampler(inventory_ids, zipf_exponent=zipf_exponent, seed=303),
        staff_by_store=staff_by_store,
        all_staff_ids=all_staff_ids,
        category_names=DiscreteSampler(category_names, zipf_exponent=zipf_exponent, seed=404),
        actor_last_names=DiscreteSampler(actor_last_names, zipf_exponent=zipf_exponent, seed=505),
        search_terms=DiscreteSampler(search_terms, zipf_exponent=zipf_exponent, seed=606),
    )
