"""Core Pagila PG 18 OLTP operations.

Note on payment partitioning:
Checkout intentionally inserts payment_date = rental_date (clock_timestamp())
with ZERO auto-DDL. If the current month's partition does not exist in Pagila,
PostgreSQL raises CheckViolation (SQLSTATE 23514) and rolls back the transaction
cleanly as a realistic DBA exercise.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Literal

from pagila_sim.sampler import PagilaCatalog

if TYPE_CHECKING:
    from psycopg import AsyncConnection

OPERATION_NAMES = (
    "browse_films",
    "check_inventory",
    "checkout",
    "return_rental",
    "update_customer",
)


@dataclass(slots=True)
class OperationOutcome:
    """Artifacts produced by a single OLTP operation (used for checkout tracking)."""

    rental_id: int | None = None
    payment_id: int | None = None
    payment_date: datetime | None = None


async def op_browse_films(
    conn: AsyncConnection,
    catalog: PagilaCatalog,
    distribution: Literal["skewed", "uniform"],
    rng: random.Random,
) -> OperationOutcome:
    """Browse or search Pagila films via full-text, category, or actor join.

    Includes film.length_hours (PostgreSQL 18 VIRTUAL generated column).
    """
    variant = rng.random()
    async with conn.cursor() as cur:
        if variant < 0.45:
            term = catalog.search_terms.sample(distribution, rng)
            await cur.execute(
                """
                SELECT film_id, title, rating, rental_rate, length_hours
                FROM public.film
                WHERE fulltext @@ plainto_tsquery('english', %s)
                ORDER BY rental_rate ASC, film_id ASC
                LIMIT 20
                """,
                (term,),
            )
        elif variant < 0.78:
            category = catalog.category_names.sample(distribution, rng)
            await cur.execute(
                """
                SELECT f.film_id, f.title, f.rating, f.rental_rate, f.length_hours
                FROM public.film f
                JOIN public.film_category fc ON fc.film_id = f.film_id
                JOIN public.category c ON c.category_id = fc.category_id
                WHERE c.name = %s
                ORDER BY f.title ASC
                LIMIT 20
                """,
                (category,),
            )
        else:
            last_name = catalog.actor_last_names.sample(distribution, rng)
            await cur.execute(
                """
                SELECT f.film_id, f.title, f.release_year, f.rental_rate, f.length_hours
                FROM public.film f
                JOIN public.film_actor fa ON fa.film_id = f.film_id
                JOIN public.actor a ON a.actor_id = fa.actor_id
                WHERE a.last_name = %s
                ORDER BY f.film_id ASC
                LIMIT 20
                """,
                (last_name,),
            )
        await cur.fetchall()
    return OperationOutcome()


async def op_check_inventory(
    conn: AsyncConnection,
    catalog: PagilaCatalog,
    distribution: Literal["skewed", "uniform"],
    rng: random.Random,
) -> OperationOutcome:
    """Check copy counts and open rentals per store for a sampled film."""
    film_id = catalog.film_ids.sample(distribution, rng)
    async with conn.cursor() as cur:
        await cur.execute(
            """
            SELECT
                i.store_id,
                COUNT(DISTINCT i.inventory_id) AS total_copies,
                COUNT(DISTINCT i.inventory_id) FILTER (
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM public.rental r
                        WHERE r.inventory_id = i.inventory_id
                          AND r.return_date IS NULL
                    )
                ) AS available_copies
            FROM public.inventory i
            WHERE i.film_id = %s
            GROUP BY i.store_id
            ORDER BY i.store_id
            """,
            (film_id,),
        )
        await cur.fetchall()
    return OperationOutcome()


async def op_checkout(
    conn: AsyncConnection,
    catalog: PagilaCatalog,
    distribution: Literal["skewed", "uniform"],
    rng: random.Random,
) -> OperationOutcome:
    """Create a new rental + payment atomically using current real timestamp (clock_timestamp()).

    Lets PostgreSQL 18 generate uuidv7() defaults on rental.uuid and payment.uuid.
    Fails fast on missing payment partition without creating orphan rental rows.
    """
    inventory_id = catalog.inventory_ids.sample(distribution, rng)
    customer_id = catalog.customer_ids.sample(distribution, rng)

    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT i.store_id, f.rental_rate
                FROM public.inventory i
                JOIN public.film f ON f.film_id = i.film_id
                WHERE i.inventory_id = %s
                """,
                (inventory_id,),
            )
            inv_row = await cur.fetchone()
            if inv_row is None:
                return OperationOutcome()

            store_id, rental_rate = inv_row
            staff_id = catalog.pick_staff_for_store(store_id, rng)

            await cur.execute(
                """
                INSERT INTO public.rental (rental_date, inventory_id, customer_id, staff_id)
                VALUES (clock_timestamp(), %s, %s, %s)
                RETURNING rental_id, rental_date
                """,
                (inventory_id, customer_id, staff_id),
            )
            rental_id, rental_date = await cur.fetchone()

            await cur.execute(
                """
                INSERT INTO public.payment (customer_id, staff_id, rental_id, amount, payment_date)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING payment_id, payment_date
                """,
                (customer_id, staff_id, rental_id, rental_rate, rental_date),
            )
            payment_id, payment_date = await cur.fetchone()

    return OperationOutcome(
        rental_id=int(rental_id),
        payment_id=int(payment_id),
        payment_date=payment_date,
    )


async def op_return_rental(
    conn: AsyncConnection,
    catalog: PagilaCatalog,
    distribution: Literal["skewed", "uniform"],
    rng: random.Random,
) -> OperationOutcome:
    """Close an open rental by setting return_date = clock_timestamp()."""
    customer_id = catalog.customer_ids.sample(distribution, rng)

    async with conn.transaction():
        async with conn.cursor() as cur:
            # First try returning an open rental for the sampled customer.
            await cur.execute(
                """
                SELECT rental_id
                FROM public.rental
                WHERE customer_id = %s
                  AND return_date IS NULL
                ORDER BY rental_date DESC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """,
                (customer_id,),
            )
            row = await cur.fetchone()

            # Fallback to any recent open rental so returns stay active under load.
            if row is None:
                await cur.execute(
                    """
                    SELECT rental_id
                    FROM public.rental
                    WHERE return_date IS NULL
                    ORDER BY rental_date DESC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                    """
                )
                row = await cur.fetchone()

            if row is not None:
                await cur.execute(
                    """
                    UPDATE public.rental
                    SET return_date = clock_timestamp(),
                        last_update = clock_timestamp()
                    WHERE rental_id = %s
                    """,
                    (row[0],),
                )

    return OperationOutcome()


async def op_update_customer(
    conn: AsyncConnection,
    catalog: PagilaCatalog,
    distribution: Literal["skewed", "uniform"],
    rng: random.Random,
) -> OperationOutcome:
    """Update customer email + last_update (exercises HOT updates and dead-tuple churn)."""
    customer_id = catalog.customer_ids.sample(distribution, rng)
    tag = rng.randint(1000, 9999)

    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE public.customer
                SET email = lower(first_name || '.' || last_name || '+lab' || %s::text || '@sakilacustomer.org'),
                    last_update = clock_timestamp()
                WHERE customer_id = %s
                """,
                (tag, customer_id),
            )
    return OperationOutcome()


OPERATION_DISPATCH = {
    "browse_films": op_browse_films,
    "check_inventory": op_check_inventory,
    "checkout": op_checkout,
    "return_rental": op_return_rental,
    "update_customer": op_update_customer,
}
