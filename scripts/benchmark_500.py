"""Benchmark asynchrone RailMaroc Polyglotte (500 acheteurs simultanés & Cache-Aside).

Test A — Concurrence & Anti-surréservation :
  Envoie 500 requêtes concurrentes (asyncio + httpx) sur le MÊME siège (ou un
  petit lot de sièges) et sur deux tronçons qui se chevauchent :
    - Tanger Ville [1] -> Casa Voyageurs [4]  => segment_range [1, 4)
    - Rabat Agdal  [3] -> Marrakech      [5]  => segment_range [3, 5)
  Vérifie ensuite directement dans PostgreSQL qu'il existe STRICTEMENT 0 doublon
  (aucune paire de réservations confirmées dont segment_range && se chevauche).

Test B — Gain du cache Redis (Cache-Aside) :
  Compare 1 000 appels GET /trains/{id}/availability avec use_cache=false vs
  use_cache=true et affiche le facteur d'accélération + percentiles p50/p95/p99.

Exécution :
  docker compose exec api python scripts/benchmark_500.py
  Options utiles :
    --buyers 500
    --avail-requests 1000
    --seat-pool 1
    --skip-redis-lock   (prouve que la contrainte SQL GiST bloque seule les 499 conflits)
"""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import statistics
import time
from collections import Counter

import httpx
import psycopg
from dotenv import load_dotenv

load_dotenv()


def percentile(values: list[float], pct: float) -> float:
    """Calcule un percentile linéaire (p50, p95, p99) en millisecondes."""
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = (len(ordered) - 1) * (pct / 100.0)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    weight = rank - low
    return ordered[low] * (1.0 - weight) + ordered[high] * weight


def get_dsn() -> str:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "railmaroc_ticketing")
    user = os.getenv("POSTGRES_USER", "railmaroc_user")
    password = os.getenv("POSTGRES_PASSWORD", "railmaroc_secret_password")
    return f"host={host} port={port} dbname={db} user={user} password={password}"


def resolve_test_target(seat_pool_size: int) -> tuple[int, list[int]]:
    """Sélectionne le train corridor AB-2001 (5 arrêts) et les sièges cibles."""
    with psycopg.connect(get_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT train_id FROM trains WHERE code = 'AB-2001';")
            row = cur.fetchone()
            if row is None:
                raise RuntimeError("Train AB-2001 introuvable. Exécutez scripts/seed.py d'abord.")
            train_id = int(row[0])

            cur.execute(
                """
                SELECT s.seat_id
                FROM seats s
                WHERE s.train_id = %s
                ORDER BY s.seat_id
                LIMIT %s;
                """,
                (train_id, seat_pool_size),
            )
            seat_ids = [int(r[0]) for r in cur.fetchall()]
            if not seat_ids:
                raise RuntimeError("Aucun siège disponible. Exécutez scripts/seed.py d'abord.")
            return train_id, seat_ids


def cleanup_previous_test_bookings(train_id: int, seat_ids: list[int]) -> None:
    """Nettoie uniquement les réservations de benchmark sur les sièges cibles."""
    with psycopg.connect(get_dsn()) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM bookings
                    WHERE train_id = %s
                      AND seat_id = ANY(%s)
                      AND lock_token IS NOT NULL;
                    """,
                    (train_id, seat_ids),
                )


def verify_zero_overlaps_in_postgres(train_id: int, seat_ids: list[int]) -> tuple[int, int]:
    """Vérifie mathématiquement dans PostgreSQL le nombre de commits et de doublons."""
    with psycopg.connect(get_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM bookings
                WHERE train_id = %s
                  AND seat_id = ANY(%s)
                  AND status = 'CONFIRMED';
                """,
                (train_id, seat_ids),
            )
            confirmed_rows = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COUNT(*)
                FROM bookings b1
                JOIN bookings b2
                  ON b1.booking_id < b2.booking_id
                 AND b1.train_id = b2.train_id
                 AND b1.seat_id = b2.seat_id
                 AND b1.status = 'CONFIRMED'
                 AND b2.status = 'CONFIRMED'
                 AND b1.segment_range && b2.segment_range
                WHERE b1.train_id = %s
                  AND b1.seat_id = ANY(%s);
                """,
                (train_id, seat_ids),
            )
            overlap_count = int(cur.fetchone()[0])
            return confirmed_rows, overlap_count


async def run_test_a_concurrency(
    client: httpx.AsyncClient,
    base_url: str,
    train_id: int,
    seat_ids: list[int],
    buyers: int,
    payment_delay_ms: int,
    skip_redis_lock: bool,
) -> None:
    """Lance N acheteurs simultanés visant les mêmes sièges sur des tronçons chevauchants."""
    print("\n" + "=" * 74)
    mode_label = "SANS verrou Redis (test contrainte SQL GiST pure)" if skip_redis_lock else "AVEC verrou Redis Lua + filet SQL GiST"
    print(f"TEST A — Concurrence : {buyers} acheteurs simultanés | {mode_label}")
    print(f"Train ID={train_id} | Lot de sièges={seat_ids} | Tronçons=[1,4) et [3,5)")
    print("=" * 74)

    cleanup_previous_test_bookings(train_id, seat_ids)

    # Barrière de départ pour maximiser le choc de concurrence réel
    start_barrier = asyncio.Event()
    outcomes: Counter[str] = Counter()
    latencies_ms: list[float] = []

    async def buyer_task(idx: int) -> None:
        seat_id = seat_ids[idx % len(seat_ids)]
        # Alternance entre deux trajets qui se chevauchent sur [3, 4) (Rabat -> Casa)
        from_order, to_order = (1, 4) if (idx % 2 == 0) else (3, 5)
        payload = {
            "train_id": train_id,
            "seat_id": seat_id,
            "from_order": from_order,
            "to_order": to_order,
            "customer_email": f"buyer_{idx}@bench.railmaroc.ma",
            "customer_name": f"Acheteur Bench {idx}",
            "payment_method": "CARD",
            "payment_delay_ms": payment_delay_ms,
            "skip_redis_lock": skip_redis_lock,
        }
        await start_barrier.wait()
        t0 = time.perf_counter()
        try:
            resp = await client.post(f"{base_url}/bookings/direct", json=payload)
            elapsed = (time.perf_counter() - t0) * 1000.0
            latencies_ms.append(elapsed)

            if resp.status_code == 201:
                outcomes["CONFIRMED_201"] += 1
            elif resp.status_code == 409:
                body = resp.json()
                outcomes[body.get("error_code", "CONFLICT_409")] += 1
            else:
                outcomes[f"HTTP_{resp.status_code}"] += 1
        except Exception as exc:  # pragma: no cover - diagnostic réseau
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            outcomes[f"EXC_{type(exc).__name__}"] += 1

    tasks = [asyncio.create_task(buyer_task(i)) for i in range(buyers)]
    await asyncio.sleep(0.1)
    wall_start = time.perf_counter()
    start_barrier.set()
    await asyncio.gather(*tasks)
    wall_ms = (time.perf_counter() - wall_start) * 1000.0

    confirmed_sql, overlaps_sql = verify_zero_overlaps_in_postgres(train_id, seat_ids)

    print(f"Temps mural total                 : {wall_ms:.1f} ms")
    print(f"Réservations confirmées (HTTP 201): {outcomes['CONFIRMED_201']}")
    print(f"Refusés par verrou Redis (409)    : {outcomes['REDIS_LOCK_CONFLICT']}")
    print(f"Refusés par contrainte SQL (409)  : {outcomes['SQL_EXCLUSION_VIOLATION']}")
    other_total = sum(
        count
        for key, count in outcomes.items()
        if key not in {"CONFIRMED_201", "REDIS_LOCK_CONFLICT", "SQL_EXCLUSION_VIOLATION"}
    )
    print(f"Autres codes / erreurs            : {other_total}")
    if other_total > 0:
        for key, count in outcomes.items():
            if key not in {"CONFIRMED_201", "REDIS_LOCK_CONFLICT", "SQL_EXCLUSION_VIOLATION"}:
                print(f"   - {key}: {count}")
    print(
        f"Latences client (ms)              : "
        f"p50={percentile(latencies_ms, 50):.1f} | "
        f"p95={percentile(latencies_ms, 95):.1f} | "
        f"p99={percentile(latencies_ms, 99):.1f}"
    )
    print("-" * 74)
    print(f"Audit PostgreSQL (lignes CONFIRMED)    : {confirmed_sql}")
    print(f"Audit PostgreSQL (paires qui chevauchent): {overlaps_sql}")
    if overlaps_sql == 0:
        print("RÉSULTAT : SUCCÈS ABSOLU — 0 surréservation détectée en base.")
    else:
        print("RÉSULTAT : ÉCHEC CRITIQUE — doublons détectés !")


async def run_test_b_cache_speedup(
    client: httpx.AsyncClient,
    base_url: str,
    train_id: int,
    total_requests: int,
    concurrency: int,
) -> None:
    """Compare N requêtes de disponibilité sans cache vs avec Cache-Aside Redis."""
    print("\n" + "=" * 74)
    print(f"TEST B — Performance du cache Redis ({total_requests} requêtes, concurrence={concurrency})")
    print("=" * 74)

    async def execute_batch(use_cache: bool) -> tuple[list[float], float, int]:
        sem = asyncio.Semaphore(concurrency)
        latencies: list[float] = []
        cache_hits = 0
        url = f"{base_url}/trains/{train_id}/availability"
        params = {"from_order": 1, "to_order": 4, "use_cache": str(use_cache).lower()}

        async def fetch_once() -> None:
            nonlocal cache_hits
            async with sem:
                t0 = time.perf_counter()
                resp = await client.get(url, params=params)
                elapsed = (time.perf_counter() - t0) * 1000.0
                latencies.append(elapsed)
                if resp.status_code == 200 and resp.json().get("cache_hit") is True:
                    cache_hits += 1

        # Warmup unique pour la passe avec cache
        if use_cache:
            await client.get(url, params=params)

        t_wall = time.perf_counter()
        await asyncio.gather(*(fetch_once() for _ in range(total_requests)))
        wall_ms = (time.perf_counter() - t_wall) * 1000.0
        return latencies, wall_ms, cache_hits

    sql_latencies, sql_wall_ms, _ = await execute_batch(use_cache=False)
    cache_latencies, cache_wall_ms, cache_hits = await execute_batch(use_cache=True)

    sql_mean = statistics.mean(sql_latencies)
    cache_mean = statistics.mean(cache_latencies)
    speedup_mean = sql_mean / cache_mean if cache_mean > 0 else 0.0
    speedup_wall = sql_wall_ms / cache_wall_ms if cache_wall_ms > 0 else 0.0

    print(
        f"SQL direct (use_cache=false) : wall={sql_wall_ms:.1f} ms | "
        f"moy={sql_mean:.2f} ms | p50={percentile(sql_latencies, 50):.2f} | "
        f"p95={percentile(sql_latencies, 95):.2f} | p99={percentile(sql_latencies, 99):.2f}"
    )
    print(
        f"Redis cache (use_cache=true) : wall={cache_wall_ms:.1f} ms | "
        f"moy={cache_mean:.2f} ms | p50={percentile(cache_latencies, 50):.2f} | "
        f"p95={percentile(cache_latencies, 95):.2f} | p99={percentile(cache_latencies, 99):.2f} | "
        f"hits={cache_hits}/{total_requests}"
    )
    print("-" * 74)
    print(f"Facteur d'accélération (latence moyenne) : x{speedup_mean:.2f}")
    print(f"Facteur d'accélération (débit global)    : x{speedup_wall:.2f}")
    print(f"Débit SQL direct   : {total_requests / (sql_wall_ms / 1000.0):.0f} req/s")
    print(f"Débit Cache Redis  : {total_requests / (cache_wall_ms / 1000.0):.0f} req/s")


async def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark RailMaroc Polyglotte (PostgreSQL + Redis)")
    parser.add_argument("--base-url", default=os.getenv("API_BASE_URL", "http://localhost:8000"))
    parser.add_argument("--buyers", type=int, default=500, help="Nombre d'acheteurs simultanés (Test A)")
    parser.add_argument("--seat-pool", type=int, default=1, help="Nombre de sièges visés (1 = pire cas)")
    parser.add_argument("--payment-delay-ms", type=int, default=120, help="Latence paiement simulée (ms)")
    parser.add_argument("--avail-requests", type=int, default=1000, help="Requêtes par passe (Test B)")
    parser.add_argument("--concurrency", type=int, default=50, help="Concurrence du Test B")
    parser.add_argument("--skip-redis-lock", action="store_true", help="Désactive Redis pour tester GiST seul")
    args = parser.parse_args()

    train_id, seat_ids = resolve_test_target(args.seat_pool)
    limits = httpx.Limits(max_connections=args.buyers + 50, max_keepalive_connections=200)
    timeout = httpx.Timeout(30.0, connect=10.0)

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        health = await client.get(f"{args.base_url}/health")
        health.raise_for_status()
        print("Health check API :", health.json())

        await run_test_a_concurrency(
            client=client,
            base_url=args.base_url,
            train_id=train_id,
            seat_ids=seat_ids,
            buyers=args.buyers,
            payment_delay_ms=args.payment_delay_ms,
            skip_redis_lock=args.skip_redis_lock,
        )

        await run_test_b_cache_speedup(
            client=client,
            base_url=args.base_url,
            train_id=train_id,
            total_requests=args.avail_requests,
            concurrency=args.concurrency,
        )


if __name__ == "__main__":
    asyncio.run(main())
