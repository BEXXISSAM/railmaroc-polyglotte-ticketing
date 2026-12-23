# RailMaroc Polyglotte — Billetterie Ferroviaire (PostgreSQL 16 + Redis 7 + FastAPI)

Projet universitaire complet et exécutable de billetterie ferroviaire inspiré du réseau ferroviaire marocain (Al Boraq, Atlas, TNR), illustrant une **architecture polyglotte** robuste contre les conditions de course et la surréservation.

---

## 1. Architecture & Répartition des Rôles

```text
                    ┌──────────────────────────────┐
                    │   Clients / Benchmark 500    │
                    │     (HTTP / asyncio httpx)   │
                    └──────────────┬───────────────┘
                                   │
                                   ▼
                    ┌──────────────────────────────┐
                    │       FastAPI (Python 3.12)  │
                    │  psycopg_pool  +  redis-py   │
                    └──────┬────────────────┬──────┘
                           │                │
         Verrous Lua + Cache-Aside          │   Transactions ACID + GiST
                           ▼                ▼
             ┌──────────────────┐   ┌───────────────────────┐
             │     Redis 7      │   │     PostgreSQL 16     │
             │  SET NX EX 120   │   │  btree_gist + int4range│
             │  Scripts Lua     │   │  EXCLUDE USING gist   │
             │  TTL Cache-Aside │   │  Source de vérité     │
             └──────────────────┘   └───────────────────────┘
```

### Justification SQL vs NoSQL

| Besoin métier | Composant choisi | Raison technique |
| :--- | :--- | :--- |
| Intégrité absolue des billets et paiements | **PostgreSQL 16** | Transactions ACID, clés étrangères, contrainte `EXCLUDE USING gist` impossible à contourner. |
| Anti-surréservation sur tronçons qui se chevauchent | **PostgreSQL 16** | Type natif `int4range(from_order, to_order, '[)')` et opérateur de chevauchement `&&` indexé par GiST. |
| Blocage temporaire du panier (120 s) | **Redis 7** | Latence sub-milliseconde en mémoire, TTL natif (`EX`), scripts Lua atomiques mono-threadés. |
| Lecture massive des disponibilités | **Redis 7** | Stratégie *Cache-Aside* avec index `avail_index:train:{id}` pour invalidation ciblée en `O(K)`. |

---

## 2. Modélisation des Tronçons Semi-Ouverts `[from_order, to_order)`

Un train possède $N$ gares ordonnées ($1, 2, \dots, N$). Une réservation entre l'arrêt $A$ et l'arrêt $B$ ($A < B$) occupe la colonne générée stockée :

```sql
segment_range int4range GENERATED ALWAYS AS (int4range(from_order, to_order, '[)')) STORED
```

- **Tanger Ville [1] → Rabat Agdal [3]** génère `[1, 3)` (couvre `[1, 2)` et `[2, 3)`).
- **Rabat Agdal [3] → Casa Voyageurs [4]** génère `[3, 4)` → `[1, 3) && [3, 4)` vaut **`FALSE`** (le siège est libre !).
- **Kénitra [2] → Casa Voyageurs [4]** génère `[2, 4)` → `[1, 3) && [2, 4)` vaut **`TRUE`** → rejet immédiat par la contrainte `excl_no_overlapping_seat_booking` (`ExclusionViolation`).

Côté Redis, chaque tronçon unitaire possède sa clé canonique :

```text
lock:train:{train_id}:seat:{seat_id}:seg:{seg_start}
```

L'acquisition tout-ou-rien (`ACQUIRE_SEGMENTS_LOCK_LUA`) et la libération sécurisée (`RELEASE_SEGMENTS_LOCK_LUA`) s'exécutent dans des **scripts Lua atomiques** qui vérifient le `lock_token` avant tout `DEL`.

---

## 3. Lancement Rapide (Docker Compose)

```bash
# 1. Copier la configuration d'environnement
cp .env.example .env

# 2. Démarrer PostgreSQL 16, Redis 7 et FastAPI
docker compose up --build -d

# 3. Vérifier l'état de santé des services
curl http://localhost:8000/health

# 4. Peupler la base (11 gares, 15 trains, 200 sièges/train, tarifs)
docker compose exec api python scripts/seed.py

# 5. Lancer les benchmarks (500 acheteurs simultanés + 1 000 lectures cache)
docker compose exec api python scripts/benchmark_500.py
```

Documentation interactive Swagger : `http://localhost:8000/docs`

### Tester la contrainte PostgreSQL GiST seule (sans Redis)

```bash
docker compose exec api python scripts/benchmark_500.py --buyers 500 --skip-redis-lock
```

---

## 4. Endpoints FastAPI

| Méthode | Endpoint | Rôle |
| :--- | :--- | :--- |
| `GET` | `/health` | Vérifie la connexion et la latence PostgreSQL et Redis |
| `GET` | `/stations` | Liste les gares du réseau ferroviaire marocain |
| `GET` | `/trains` | Liste les 15 trains avec leurs arrêts ordonnés |
| `GET` | `/trains/{train_id}/availability?from_order=X&to_order=Y&use_cache=true` | Retourne les sièges libres (SQL + exclusion verrous Redis `MGET`), `cache_hit` et temps d'exécution en ms |
| `POST` | `/bookings/lock` | Pose un verrou Redis atomique multi-tronçons et retourne `lock_token` |
| `POST` | `/bookings/confirm` | Vérifie le token, simule le paiement, commit ACID SQL, invalide le cache et libère via Lua |
| `POST` | `/bookings/direct` | Enchaîne tout le pipeline en un seul appel (utilisé par le benchmark) |

---

## 5. Résultats Attendus du Benchmark

### Test A — 500 acheteurs simultanés sur 1 siège (`[1,4)` et `[3,5)`)

- **Avec Redis Lua + PostgreSQL GiST** :
  - `CONFIRMED_201` : **1**
  - `REDIS_LOCK_CONFLICT` (HTTP 409) : **499**
  - `SQL_EXCLUSION_VIOLATION` : **0** (Redis absorbe 100 % du pic avant même de solliciter la base SQL)
  - Doublons en base PostgreSQL : **0**
- **Avec `--skip-redis-lock` (filet SQL seul)** :
  - `CONFIRMED_201` : **1**
  - `SQL_EXCLUSION_VIOLATION` (HTTP 409) : **499**
  - Doublons en base PostgreSQL : **0**

### Test B — 1 000 requêtes de disponibilité (`use_cache=false` vs `true`)

- Facteur d'accélération typique sur une instance locale : **×2 à ×6** sur la latence moyenne et le débit global, grâce au contournement de l'agrégation SQL `JOIN segment_fares` + `NOT EXISTS` à chaque lecture.

---

## 6. Limites Connues & Pistes de Production

1. **Redis mono-nœud** : En production, un basculement Sentinel ou Cluster peut perdre un verrou non répliqué de façon asynchrone. La contrainte d'exclusion GiST PostgreSQL reste donc indispensable comme arbitre final (*defense in depth*).
2. **Idempotence des paiements** : Un délai réseau entre la capture monétique (CMI) et le `COMMIT` SQL exige une clé d'idempotence persistée ainsi qu'un mécanisme de réconciliation / remboursement compensatoire.
3. **Cache Stampede** : Lors de l'expiration simultanée d'une clé très populaire (`avail:train:1:from:1:to:4`), l'ajout d'un verrou *single-flight* ou d'un renouvellement probabiliste évite de frapper PostgreSQL en rafale.
4. **Invalidation transactionnelle** : L'invalidation Redis s'exécute juste après le `COMMIT` ; le *Transactional Outbox Pattern* garantirait une invalidation même en cas de crash API entre le commit et l'appel Redis.
