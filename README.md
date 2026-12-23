# 🚄 RailMaroc Polyglotte

**Billetterie ferroviaire à haute concurrence : un même siège vendu tronçon par tronçon, sans jamais être vendu deux fois.**

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Projet universitaire (module Bases de données NoSQL, Master Data & IA, INPT), inspiré du réseau ferroviaire marocain.

[Le problème](#-le-problème) · [Architecture](#-architecture) · [Démarrage](#-démarrage-rapide) · [API](#-api) · [Benchmarks](#-benchmarks) · [Limites](#-limites-connues)

---

## 🎯 Le problème

Sur un train à plusieurs arrêts, un siège peut servir à plusieurs voyageurs, à condition que leurs trajets ne se chevauchent pas :

```text
Arrêts          1 Tanger      2 Kénitra     3 Rabat       4 Casa        5 Marrakech
Voyageur A      ●───────────────────────────●                                          [1,3)  ✅
Voyageur B                                  ●───────────────────────────●              [3,4)  ✅
Voyageur C                    ●───────────────────────────●                            [2,4)  ❌ chevauche A et B
```

Le système doit le garantir même quand des centaines d'acheteurs visent le même siège au même instant.

## 💡 La solution : deux bases, deux rôles

| | PostgreSQL 16 | Redis 7 |
|---|---|---|
| **Rôle** | Source de vérité | Absorber la contention et les lectures |
| **Mécanisme** | `int4range` + `EXCLUDE USING gist` | Scripts Lua atomiques + *Cache-Aside* |
| **Garantit** | Aucune double réservation confirmée | Blocage temporaire du siège (120 s) |

Si un verrou Redis expire ou disparaît, PostgreSQL refuse quand même la seconde réservation.

## 🏗 Architecture

```mermaid
flowchart LR
    C[Client] -->|HTTP| API[FastAPI]
    API -->|verrous Lua, cache| R[(Redis 7)]
    API -->|transactions ACID| P[(PostgreSQL 16)]
```

### Parcours d'une réservation

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Redis
    participant P as PostgreSQL

    C->>A: POST /bookings/lock
    A->>R: ACQUIRE (tous les tronçons ou aucun)
    A-->>C: lock_token (ou 409)
    C->>A: POST /bookings/confirm
    A->>R: VERIFY
    Note over A: paiement simulé
    A->>R: VERIFY (à nouveau)
    A->>P: BEGIN : client, réservation, paiement : COMMIT
    A->>R: invalidation du cache, puis RELEASE
    A-->>C: 201 Confirmé
```

## 🔑 Points techniques

### La contrainte d'exclusion

```sql
segment_range int4range
    GENERATED ALWAYS AS (int4range(from_order, to_order, '[)')) STORED,

CONSTRAINT excl_no_overlapping_seat_booking
    EXCLUDE USING gist (
        train_id WITH =,
        seat_id WITH =,
        segment_range WITH &&
    ) WHERE (status = 'CONFIRMED')
```

L'intervalle semi-ouvert `[a, b)` libère le siège à la gare d'arrivée : `[1,3)` et `[3,4)` ne se chevauchent pas. Des clés étrangères composites vers `train_stops` interdisent aussi les arrêts inexistants.

### Les verrous Redis

Un trajet `[1,3)` pose une clé par tronçon unitaire :

```text
lock:train:1:seat:1:seg:1
lock:train:1:seat:1:seg:2
```

| Script Lua | Rôle |
|---|---|
| `ACQUIRE` | Verrouille tous les tronçons, ou aucun |
| `VERIFY` | Vérifie que le jeton possède toujours chaque tronçon |
| `RELEASE` | Supprime uniquement les clés portant le bon jeton |

### Le cache

- Clé `avail:train:{t}:from:{a}:to:{b}`, TTL de 45 s.
- Index `avail_index:train:{t}`, pour éviter la commande `KEYS *`.
- **Invalidation ciblée** : seuls les trajets en cache qui chevauchent la réservation sont supprimés.
- Les sièges verrouillés sont retirés à chaque lecture (`MGET`), même en cas de *cache hit*.

## 🚀 Démarrage rapide

**Prérequis :** Docker avec Docker Compose. Les ports 5432, 6379 et 8000 doivent être libres (ils sont modifiables dans `.env`).

```bash
git clone https://github.com/BEXXISSAM/railmaroc-polyglotte-ticketing.git
cd railmaroc-polyglotte-ticketing
cp .env.example .env

docker compose up --build -d
docker compose exec api python scripts/seed.py
curl http://localhost:8000/health
```

Documentation interactive : <http://localhost:8000/docs>

Le jeu de données contient 14 gares, 15 trains (Al Boraq, Atlas, TNR), 200 sièges par train et les tarifs par tronçon.

Pour repartir d'une base vide (nécessaire après une modification de `db/init.sql`) :

```bash
docker compose down -v
```

## 📡 API

| Méthode | Route | Description |
|---|---|---|
| `GET` | `/health` | État et latence de PostgreSQL et Redis |
| `GET` | `/stations` | Liste des gares |
| `GET` | `/trains` | Trains et arrêts ordonnés |
| `GET` | `/trains/{train_id}/availability` | Sièges libres (`from_order`, `to_order`, `use_cache`) |
| `POST` | `/bookings/lock` | Verrouille un siège et renvoie un `lock_token` |
| `POST` | `/bookings/confirm` | Paie et confirme un siège verrouillé |
| `POST` | `/bookings/direct` | Verrouillage, paiement et confirmation en un appel |

### Exemple

```bash
# 1. Sièges libres de l'arrêt 1 à l'arrêt 3
curl "http://localhost:8000/trains/1/availability?from_order=1&to_order=3"

# 2. Verrouiller le siège 1
curl -X POST http://localhost:8000/bookings/lock \
  -H "Content-Type: application/json" \
  -d '{"train_id":1,"seat_id":1,"from_order":1,"to_order":3}'

# 3. Confirmer avec le jeton reçu
curl -X POST http://localhost:8000/bookings/confirm \
  -H "Content-Type: application/json" \
  -d '{"lock_token":"<lock_token>","train_id":1,"seat_id":1,
       "from_order":1,"to_order":3,
       "customer_email":"voyageur@example.com","customer_name":"Voyageur Test"}'
```

| Code | `error_code` | Signification |
|---|---|---|
| 402 | `PAYMENT_FAILED` | Paiement refusé (simulation) |
| 404 | `RESOURCE_NOT_FOUND` | Siège, tarif ou trajet introuvable |
| 409 | `REDIS_LOCK_CONFLICT` | Siège en cours d'achat |
| 409 | `LOCK_EXPIRED_OR_INVALID` | Verrou expiré ou jeton invalide |
| 409 | `SQL_EXCLUSION_VIOLATION` | Siège déjà réservé sur un tronçon commun |

## 📊 Benchmarks

> ⚠️ Le script supprime les réservations existantes sur les sièges testés. À lancer uniquement sur une base de développement.

```bash
docker compose exec api python scripts/benchmark_500.py

# Contrainte PostgreSQL seule, sans verrou Redis
docker compose exec api python scripts/benchmark_500.py --skip-redis-lock
```

Les chiffres ci-dessous viennent d'une exécution locale (tous les services sur la même machine) et varient d'une machine à l'autre.

### Test A : 500 acheteurs pour un seul siège

| Résultat | Valeur |
|---|---|
| Réservations confirmées | **1** |
| Refusées par Redis | 481 |
| Refusées par PostgreSQL | 18 |
| Erreurs serveur | 0 |
| **Chevauchements en base** | **0** |

### Test B : 1 000 recherches, 50 clients simultanés

| Indicateur | SQL direct | Cache Redis |
|---|---|---|
| Latence moyenne | 329,54 ms | 268,05 ms |
| Latence p50 | 296,45 ms | 200,70 ms |
| Latence p95 | 667,78 ms | 780,20 ms |
| Débit | 148 req/s | 179 req/s |

Le cache améliore la médiane et le débit, mais pas le p95 lors de cette exécution.

## 📁 Structure

```text
├── app/
│   ├── main.py                  # Routes FastAPI
│   ├── config.py                # Variables d'environnement
│   ├── database.py              # Pools PostgreSQL et Redis
│   ├── models.py                # Schémas Pydantic
│   └── services/
│       ├── availability_service.py   # Recherche et cache
│       ├── booking_service.py        # Réservation et transaction
│       └── lua_scripts.py            # Verrous Redis
├── db/init.sql                  # Schéma et contraintes
├── scripts/
│   ├── seed.py                  # Données de démonstration
│   └── benchmark_500.py         # Tests de charge
├── docker-compose.yml
└── .env.example
```

## ⚠ Limites connues

Ce projet est une démonstration, pas un système de production.

- **Pas d'authentification**, CORS ouvert à toutes les origines, et l'option de test `skip_redis_lock` est accessible publiquement.
- **Paiement simulé.** Un vrai prestataire exigerait des clés d'idempotence et un mécanisme de remboursement.
- **Redis mono-nœud.** Des verrous peuvent être perdus lors d'une panne ; la contrainte PostgreSQL reste l'arbitre final.
- **Invalidation après `COMMIT`.** Un arrêt de l'API entre les deux laisse un cache périmé jusqu'à son expiration (*transactional outbox* comme piste).
- **Cache stampede** possible à l'expiration d'une clé très demandée.

## 👤 Auteur

**Issam Belhaj** · [@BEXXISSAM](https://github.com/BEXXISSAM)
