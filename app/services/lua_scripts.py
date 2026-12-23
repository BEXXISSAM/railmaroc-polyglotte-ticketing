from redis.asyncio import Redis

# -----------------------------------------------------------------------------
# Script 1 : Acquisition atomique multi-tronçons (tout-ou-rien)
# KEYS = liste des clés de tronçons unitaires à verrouiller
# ARGV[1] = lock_token (identifiant unique de l'acheteur/tentative)
# ARGV[2] = ttl_seconds (durée de vie en secondes)
# Retour : 1 si TOUS les tronçons sont verrouillés, 0 si au moins un est occupé.
# -----------------------------------------------------------------------------
ACQUIRE_SEGMENTS_LOCK_LUA = """
local token = ARGV[1]
local ttl = tonumber(ARGV[2])

-- Phase 1 : vérification stricte de disponibilité sur tous les tronçons
for i = 1, #KEYS do
    if redis.call('EXISTS', KEYS[i]) == 1 then
        return 0
    end
end

-- Phase 2 : pose atomique avec expiration sur chaque tronçon
for i = 1, #KEYS do
    redis.call('SET', KEYS[i], token, 'NX', 'EX', ttl)
end

return 1
"""

# -----------------------------------------------------------------------------
# Script 2 : Libération sécurisée multi-tronçons
# Ne supprime chaque clé QUE si sa valeur correspond exactement au token fourni.
# KEYS = liste des clés de tronçons unitaires
# ARGV[1] = lock_token
# Retour : nombre exact de clés effectivement libérées.
# -----------------------------------------------------------------------------
RELEASE_SEGMENTS_LOCK_LUA = """
local token = ARGV[1]
local released = 0

for i = 1, #KEYS do
    local current = redis.call('GET', KEYS[i])
    if current == token then
        released = released + redis.call('DEL', KEYS[i])
    end
end

return released
"""

# -----------------------------------------------------------------------------
# Script 3 : Vérification stricte de propriété sur tous les tronçons
# Utilisé avant la transaction PostgreSQL dans POST /bookings/confirm pour
# s'assurer que le verrou n'a pas expiré ni été repris par un autre client.
# Retour : 1 si tous les tronçons appartiennent au token, 0 sinon.
# -----------------------------------------------------------------------------
VERIFY_SEGMENTS_LOCK_LUA = """
local token = ARGV[1]

for i = 1, #KEYS do
    local current = redis.call('GET', KEYS[i])
    if current ~= token then
        return 0
    end
end

return 1
"""


def build_segment_lock_keys(
    train_id: int,
    seat_id: int,
    from_order: int,
    to_order: int,
) -> list[str]:
    """Génère les clés Redis canoniques pour chaque tronçon unitaire [k, k+1).

    Exemple : from_order=1, to_order=3 ->
      ['lock:train:1:seat:42:seg:1', 'lock:train:1:seat:42:seg:2']
    """
    return [
        f"lock:train:{train_id}:seat:{seat_id}:seg:{seg_start}"
        for seg_start in range(from_order, to_order)
    ]


def build_availability_cache_key(
    train_id: int,
    from_order: int,
    to_order: int,
) -> str:
    """Clé Cache-Aside contenant la disponibilité SQL d'un trajet/tronçon."""
    return f"avail:train:{train_id}:from:{from_order}:to:{to_order}"


def build_availability_index_key(train_id: int) -> str:
    """Index SET des clés de cache actives d'un train (invalidation O(K) sans KEYS *)."""
    return f"avail_index:train:{train_id}"


class RedisLockManager:
    """Façade typée au-dessus des scripts Lua préchargés côté Redis."""

    def __init__(self, redis: Redis) -> None:
        self._redis = redis
        self._acquire_script = redis.register_script(ACQUIRE_SEGMENTS_LOCK_LUA)
        self._release_script = redis.register_script(RELEASE_SEGMENTS_LOCK_LUA)
        self._verify_script = redis.register_script(VERIFY_SEGMENTS_LOCK_LUA)

    async def acquire(
        self,
        train_id: int,
        seat_id: int,
        from_order: int,
        to_order: int,
        lock_token: str,
        ttl_seconds: int,
    ) -> tuple[bool, list[str]]:
        """Tente d'acquérir atomiquement tous les verrous de tronçons."""
        keys = build_segment_lock_keys(train_id, seat_id, from_order, to_order)
        result = await self._acquire_script(
            keys=keys,
            args=[lock_token, ttl_seconds],
        )
        return (int(result) == 1, keys)

    async def verify(
        self,
        train_id: int,
        seat_id: int,
        from_order: int,
        to_order: int,
        lock_token: str,
    ) -> bool:
        """Vérifie atomiquement que le token possède toujours tous les tronçons."""
        keys = build_segment_lock_keys(train_id, seat_id, from_order, to_order)
        result = await self._verify_script(keys=keys, args=[lock_token])
        return int(result) == 1

    async def release(
        self,
        train_id: int,
        seat_id: int,
        from_order: int,
        to_order: int,
        lock_token: str,
    ) -> int:
        """Libère uniquement les tronçons encore détenus par ce token."""
        keys = build_segment_lock_keys(train_id, seat_id, from_order, to_order)
        result = await self._release_script(keys=keys, args=[lock_token])
        return int(result)
