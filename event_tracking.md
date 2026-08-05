# Caching / Redis — Implementation Plan

**event-management-service**, key prefix `ems`. This document is a
**forward-looking implementation plan** written from the actual source code,
modelled after the user-microservice as-built reference. The service currently
has **zero caching** — no `CacheModule`, no Redis client, no cache-manager
dependency in `package.json`. Everything below describes what *should be built*
so that an engineer picking up this layer cold has a single authoritative
reference.

---

## 0. Current state (zero-cache baseline)

Every read in the service hits PostgreSQL directly via TypeORM. There are
**three data-writing modules** that publish Kafka events on mutating operations:

- **`EventService`** — publishes `EVENT_CREATED`, `EVENT_UPDATED`,
  `EVENT_DELETED` via `KafkaService.publishTrackingEvent`.
- **`AttendeesService`** — publishes attendee `created`, `updated`, `deleted`
  events via `KafkaService.publishTrackingEvent`.
- **`AttendanceService`** — no writes to this DB; it orchestrates calls to
  `USER_SERVICE` and `ATTENDANCE_SERVICE` over HTTP.

The three hot read paths with no current caching:

| Endpoint | Handler | What it hits |
|---|---|---|
| `POST /event/v1/list` | `EventService.getEvents` | Raw SQL join across `EventRepetition`, `EventDetails`, `Events` |
| `POST /attendees/v1/list` | `AttendeesService.getAttendees` | `EventAttendees` table |
| `GET /event/:id` (implicit via update-guard) | `EventService.findEventById` etc. | `Events`, `EventDetails` |

---

## 1. How it should work

### 1.1 The one rule

All caching goes through a single **`CacheService`**
(`src/cache/cache.service.ts`). Application code never imports a Redis, Keyv,
or `cache-manager` client directly. Three public methods — identical surface to
the user-microservice:

| Method | Used for |
|---|---|
| `getOrLoad({namespace, key, dependsOn?, ttlSeconds, loader})` | single cached read |
| `bulkGetOrLoad({ids, namespaceFor, dependsOn?, ttlSeconds, loader})` | N-record hydration in 2 round-trips |
| `invalidate(namespace \| namespace[])` | bump version counters after a write |

### 1.2 Versioned namespaces — the only invalidation primitive

Every cached value lives in a *namespace* that owns a version counter.
Nothing is ever `DEL`-ed; invalidation is a single `INCR`.

```
counter:   ems:v:{namespace}                       e.g. ems:v:event:abc…  = 7
entry:     ems:{namespace}:v{N}:{key}              e.g. ems:event:abc…:v7:detail
```

**Read path** (`getOrLoad`), in order:

1. `isNamespaceCacheable()` — if `CACHE_ENABLED=false` or namespace/family is
   in `CACHE_DISABLED_NAMESPACES`, return `loader()` immediately.
2. Circuit-breaker check — if open, record `bypass` and return `loader()`.
3. **`MGET` the version counters** for the namespace *and* every `dependsOn`.
   Missing counter ⇒ treated as `1`.
4. Build the entry key with all versions embedded, then `GET` it.
5. Hit ⇒ record `hit`, return. Miss ⇒ record `miss`, run `loader()`.
6. If the result is cacheable, `SET` it with the TTL.

**Why versions instead of `DEL`** — step 3 happens *before* the loader runs.
An INCR mid-read causes the late SET to land under the now-superseded version
(an orphan nobody requests). This makes cache-aside race-safe.

**Invalidation ordering is the caller's job.** `CacheService` cannot enforce
it. Every `invalidate()` call must sit **after** the DB write has committed and
must not run on a failed write.

### 1.3 No negative caching

`isCacheable()` rejects `null`, `undefined`, `false`, and `[]`. Nothing empty
is ever stored, so a "not found" can never outlive the next create.

One idiom in this service leans on this:

- **`getEvents` / `getAttendees`** — if the result array is empty the loader
  throws `NotFoundException`, so the loader never returns an empty value anyway;
  but `isCacheable` provides a second safety net.

### 1.4 Resilience

Every Redis-touching op funnels through `executeOp()`:

- `CACHE_OP_TIMEOUT_MS` per-op timeout (default 150ms)
- any failure is treated as a **miss** — the loader runs, the request succeeds
- **circuit breaker**: after `CACHE_CB_FAILURES` consecutive failures, Redis is
  skipped entirely for `CACHE_CB_COOLDOWN_MS`, so a dead Redis adds no latency

Redis down ⇒ counters unreadable ⇒ everything reads from the DB. Correct,
never stale. After a Redis flush, counters reinitialize to 1 ⇒ cold cache —
see the hazard in §6.1.

### 1.5 Configuration

| Variable | Default | Meaning |
|---|---|---|
| `CACHE_ENABLED` | `false` | master switch; `false` = every call is pass-through, **including INCRs** |
| `CACHE_PROVIDER` | `memory` | `memory` \| `redis` |
| `REDIS_URL` | — | required when provider is `redis`; if empty logs an error and **silently falls back to memory** |
| `CACHE_KEY_PREFIX` | `ems` | per-service prefix |
| `CACHE_DISABLED_NAMESPACES` | empty | comma-separated bypass list; matches by family (`eventlist`) or exact (`event:{uuid}`) |
| `CACHE_OP_TIMEOUT_MS` | `150` | per-op timeout |
| `CACHE_CB_FAILURES` / `CACHE_CB_COOLDOWN_MS` | `5` / `30000` | circuit breaker |
| `CACHE_METRICS_INTERVAL_MS` | `60000` | metrics log cadence |

`memory` is **per-process**: each pod gets its own cache *and its own counters*,
so an INCR on one pod does not invalidate another. It is safe only for
single-process dev.

### 1.6 Observability

- Per-namespace `hit / miss / error / bypass` counters, logged every
  `CACHE_METRICS_INTERVAL_MS` as `cache metrics {...}`. Counters are grouped by
  **family**, so `event:{eventId}` reports under `event`.
- `cache INCR ns=… v=… caller=…` debug line on every invalidation.
  **A write that produces no INCR line is an unhooked write path.**
- `GET /health` (to be added) reports `cache.redis`
  (`ok` / `unreachable` / `not-configured` / `disabled`) plus
  `disabledNamespaces` and the counters. Informational — never fails the check.

---

## 2. Namespace catalog

| Namespace | Width | Holds | TTL |
|---|---|---|---|
| `event:{eventId}` | narrow | core row from `Events` + linked `EventDetail` | 10 min |
| `eventlist` | wide | `POST /event/v1/list` responses (filter-hash keyed) | 3 min |
| `eventdetail:{eventDetailId}` | narrow | one `EventDetails` row | 10 min |
| `repetition:{eventId}` | narrow | all `EventRepetition` rows for one event | 5 min |
| `attendees:{eventId}` | wide | attendee list for one event | 3 min |
| `userattendeeslist:{userId}` | wide | attendee records for one user | 5 min |

**No global epoch analog is needed yet** because this service has no
definition-style cross-cutting entity (equivalent to `fieldsdef` in
user-service). If a shared "event template" concept is added later, introduce
a pure-counter epoch namespace at that point.

TTL constants should live next to their consumers in `event.service.ts` and
`attendees.service.ts`:

```typescript
// event.service.ts
const EVENT_TTL_SECONDS          = 600;   // 10 min
const EVENTLIST_TTL_SECONDS      = 180;   // 3 min
const EVENTDETAIL_TTL_SECONDS    = 600;   // 10 min
const REPETITION_TTL_SECONDS     = 300;   // 5 min

// attendees.service.ts
const ATTENDEES_TTL_SECONDS      = 180;   // 3 min
const USERATTENDEES_TTL_SECONDS  = 300;   // 5 min
```

---

## 3. Module-by-module: what to cache

### 3.1 event — [`src/modules/event/event.service.ts`](src/modules/event/event.service.ts)

#### 3.1.1 `POST /event/v1/list` → `getEvents`

This is the heaviest read: a raw SQL join across all three tables with up to a
dozen filter dimensions.

```
namespace:  eventlist
key:        hash({filters, limit, offset, userId?})
dependsOn:  — (no cross-cutting dependency yet)
TTL:        180s
```

The filter hash must include **all** query dimensions (`filters`, `limit`,
`offset`). Do **not** include `userId` unless the query result is
user-specific — currently it is not.

> [!IMPORTANT]
> `getEvents` calls `this.eventRepetitionRepository.query(finalQuery)` with a
> raw SQL string built from the `filters` object. The hash key must be derived
> **before** the SQL is assembled — hash the DTO, not the SQL string.

#### 3.1.2 Per-event read guard (used inside `updateEvent`)

`findEventById`, `getEventDetails`, and `getFirstEvent` are called on every
update path as pre-condition guards. Caching them avoids repeated DB trips on
the critical update path.

| Method | Namespace | Key | TTL |
|---|---|---|---|
| `findEventById` | `event:{eventId}` | `core` | 600s |
| `getEventDetails` | `eventdetail:{eventDetailId}` | `detail` | 600s |
| `getEventRepetitionOccurrences` | `repetition:{eventId}` | `occurrences:{eventDetailId}` | 300s |

> [!NOTE]
> `getRecurrenceRecords` and `getUpcomingRecurrenceRecords` are only called
> inside the update flow where they run **after** a write or structurally
> require fresh data — **do not cache them**.

#### 3.1.3 What is deliberately not cached

- `createOfflineOrOnlineEvent`, `createEventDB`, `createEventDetailDB`,
  `createEventRepetitionDB`, `createRecurringEvents` — write paths.
- `updateEvent` / `handleAllEventUpdate` / `handleSpecificRecurrenceUpdate` —
  write paths.
- `deleteEvent`, `deleteEventDetail`, `removePartiallyCreatedData` — write paths.
- `deleteOldAndRecreateNewEvents`, `editThisAndFollowingEvents` — write paths.
- `createSearchQuery` — pure in-memory computation, no DB call.
- `generateEventOccurrences` — pure in-memory computation.
- `publishEvent` (Kafka publish) — side-effect, must not be memoized.

### 3.2 attendees — [`src/modules/attendees/attendees.service.ts`](src/modules/attendees/attendees.service.ts)

| Read | Namespace | Key | TTL |
|---|---|---|---|
| `POST /attendees/v1/list` (by `eventId`) | `attendees:{eventId}` | `list` | 180s |
| `POST /attendees/v1/list` (by `userId`) | `userattendeeslist:{userId}` | `list` | 300s |
| `POST /attendees/v1/list` (by `userId + eventId`) | `attendees:{eventId}` | `user:{userId}` | 180s |

> [!WARNING]
> `getAttendees` currently has several paths returning from hardcoded empty
> arrays (`const attendees = []`). Those stubs will never produce a cacheable
> result. Only wire up the `userId`-only branch (which hits the real DB via
> `eventAttendeesRepository.find`) until the other branches are implemented.

#### Not cached

- `createAttendees`, `saveattendessRecord` — writes.
- `deleteAttendees`, `deleteEventAttendees`, `deleteUserAttendees` — writes.
- `updateAttendees` — write.
- `createAttendeesForRecurringEvents`, `createAttendeesForEvents`,
  `createEventAttendeesRecord` — write helpers.
- `publishAttendeeEvent` — side-effect.

### 3.3 attendance — [`src/modules/attendance/attendance.service.ts`](src/modules/attendance/attendance.service.ts)

**Nothing is cached here.** This service is a pure orchestration layer: it
calls the external user-service and attendance-service over HTTP, then
marks attendance. There is no owned entity to key by or invalidate. Caching
HTTP fan-outs is out of scope for this layer.

---

## 4. Invalidation matrix (every write path to hook)

`invalidate()` must be called **after** the DB write commits and **not** on a
failed write. Wire it where the write result is confirmed non-null.

### event — `event.service.ts`

| Write operation | Caller | Bumps |
|---|---|---|
| `POST /event/v1/create` (single or recurring) | `createOfflineOrOnlineEvent` | `eventlist` |
| `PATCH /event/v1/:id` — any field update | `handleAllEventUpdate` / `handleSpecificRecurrenceUpdate` | `event:{eventId}`, `eventdetail:{eventDetailId}`, `eventlist`, `repetition:{eventId}` |
| `PATCH /event/v1/:id` — recurrence regen (`deleteOldAndRecreateNewEvents`) | `deleteOldAndRecreateNewEvents` | `event:{eventId}`, `repetition:{eventId}`, `eventlist` |
| `PATCH /event/v1/:id` — recurrence split (`editThisAndFollowingEvents`) | `editThisAndFollowingEvents` | `event:{oldEventId}`, `event:{newEventId}`, `eventdetail:{old}`, `eventdetail:{new}`, `repetition:{oldEventId}`, `eventlist` |
| `deleteEvent` | `deleteEvent` | `event:{eventId}`, `eventdetail:{eventDetailId}`, `repetition:{eventId}`, `eventlist` |
| `removePartiallyCreatedData` (rollback) | `createRecurringEvents` (on error) | `eventlist` — narrow event/detail entries won't exist yet |

> [!IMPORTANT]
> `updateEventDetailsForRecurringEvents` may create **new `eventDetailId`s**
> for split recurring events. The old `eventdetail:{oldId}` namespace must also
> be bumped when this happens. Read the returned `saveNewEntry.eventDetailId`
> before deciding which namespaces to invalidate.

> [!NOTE]
> **Kafka publish does not replace cache invalidation.** `publishEvent` fires
> after writes but no consumer in this service processes those events. The
> cache must be invalidated **in the same process**, synchronously, immediately
> after the DB write. Do not rely on Kafka round-trips for same-service
> invalidation.

### attendees — `attendees.service.ts`

| Write operation | Bumps |
|---|---|
| `POST /attendees/v1/create` | `attendees:{eventId}`, `userattendeeslist:{userId}` |
| `PATCH /attendees/v1` (updateAttendees) | `attendees:{eventId}`, `userattendeeslist:{userId}` |
| `DELETE /attendees/v1` (by `eventId`) | `attendees:{eventId}` |
| `DELETE /attendees/v1` (by `userId`) | `userattendeeslist:{userId}` |
| `createAttendeesForRecurringEvents` | `attendees:{eventId}` |
| `createAttendeesForEvents` | `attendees:{eventId}` |

`deleteAttendees(by eventId+userId)` is currently `NotImplementedException` —
when implemented, bump both `attendees:{eventId}` and
`userattendeeslist:{userId}`.

### attendance — no owned writes, no invalidation needed

---

## 5. CacheModule scaffold

### 5.1 Dependencies to add

```bash
npm install cache-manager@^5 keyv @keyv/redis cacheable-lookup
npm install @types/cache-manager -D
```

Mirror the exact dependency set from user-microservice. The only ES-module
hazard confirmed there: `hookified` requires a Jest mapper entry.

### 5.2 File layout

```
src/
  cache/
    cache.module.ts        # registers CacheService, wires Redis vs. memory
    cache.service.ts       # getOrLoad / bulkGetOrLoad / invalidate
    cache.version-store.ts # Redis INCR/MGET for version counters
    cache.metrics.ts       # per-namespace hit/miss/error/bypass counters
```

### 5.3 Key assembly

```typescript
// counter key (raw Redis client, not Keyv)
`${CACHE_KEY_PREFIX}:v:${namespace}`
// e.g. ems:v:eventlist

// value key (stored in Keyv)
`${CACHE_KEY_PREFIX}:${namespace}:v${version}:${key}`
// e.g. ems:eventlist:v3:hash(filters)
```

> [!WARNING]
> **Fix the split keyspace before enabling Redis anywhere real (§6.1).** Keyv
> prepends its own `keyv::keyv:` prefix; value entries and version counters
> end up in different keyspaces. An operator wiping `ems:*` would delete
> counters only, making pre-invalidation value entries reachable again.
> The fix is to pass an explicit prefix to the Keyv constructor so both layers
> share the same key body, **or** use a dedicated Redis key namespace convention
> that avoids the Keyv auto-prefix collision.

---

## 6. Known issues to resolve before enabling Redis

### 6.1 Split keyspace — wiping `ems:*` resurrects stale data ⚠️

Same structural hazard as user-microservice §6.1. Value entries land under
Keyv's internal prefix (`keyv::keyv:`), not under `ems:`. Version counters
land under `ems:v:`. Wiping `ems:*` deletes only counters, leaving now-orphaned
but reachable value entries at `v1`.

**Fix before production:** configure Keyv with an explicit store-level prefix
so both counters and values share a common scannable prefix, or document the
two patterns so operators know they must wipe both.

### 6.2 Shutdown may hang when Redis is unreachable

`onApplicationShutdown` will await `redis.disconnect()` with no timeout. With
Redis unreachable this can block pod termination indefinitely. Guard the
disconnect with `Promise.race([redis.disconnect(), sleep(3000)])` and log a
warning if the timeout fires.

### 6.3 Redis path not covered by CI

Jest's `moduleNameMapper` must cover `hookified` (CJS build) and any other
ESM-only transitive dependencies introduced by `@keyv/redis`:

```json
"moduleNameMapper": {
  "^hookified$": "<rootDir>/../../node_modules/hookified/dist/node/index.cjs"
}
```

Until that is set up, all cache specs must mock the store. `RedisCacheVersionStore`
will have zero coverage in CI — acceptable for phase 1, must be covered before
Redis is enabled in QA.

### 6.4 Attendees stubs — three branches return hardcoded `[]`

`getAttendees` has three code paths; two of them (`userId+eventId` and
`eventId`-only) return `const attendees = []` unconditionally. `isCacheable`
will reject `[]` so no harm is done, but the `userId+eventId` and
`eventId`-only namespaces will show 0% hit rates until those branches are
implemented. Do not add `attendees:{eventId}` or `userattendeeslist` caches
to those branches until the actual DB queries are wired.

### 6.5 `updateAttendees` reads a null attendee record

`updateAttendees` sets `const attendees = null` and immediately fails the
`if (!attendees)` check, returning 404. The real DB lookup is commented out.
The invalidation on this path is therefore unreachable until the lookup is
restored. Do not hook `invalidate` here until the real query is wired.

---

## 7. Adding a new cached read — checklist

1. Pick the pattern: full response (wide ns + body hash), per-entity
   (narrow ns per id), derived result (wide ns + input hash).
2. Add the namespace, key shape, TTL and `dependsOn` to §2 and §3 of this doc.
3. **Enumerate every write path** that touches the underlying data and hook it
   in §4. Grep repository saves *and* Kafka publishes — remember the
   `publishEvent` call in `event.service.ts` fires after every mutating
   operation and is a reliable hookpoint.
4. Declare `dependsOn` for every joined entity that can change independently.
5. Invalidate **after commit only**, never before, never on a failed write.
6. Never cache empty results — `isCacheable` handles this, but do not design
   loaders that collapse errors into empty arrays.
7. Test: hit, miss, write→next-read-fresh, Redis-down passthrough.
8. Ship behind `CACHE_ENABLED=false` and enable per environment
   (dev → QA → prod), never on by default in the PR that introduces it.

---

## 8. Rollout and rollback

### Phase 1 — Dev (memory, single process)

```env
CACHE_ENABLED=true
CACHE_PROVIDER=memory
CACHE_KEY_PREFIX=ems
```

Start with `eventlist` only. Exercise the full cycle:
`POST /event/v1/create` → `POST /event/v1/list` (miss) →
`POST /event/v1/list` (hit) → `PATCH /event/v1/:id` → `POST /event/v1/list`
(miss again, confirming invalidation). A stale read is a missing invalidation
hook, not a tuning problem. `error` and `bypass` must be **zero** on memory.

Add namespaces one at a time in this order (by decreasing write-to-read ratio):

1. `eventlist` — highest read volume, invalidated by every event write
2. `event:{eventId}` + `eventdetail:{eventDetailId}` — guard reads on update path
3. `repetition:{eventId}` — large payloads on recurring events
4. `attendees:{eventId}` + `userattendeeslist:{userId}` — once stubs are replaced

### Phase 2 — QA (Redis, multi-pod)

**Resolve §6.1 first.** Then:

```env
CACHE_ENABLED=true
CACHE_PROVIDER=redis
REDIS_URL=redis://<host>:6379
CACHE_KEY_PREFIX=ems
```

Version counters become shared across pods — this is the property in-memory
cannot demonstrate. Watch `error` / `bypass` logs and circuit-breaker lines.
Verify the service stays responsive with Redis stopped (circuit-breaker
should open within `CACHE_CB_FAILURES` failures).

### Phase 3 — Production

Enable one namespace at a time with a 24-hour soak period between each.

### Turning one namespace off (config, no redeploy)

```
CACHE_DISABLED_NAMESPACES=eventlist
CACHE_DISABLED_NAMESPACES=event:11111111-aaaa-4bbb-8ccc-dddddddddddd
```

Matching is by family (before the first `:`) or exact namespace. Invalidation
INCRs still run while bypassed, so re-enabling is safe.

### Full stop

```env
CACHE_ENABLED=false
```

Instant, deploy-free rollback of the entire layer.

---

## 9. Data-flow diagram

```
POST /event/v1/list
        │
        ▼
  EventService.getEvents()
        │
        ├─── CacheService.getOrLoad(namespace="eventlist", key=hash(dto))
        │           │
        │           ├── [HIT]  return cached response  ──────────────────▶ caller
        │           │
        │           └── [MISS] loader() ──▶ eventRepetitionRepository.query(sql)
        │                                           │
        │                                           ▼
        │                                    SET ems:eventlist:v{N}:{hash}
        │                                           │
        └─────────────────────────────────────────▶ caller

PATCH /event/v1/:id
        │
        ├─── [DB write committed]
        │
        └─── CacheService.invalidate(["event:{id}", "eventdetail:{id}", "repetition:{id}", "eventlist"])
                    │
                    └── INCR each counter → stale entries become orphans
```

---

## 10. Verification targets (before Redis enablement in QA)

| Test | Expected |
|---|---|
| `POST /event/v1/list` × 2, same filters | second call is cache hit; DB query count = 1 |
| `POST /event/v1/list` then `POST /event/v1/create` then `POST /event/v1/list` | third call is miss (fresh) |
| `PATCH /event/v1/:id` then `POST /event/v1/list` | list returns updated event |
| Redis unreachable | all requests succeed; `error` counter increments; circuit opens |
| `CACHE_ENABLED=false` | no Redis ops; no performance change |
| `CACHE_DISABLED_NAMESPACES=eventlist` | list reads bypass cache; INCRs still fire |
| `null` / `[]` / `undefined` returned by loader | no key written; verified via `redis-cli KEYS 'ems:*'` |
| Multi-pod: INCR on pod A | pod B next read is miss (version mismatch) |
