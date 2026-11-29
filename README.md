# cache-stampede

A read-through cache that does not take the database down when a popular
key expires.

    2000 callers, 1 key, a 50ms origin, a 2s ttl, through redis

    run          origin calls  hits  collapsed  rechecked  served stale  wall time
    no defences  2000          0     0          0          0             110ms
    collapsed    1             0     1999       0          0             94ms

Go 1.23, Redis.

```
internal/single/    collapsing concurrent callers onto one call
internal/cachet/    the entry, the early refresh, the jitter, the cache
cmd/stampede/       the table above
```

## Three failures, three answers

The cache was not the problem. The cache working perfectly and then
stopping for one instant was the problem. There are three ways that
happens and they need different fixes, which is why doing only the first
one is the common mistake.

**Many callers miss the same key at once.** A popular key expires, two
thousand requests miss within a few milliseconds, and all of them go to a
database sized for the hit rate it normally enjoys. Answered by collapsing
them: the first caller does the work, the rest wait for its answer.

**Many keys expire at the same moment.** A deploy warms three thousand keys
within a second, all with a 300 second TTL, and five minutes later they all
expire together. Collapsing does nothing here, because these are different
keys. Answered by jittering the TTL by plus or minus 10%, which spreads a
thousand keys across a minute while leaving the TTL meaning roughly what it
says.

**The origin is slow or down.** Every miss waits for a timeout and then
fails. Answered by keeping the value past its logical deadline and serving
it while a refresh runs behind.

## The value expires twice

An entry carries its own deadline, and the store is given a longer one.

    written ──────── logical deadline ──────── physical expiry
            fresh                  stale, still served
                                   └── StaleFor, 10 minutes by default

Past the logical deadline the value is stale: it is returned immediately and
a refresh starts in the background. Past the physical expiry it is gone and
a caller waits.

Leaving expiry to the store does not work, because a key the store has
already deleted cannot be served stale. That is the whole reason the
deadline is inside the value.

The stale window is a promise about how wrong an answer may be. Ten minutes
is a judgement: long enough to cover an outage somebody can respond to,
short enough that nothing is served from a value nobody would recognise. It
is a field rather than a constant because the right answer for a price is
not the right answer for a product description.

## Refreshing before it goes cold

Even with all of the above, the first caller after the deadline waits for
nothing and gets a stale value, and the key spends some time being stale.
Probabilistic early expiration removes even that.

    now - delta * beta * ln(rand) >= expiry

From Vattani, Chierichetti and Lowenstein, *Optimal Probabilistic Cache
Stampede Prevention* (2015). `delta` is how long the origin took last time,
so an expensive value starts refreshing earlier. `ln` of a uniform random
number is negative, so the left side is the clock pushed forward by a random
multiple of that cost: far from the deadline the chance is vanishing, close
to it, near certain.

What makes it worth having is that it needs no coordination at all. Each
caller decides alone from what is already in the entry, and one of them
refreshes the key before anybody meets it cold.

**It only helps where the origin is slow.** If `delta` is zero the scheme
switches itself off, which is correct and worth knowing: there is nothing to
gain by refreshing a free value early. That was found by a test, where a
frozen test clock made every origin call appear instant and the early
refresh never fired. The fix was in the test, and the behaviour is now
documented rather than surprising.

## Collapsing is in process, not across the fleet

Ten replicas means up to ten calls to the origin rather than two thousand.
That is enough.

A distributed lock would cut it to one, and costs a network round trip on
every miss, a lock that has to expire correctly when its holder dies, and a
new dependency that can be down. The point is to turn a herd into a trickle,
not to elect a leader, and ten calls to a database is not a problem.

Collapsing is also not caching. Once the work finishes the key is no longer
in flight and the next caller does it again; the cache is what remembers.
A case in `cache_test.go` pins that, because the two are easy to confuse.

A waiter whose context is cancelled stops waiting. The alternative is that a
request whose client hung up still blocks until the origin answers.

## The one trap in it

The function that does the work runs under the **first** caller's context.
If that caller goes away, the work is cancelled for everybody waiting on it.
A background refresh therefore uses a context detached from any request,
because the caller that triggered it is about to be served a stale value and
leave.

## Nothing here fails a request

Every cache error is logged and treated as a miss. Redis being down makes
this slow, not broken. An entry that cannot be decoded is also a miss, which
means a change to the stored shape recovers by itself instead of needing a
manual flush during a deploy.

## Running it

    REDIS_URL=redis://localhost:6379 go run ./cmd/stampede
    go run ./cmd/stampede -callers 5000 -keys 20 -origin-ms 200

With no `REDIS_URL` it uses an in process store, which still shows the
collapse because the collapse is in process anyway.

## Setup, tests, benchmarks

    go build ./...
    go test -race ./...                        22 tests pass, 7 Redis tests skip
    REDIS_URL=redis://localhost:6379/0 go test -race ./...    29 pass
    go test -run xxx -bench . -benchmem ./internal/cachet
    docker compose up --build                  the before and after table through Redis

The interesting ones are the failure cases: two thousand callers producing
one origin call, a stale value served while the origin is down, the error
surfacing once the stale window has passed, and a thousand jittered TTLs
landing on more than fifty distinct seconds rather than one.

Against a real Redis (no mocks, `redis:7` in Docker on a random port):

- 2,000 callers spread over 10 independent `Cache` instances sharing one
  Redis: 10 origin calls, one per instance, which is the in process collapse
  trade described above
- 50 keys with 40 callers each: exactly 50 origin calls
- a Redis that is not there at all: every call still returns the value
- real clocks and real Redis expiry: stale value served after the logical TTL,
  error surfaces after the physical one

## Two bugs found while adding these

**A panic in the shared function wedged the key.** `single.Group.Do` removed the
key and released waiters after `fn` returned, so a panic skipped both. Every
later caller for that key then waited on a call that would never finish, until
its own context gave up. The cleanup is now deferred, waiters get `ErrPanic`,
and the caller that ran the function sees its own panic. `TestAPanicDoesNotWedgeTheKey`
covers it.

**The default random source cost 6 KB per cache hit.** Each `Get` built a fresh
seeded `rand.Rand` for the early refresh dice roll, which seeds a 607 word
state. The default is now one mutex guarded source shared by cheap `Rand`
wrappers. Hit cost on the in process store went from 14,742 ns and 6,196 B per
op to 632 ns and 816 B (same machine, same benchmark, before and after).

## Measured results

`go test -run xxx -bench . -benchmem -count=3 ./internal/cachet`, Apple M1 Max
(10 cores), Go 1.27, Redis 7 in a Docker container on Colima reached over
loopback. Median of three. Hit benchmarks run with `RunParallel` on 10
goroutines, so ns/op is wall time per operation across all of them.

| Benchmark | ns/op | B/op | allocs/op |
|---|---|---|---|
| Hit, in process store (256 byte value) | 634 | 816 | 4 |
| Hit, Redis | 52,400 | 1,021 | 10 |
| Cold key, 1,000 callers, 5 ms origin | 7,054,383 | 202,625 | 3,097 |

These are after the fix described below, rerun on the same machine. The cold
key run now reports **1.000 origin calls per iteration** in all three runs;
before the fix it was 1.005 (1.000 to 1.011), at 6,376,951 ns/op. The extra
0.7 ms per iteration is within what I see between runs of this benchmark and
I have not separated it from noise.

`go run ./cmd/stampede` through Redis, 2,000 callers on one key, 50 ms origin:

    run          origin calls  hits  collapsed  rechecked  served stale  wall time
    no defences  2000          0     0          0          0             110ms
    collapsed    1             0     1999       0          0             94ms

`go run ./cmd/stampede -callers 20000 -keys 50 -origin-ms 100`:

    no defences  20000         0     0          0          0             495ms
    collapsed    50            0     19950      0          0             475ms

### Why fifty keys used to give 51 origin calls

The first version of this README reported 51 origin calls for 50 keys and left
the cause open. There were two causes, one in the load generator and one in the
cache.

**The load generator.** Each goroutine built its key with
`time.Now().UnixNano()/1e9` in it. A round that crossed a second boundary sent
the late goroutines to keys the cache had never seen, and each of those is an
honest extra origin call. The run id is now taken once per round.

**A real gap in the cache.** A caller reads Redis, misses, and only then joins
the collapse group. If the leader's `Set` lands and the leader leaves the group
in between, the caller finds nothing in flight, becomes a new leader and calls
the origin for a value that is already cached. `TestMissDuringCompletionDoesNotCallTheOriginAgain`
forces that interleaving with a store that holds one caller after its read; it
failed with 2 origin calls before the fix. The fix: the leader reads the store
once more before calling the origin and returns a fresh value if one was
written after the entry the caller saw (for a plain miss, any fresh value). The
cost is one extra store read per real miss, paid by the leader only. Waiters
and hits are unchanged. Background refreshes pass the `WrittenAt` they saw, so
a refresh that somebody else already did is not repeated. The `rechecked`
column counts leaders that were saved this way.

Measured with Redis 7 in Docker, 20,000 callers, 50 keys, ten runs each, origin
calls for the collapsed round:

| Build | 100 ms origin | 10 ms origin |
|---|---|---|
| before (`2dc5911`) | 50 to 66, 50 in 2 of 10 | not run |
| generator fixed, cache not fixed | 51 to 66 over 30 runs, never 50 | 51 to 66, never 50 |
| both fixed | 50 in 10 of 10 | 50 in 10 of 10, `rechecked` 7, 1 and 1 in three runs |

So with the generator fixed, the cache gap alone still produced 1 to 16 extra
calls in every run. With both fixed the count is exactly the key count. At a
100 ms origin the recheck counter stayed at 0, which means the extra store read
also shifted the timing so the gap was not hit; at 10 ms the counter shows the
recheck catching callers that would otherwise have called the origin.

The wall time of the collapsed 20,000 caller round matches the undefended one
because the load generator spends it on 20,000 goroutines rather than on the
origin.

A Redis hit is about 80 times a memory hit here. Most of that is the round trip
through the container network, so a Redis on the same host would be nearer the
floor, and a remote one further from it.

## Limits

No negative caching. A key that does not exist is a miss every time, which
is its own stampede and wants a different answer, because caching an absence
and getting it wrong is worse than caching a value and getting it wrong.

No per key configuration. One TTL and one stale window for everything, where
a real system wants them per kind of value.

No way to invalidate a key deliberately. Everything here is time based, and
a write that should drop a cached value immediately has nowhere to say so.
