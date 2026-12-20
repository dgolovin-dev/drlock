# A distributed, reentrant lock for Node.js - Part 1: cross-worker reentrancy and multi-key locking

*The lock that grew out of the code: cross-worker reentrancy, multi-key locking, and fixed TTLs.*

*Code: [dgolovin-dev/drlock](https://github.com/dgolovin-dev/drlock). [Issues and PRs are welcome](https://github.com/dgolovin-dev/drlock/blob/main/CONTRIBUTING.md). Part 1*

This is a game backend. Clients hold long-lived connections. Players enter tournaments, trade items, and move value through a ledger. The code needed a lock around shared player state, and eventually that lock had to cross worker boundaries. Its ownership model changed twice, local reentry ended up cheap, and this is where the model breaks. Part 1 covers the origin and the two pivots; later parts cover the production machinery in depth: the TTL, the watchdog, the store contract, and metrics. The code is a reference implementation, not a drop-in library: decisions you can take apart and adapt.

## A local lock, not a database lock

The first version ran on one server, in one process. Inventory and game statistics were guarded by a per-user lock. The point was not to wrap the whole operation in one bigger transaction; it was to stop two requests for the same player from modifying the same state in parallel.

```ts
// Worker A: player API handler
userServer.on('shop:buy-item', async (playerId, itemId) => {
  await locks.runLocked(`player:${playerId}`, async () => {
    const balance = await readBalance(playerId);
    const price = await getPrice(itemId);
    if (balance < price) throw new InsufficientFunds();
    await debit(playerId, price);    // not locked internally
    await addItem(playerId, itemId); // not locked internally
  });
});
```

The writes were small, isolated transactions: debit currency, buy an item, update a statistic. They were not independent at the application level, though: a check could read inventory and balance, then write based on both, and another request could change one in between. The lock kept that read-check-write sequence whole.

The lock was local and separate from the database from the start. We did not use transaction-scoped database locks: bad experience on MySQL under load, and we expected to move to Cassandra or something else. PostgreSQL was tempting later (fail-fast, transactional scripts), but it would have made the database the definition of the lock. We wanted the store replaceable; MySQL was just the first implementation in the stack.

Reentrancy did not start as a feature. The first attempt was one lock around the whole operation, but it could be missed on a path; when business logic was reused, a function or service call could acquire a lock the caller already held. A shop purchase is the simplest example: the purchase holds the user lock, checks the transaction, then calls inventory to grant the item and profile to debit the balance. Each of those calls could also run on its own, so each needed its own lock.

```ts
// Worker A: purchase API handler
userServer.on('shop:purchase', async (playerId, storeItemId, txId) => {
  await locks.runLocked(`player:${playerId}`, async () => {
    const { itemId, coins } = await shop.getGoods(storeItemId);
    await shop.checkTransaction(playerId, storeItemId, txId);    // re-enters lock
    await inventory.addItem(playerId, itemId);                   // re-enters lock
    await profile.debit(playerId, coins);                        // re-enters lock
  });
});

// shop.checkTransaction takes the same lock again
async checkTransaction(playerId, storeItemId, txId) {
  await locks.runLocked(`player:${playerId}`, async () => {
    ...
  });
}
```

Without reentrancy, nested locking leaves two choices, and both are bad. The first is to release and reacquire the lock between steps, spelling out the sequence by hand: shop lock, check, release; profile lock, debit, release; inventory lock, grant, release. The caller can follow it, but the lock no longer covers the operation as a whole, and every new step has to remember the pattern.

```ts
// Worker A: same purchase, without reentrancy
userServer.on('shop:purchase', async (playerId, storeItemId, txId) => {
  const { itemId, coins } = await shop.getGoods(storeItemId);
  await locks.runLocked(`player:${playerId}`, () => shop.checkTransaction(playerId, storeItemId, txId));
  await locks.runLocked(`player:${playerId}`, () => profile.debit(playerId, coins));
  await locks.runLocked(`player:${playerId}`, () => inventory.addItem(playerId, itemId));
});
```

The second approach launches the parts asynchronously and lets them queue on the lock. They run in whatever order they reach it. A fair lock would keep that arrival order, but arrival order comes from scheduling, not the business logic. Add a call, a retry, or another worker, and the sequence changes. Real-money purchases made the failure visible: the purchase had no single owner. The shop checked the transaction, started the credit and grant asynchronously, and released the lock. The coins and the item still landed in either order; profile and inventory were already waiting on the same lock, and when it released, they raced. Events had no purchase context, so clients and tests rebuilt state from pieces. The refcount let the purchase hold one lock across several steps instead of a lock/release pair per operation.

```ts
// Worker A: store callback handler
paymentServer.on('store:paid', async (playerId, storeItemId, txId) => {
  await locks.runLocked(`player:${playerId}`, async () => {
    const { itemId, coins } = await shop.getGoods(storeItemId);
    await shop.checkTransaction(playerId, storeItemId, txId);
    profile.credit(playerId, coins);        // queues on the lock
    inventory.addItem(playerId, itemId);    // queues on the lock
    // awaited, this deadlocks without reentry
  });
});
```

On one server, the local map was the whole truth: if the same player appeared in two processes, the lock would not know. That case did not exist yet. Local-first was an accident of deployment, but it kept the lock small: it only had to answer a local question — is this key already held in this process? — and that was cheap. The cost of being wrong was contained. That is the takeaway, not that local locks scale. They do not.

## Code reuse, local reentry, TTL, and the first logs

The shop purchase was not special: the same collision showed up wherever business operations were reused. The fix was to put locks wherever they were required and make the second acquire cheap. It was not a concurrency problem; it was the same task asking for the same thing.

Reentrancy lived in the manager as a local counter for the same key and execution context: first acquire set one, nested acquire incremented, inner release decremented, outer release freed. No lock flag traveled through the business code.

A fixed TTL and a max acquire time arrived together: the TTL bound hold time, the acquire timeout bounded wait time. With `runLocked` doing the release, a double release was not a manual-unlock mistake; it usually meant the lock had expired or been replaced. The log was a signal that the lock had died, not that the caller had made a mistake. Logs were cheap then.

The app-store receipt flow shows the shape. Before App Store Server Notifications, the backend validated purchases against Apple's old `verifyReceipt` endpoint — a slow HTTP call that we throttled to stay under Apple's rate limit. Restore purchases sent every transaction the client had; testers had hundreds. The lock kept one player's checks sequential, so a restore could not fire a burst of parallel requests to Apple while other players checked in parallel. Without a cache, every restore revalidated the same receipts, and one player's checks went to the store API one at a time. The problem was acquisition wait, not hold time: each receipt queued behind the previous one for the same player. The logger showed that accumulated wait, which pushed us to add a cache; deduplication layered cleanly on top of the serialization later.

Reentrancy, TTL, the acquire timeout, and basic logs were operational responses to reuse and failure, and they arrived before distribution, which is why they survived it.

## Redesign #1: one task, several workers

Load grew, bots appeared, and we added workers. The protocol stayed stateful: a player is pinned to a worker, so most actions stay local and bus traffic stays low. The local lock survived, and a distributed lock did not appear at the same time. The first cross-player operations ran without one. Adding a friend: A's worker takes A's lock, writes the request, notifies B, and releases. B's worker takes B's lock, confirms, creates the paired request, notifies A, and releases. If both requests exist, they are friends. Each lock covers one local step, and nobody waits while holding one.

```ts
// Worker A: client calls the user API
userServer.on('friend:request', async (fromUserId, toUserId) => {
  await locks.runLocked(`player:${fromUserId}`, async () => {
    await friendRequests.create(fromUserId, toUserId);
    serviceBus.emit('friend:request', { fromUserId, toUserId });
  });
});

// Worker B: serviceBus delivers the event
serviceBus.on('friend:request', async ({ fromUserId, toUserId }) => {
  await locks.runLocked(`player:${toUserId}`, async () => {
    await friendRequests.confirm(toUserId, fromUserId);
    serviceBus.emit('friend:request.ack', { fromUserId, toUserId });
  });
});

// Worker A: notify the user that the request was accepted
serviceBus.on('friend:request.ack', async ({ fromUserId }) => {
  userServer.emit('friend:confirmed', { userId: fromUserId });
});
```

The marketplace model was simple: a player listed an item, and any other player could buy it. The first implementation was asynchronous: the buyer's worker debited the coins and emitted a purchase event; the seller's worker credited the coins, removed the item, and emitted it back; the buyer's worker added the item. Sequential locks, one at a time, fire-and-forget.

```ts
// Worker A: client calls the market API
userServer.on('market:buy', async (buyerId, sellerId, itemId) => {
  await locks.runLocked(`player:${buyerId}`, async () => {
    const coins = await getPrice(sellerId, itemId);
    await debit(buyerId, coins);
    serviceBus.emit('market:take', { buyerId, sellerId, itemId, coins });
  });
});

// Worker B: takes the coins and sends the item
serviceBus.on('market:take', async ({ buyerId, sellerId, itemId, coins }) => {
  await locks.runLocked(`player:${sellerId}`, async () => {
    await credit(sellerId, coins);
    await removeItem(sellerId, itemId);
    serviceBus.emit('market:item', { buyerId, itemId });
  });
});

// Worker A: adds the item
serviceBus.on('market:item', async ({ buyerId, itemId }) => {
  await locks.runLocked(`player:${buyerId}`, async () => {
    await addItem(buyerId, itemId);
  });
});
```

That worked until the buyer's API needed a synchronous result — success or failure — so a step had to wait for another worker. Then the lock was held across the wait. The purchase is the clearest case: A takes A's lock, sends coins to B, and waits for the item. B takes B's lock, adds the coins, sends the item, and releases. A receives the item, puts it in inventory, and releases. It looks fine until both players send coins to each other at the same time. A holds A's lock and waits for B; B holds B's lock and waits for A. Deadlock.

```ts
// Worker A handles A -> B; worker B handles B -> A
userServer.on('market:buy', async (buyerId, sellerId, itemId) => {
  await locks.runLocked(`player:${buyerId}`, async () => {
    const coins = await getPrice(sellerId, itemId);
    await debit(buyerId, coins);
    const received = await serviceBus.request('market:take', { sellerId, itemId, coins });
    await addItem(buyerId, received);
  });
});

// Callee worker: takes the seller's lock
serviceBus.on('market:take', async ({ sellerId, itemId, coins }) => {
  return locks.runLocked(`player:${sellerId}`, async () => {
    await credit(sellerId, coins);
    await removeItem(sellerId, itemId);
    return itemId;
  });
});
```

```mermaid
sequenceDiagram
    participant A as Worker A
    participant Store as Lock store
    participant B as Worker B

    A->>Store: acquire(player:A)
    Store-->>A: held
    B->>Store: acquire(player:B)
    Store-->>B: held
    A->>Store: acquire(player:B)
    Note over Store: held by B, A waits
    B->>Store: acquire(player:A)
    Note over Store: held by A, B waits
    Note over A,B: deadlock: A waits on B, B waits on A
```

The workaround was to release the lock before waiting and reacquire after.

```ts
// Worker A: release A's lock before the waiting request
userServer.on('market:buy', async (buyerId, sellerId, itemId) => {
  const coins = await getPrice(sellerId, itemId);

  await locks.runLocked(`player:${buyerId}`, () => debit(buyerId, coins));

  // market:take is the same callee handler as above
  const received = await serviceBus.request('market:take', { sellerId, itemId, coins });

  await locks.runLocked(`player:${buyerId}`, () => addItem(buyerId, received));
});
```

That is easy to write once and easy to forget in the next handler, and the bugs floated between runs. To make the misses visible, the TTL got a watchdog: if a lock was still held at the deadline, it logged, released, and let the flow continue. It caught the deadlocks we missed but did not make the design feel correct. We fixed the flows to be deadlock-free, but the lock still felt fragile, inconvenient, and wrong; every handler required too much thought about lock order and release points.

The deeper problem was ownership. The interaction was one logical operation, but its context lived inside a single worker: A's worker held A's lock, B's worker held B's lock, and their sequence lived in messages. If A's worker died after the debit but before B's credit, the next worker had to reconstruct what happened. The lock belonged to the context, not the worker, but a context bounded by one worker says nothing once it crosses to another.

Redesign #1 changed that scope: the context no longer lived inside one worker but within the call chain, passed with each message. Most distributed locks are owned by a process or worker; here the owner was a logical execution that could travel from worker to worker. That is where the store came in. Its record, one per key, was `{ contextId, workers, expiresAt }`: the logical owner, the workers that joined it, and the key's deadline. Worker B entered the same context, the store added B to the holder set, and B re-entered the lock instead of blocking. The purchase acquired both locks up front — pessimistic locking — instead of releasing and reacquiring.

```ts
const contextId = `market:${id}`;

// Worker A: takes the buyer's lock, then the seller's, in sequence
userServer.on('market:buy', async (buyerId, sellerId, itemId) => {
  await locks.runInContext(contextId, async () => {
    await locks.runLocked(`player:${buyerId}`, async () => {
      const coins = await getPrice(sellerId, itemId);
      await locks.runLocked(`player:${sellerId}`, async () => {
        await debit(buyerId, coins);
        const received = await serviceBus.request('market:take', {
          contextId, buyerId, sellerId, itemId, coins,
        });
        await addItem(buyerId, received);
      });
    });
  });
});

// Worker B: joins the same context and re-enters the seller's lock
serviceBus.on('market:take', async ({ contextId, sellerId, itemId, coins }) => {
  return locks.runInContext(contextId, () =>
    locks.runLocked(`player:${sellerId}`, async () => {
      await credit(sellerId, coins);
      await removeItem(sellerId, itemId);
      return itemId;
    }),
  );
});
```

```mermaid
sequenceDiagram
    participant A as Worker A
    participant Store as Lock store
    participant B as Worker B

    A->>Store: acquire(player:A, context=job:881)
    Store-->>A: held
    A->>Store: acquire(player:B, context=job:881)
    Store-->>A: held
    A->>B: call with contextId=job:881
    B->>Store: acquire(player:B, context=job:881)
    Store-->>B: joined, no block
    Note over Store: contextId=job:881<br/>workers={A, B}<br/>expiresAt fixed
    B->>Store: release(player:B, worker B)
    A->>Store: release(player:B, worker A)
    A->>Store: release(player:A, worker A)
```

It changed the question the lock was answering. Before, it was "which process holds this key?" After, it was "which logical execution holds this key, and which processes are currently part of it?" The second question is the one the code actually cared about.

The mechanical cost was a context id on every message and a holder set in the store. The conceptual cost was larger: the lock belonged to an execution, not a worker, and could have several participants. That helps a handoff, but it has to be request/response: the caller waits for the callee before continuing. Fire-and-forget messages create parallel branches, and a lock will not put them back in order.

After the redesign, the task code became linear again: start, acquire, do a step, hand off the context, continue. The lock knew the operation was the same even when the process was not. With Redis, one context could take several locks in sequence. In the purchase, A's worker takes A's lock, then B's, sends the coins, and waits for the item. B's worker re-enters B's held lock, adds the coins, returns the item, exits. A adds the item, releases B, releases A. The release-before-wait dance was gone. The remaining problem was order: every caller had to keep the same key order, a convention rather than a guarantee. It pushed the next redesign.

## Redesign #2: multi-key locks

The purchase was still between two players — the buyer and the seller — but the two locks had to be taken as one set, not one after another.

The natural implementation was sequential: lock the buyer, lock the seller. Under contention, two purchases could take the same keys in opposite order. Player A buys B's listing while B buys A's listing: one transaction locks A then B, the other locks B then A. Each holds its first key and waits for the second. Neither can finish. The first reproducible deadlocks appeared here: the textbook [hold-and-wait cycle](https://en.wikipedia.org/wiki/Deadlock).

```ts
// Worker A: lock the buyer, then the seller, in sequence
userServer.on('market:buy', async (buyerId, sellerId, itemId) => {
  await locks.runLocked(`player:${buyerId}`, async () => {
    const coins = await getPrice(sellerId, itemId);
    await locks.runLocked(`player:${sellerId}`, async () => {
      // debit the buyer, transfer the item, credit the seller
    });
  });
});
```

Without a multi-key lock, the fix was local: sort the keys at every call site and acquire them in the same order ([resource ordering](https://en.wikipedia.org/wiki/Deadlock_prevention_algorithms)). That breaks the cycle but spreads the same boilerplate everywhere. We added a multi-key lock to centralize it. The first version only sorted and acquired in order: it removed the inconsistent-order deadlock, but still waited while holding a partial set. If the second key was busy, the first stayed locked.

There was a fork. We could build a fair lock with a queue, or keep all-or-nothing and optimize how long locks stayed held. Fair locks are more complex and slower — see [Redisson's FairLock](https://redisson.pro/docs/data-and-services/locks-and-synchronizers/) or [etcd3 Mutex](https://github.com/microsoft/etcd3/blob/main/src/mutex.ts). Fairness increases acquire wait: you wait for everyone ahead of you. And if the queue is per key, earlier locks are held while waiting for later ones, so hold time grows too. We chose the second path.

The first all-or-nothing version was a retry loop: take the set one key at a time; if a key is busy, release what you took and retry. Then we batched it into one Redis MULTI: one round-trip instead of N, and a shorter partial window. Pass the full set; if any key is busy, release the partial set and retry the batch. It never waits while holding a partial set, so a hold-and-wait cycle cannot form. Sequential acquisitions in app code can still deadlock; this path cannot.

```ts
// Worker A: buy a listed item from another player
userServer.on('market:buy', async (buyerId, sellerId, itemId) => {
  await locks.runLocked([`player:${buyerId}`, `player:${sellerId}`], async () => {
    const coins = await getPrice(sellerId, itemId);
    // both players or neither; partial results are released
  });
});
```

```mermaid
sequenceDiagram
    participant Task
    participant Store

    Task->>Store: acquire([k1, k2])
    Store-->>Task: k1 held, k2 busy
    Task->>Store: release k1 (partial)
    Note over Task: wait for k2 (poll or wakeup)
    Task->>Store: acquire([k1, k2]) retry
    Store-->>Task: held
```

The partial set is briefly visible. That is why there is no FIFO fairness: a batch can retry while single-key work slips through, and a hot key can starve it. For this workload, that was the right trade.

The TTL tightened here too. With multi-player operations, we settled on roughly 10–20 seconds: the upper end of observed hold times plus room for a retry, chosen to fail before a stuck task could block a group of players for too long. That number is not universal.

Call-site traces found the long holds. A lock was supposed to cover an in-memory update, but the trace showed it wrapping a call to an external service. We stopped using the data lock for service calls. Data operations kept their player lock; service calls took a separate lock. A slow remote call no longer sat inside the critical section for player state. Automated tests covered the failure modes: partial acquisition, release on failure, expiry, and stale release.

After this redesign, locks became easier to use, not harder. A group operation could take all its keys in one place and reason about one outcome. The lock had grown a new unit, the key set, but the caller's code got simpler.

## Two different problems called "lock"

There is a temptation to use a lock for every consistency problem; it leads to bad designs. Two jobs get called "lock", with different costs.

The first is mutual exclusion around a critical step. Two workers want to update the same player, send the same receipt to Apple, or apply the same purchase. The step is bounded, the key set is known, and holding a lock for its duration is acceptable.

The second is workflow correctness over several steps. Charge the card, reserve inventory, write the ledger, send mail. If step three fails, you may need to undo step two. The textbook answer is a [SAGA](https://microservices.io/patterns/data/saga.html). We did not use one. An async method acquired the locks pessimistically and called the operations in order. The order was code statement order, not a business process. Remote calls looked local: the request carried the context, re-entered the lock, and serialized exceptions, so `try/catch` worked.

That is weaker than a SAGA: no durable state or resume. A hard remote failure can kill the process and expire locks, but the bus retries, so it is rare. SAGAs mean real compensation code; not worth it, and nobody would have given us the time. Preflight plus a pessimistic lock closed most of the gap.

A timed reservation — TCC's Try/Confirm, or the reservation pattern — covers similar ground differently. Freeze the asset (coins, inventory) with a TTL, do the rest of the work, then confirm the freeze into a real debit. If something fails, the freeze expires on its own. This is not a SAGA: there is no explicit compensation, just expiry. It is not a lock either: it reserves value instead of serializing access. It works when the asset can sit frozen for the TTL and the confirmation is idempotent. See [TCC](https://karthiksukumaran.com/blog/try-confirm-cancel/) and [Reservation-Then-Commit](https://appscale.blog/en/blog/microservices-pattern-two-phase-commit-alternatives-saga-tcc-outbox-reservation-2026).

None of this makes the lock a correctness proof. The lock serializes cooperating clients — a coordination and efficiency mechanism. It does not make the write correct: a stale holder can keep running after its lease expires. Correctness belongs to the resource, which guards itself with a version or a [compare-and-swap](https://en.wikipedia.org/wiki/Compare-and-swap); [Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) draws the same line. Neither replaces the other.

A softer alternative is a delta transaction — a [compare-and-set](https://en.wikipedia.org/wiki/Compare-and-swap) on the invariant. Instead of reading a balance, checking it, and writing a new value, you apply a guarded change:

```sql
UPDATE accounts
SET balance = balance - 100
WHERE id = 42 AND balance >= 100;
```

If one row is affected, the change applied; if zero, the invariant failed. Deltas pass more often than version checks because they reject only when the invariant is actually violated: two concurrent debits of 100 from a balance of 250 can both pass, where a version check would reject one.

A delta is not a [fencing token](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html). It guards an invariant at write time and checks the affected row count. Fencing is about rejecting a writer that held an expired lease. They are related defenses, not the same mechanism.

There is a separate cache problem. You can read and update the cache under a lock, plain or read-write, or overwrite the cached value only when a version tag is newer. We usually chose the version tag; when a tag was hard to form, we used a lock, which is simpler to write but adds a couple of round-trips. Cache convergence is separate from lock, version/fencing, and delta.

In practice, we reached for neither a SAGA nor fencing tokens; delta transactions and timed freezes covered the cases we hit. They are simpler and recover on their own: a rejected delta fails cheaply, an unconfirmed reservation expires. That is not a universal replacement — multi-step flows over non-reservable resources still need compensation, and a stale writer on an unversioned resource still needs a version check or a fence — but for our cases it was enough.

## The lock domain: context, not thread

A lock needs an answer to one question before it needs a store: who is the same owner?

A Java `ReentrantLock` answers with a thread. A thread that already holds the lock can enter again; another thread cannot. A JavaScript async lock answers with a task or a call chain, because there is no thread-local storage to hang ownership on. The runtime gives us promises and [AsyncLocalStorage](https://nodejs.org/api/async_context.html), not threads.

`drlock` answers with a portable context id. The context is the logical execution: a request, an RPC call, a timer call, or a job that moves between workers. The context id can cross an HTTP boundary, a gRPC call, or a queue message. The worker id is only where the context is currently running.

Another model works without a stable owner. Each acquire returns a unique lease id, and the task carries the `[key, leaseId]` pairs it holds, including across worker boundaries. Release is by `[key, leaseId]`; reentry means finding the matching key. I have seen this work in production, so it is not a straw man. It avoids a stable owner id, but the pair list leaks into every call and message. It is also harder to inspect: with a context id, the store shows which context holds which key during a deadlock investigation; with lease pairs, you have to ask every worker what it holds. One context id is simpler to pass, reason about, and inspect.

That distinction is the whole design. The store record keeps a holder set because a context can have more than one worker inside it at a time, but the logical owner is still the context.

Context ids need to be stable, unique, and one-shot. Stable means the same logical task uses the same id on every step. Unique means two unrelated executions never collide. One-shot means you do not reuse an id for a new execution after the first one finishes; a retry that is part of the same task can reuse it, a new task cannot.

The library generates a UUID by default. In one deployment, we used a custom generator from a worker label, the process start time, and a counter: `<pod-name>:<process-start-time>:<counter>`. The pod name came from a [StatefulSet](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/), the start time separated restarts, and the counter separated jobs in one process. It was collision-free under those assumptions; reuse pod names without a start time and it stops being safe.

The failure modes are symmetric. A context that is too broad lets unrelated work join the same lock and bypass mutual exclusion. A context that is too narrow loses reentrancy and turns a nested call into a deadlock. A collision joins two unrelated executions and gives them shared locks they never asked to share.

A request id can be a good context if the whole request is one logical execution. It is a bad context if the request forks into independent jobs that must not share locks. In that case, the fork needs new context ids, not a broader one.

The context is not a transaction. It can touch several keys over its lifetime, and those keys are not atomic as a group unless you acquire them as a group. It is also independent of the store. You can move from Redis to PostgreSQL without changing what the context means; only the record layout and atomic operations change. That portability was the point of separating the domain from the backend.

It is also not a thread. Two branches of the same context can run concurrently, which is useful for a handoff and dangerous for parallel work.

## Local reentry is almost free

The cheap local reentry was not a design goal. It fell out of the local-first implementation.

When a context already holds a key in this process, a nested acquire for the same key does not touch the store. It increments an in-memory count. The store is touched only at the boundaries: zero to one on the first acquire, one to zero on the final release. No new store lease, no extra watchdog, no network round-trip.

The practical effect is usually one store round-trip per request or task, not one per lock call. A task can acquire a broad lock at the edge, then call business operations that lock the same key without another store round-trip; those calls do not need to know whether the caller already holds it.

```ts
// Worker A: request handler
userServer.on('request', async () => {
  // Outer acquire: one store round-trip
  await locks.runLocked('player:4172', async () => {
    // Inner acquire: local refcount only
    await locks.runLocked('player:4172', async () => {
      // critical section
    });
  });
});
```

```mermaid
sequenceDiagram
    participant Code
    participant Manager
    participant Store

    Code->>Manager: runLocked(key)
    Manager->>Store: acquire (count 0 to 1)
    Store-->>Manager: held
    Code->>Manager: nested runLocked(key)
    Note over Manager: local count 1 to 2, no store call
    Code->>Manager: inner release
    Note over Manager: local count 2 to 1
    Code->>Manager: outer release
    Manager->>Store: release (count 1 to 0)
    Store-->>Manager: free
```

This is also why nested same-key acquires stopped self-deadlocking. In a non-reentrant lock, a call that takes the same key as its caller waits forever. With local reentry, the nested call increments a counter and continues.

A database-first design might have made a different choice. If every reentry went to the store, the lock would be simpler to reason about across processes, but a nested call would pay a round-trip and possibly create another lease. Our local-first path avoided that cost by accident.

Local reentry is local. If worker B joins the same context, B touches the store because it has no local count for that key yet; the join is not free. The cheap path is only for the worker that already holds the key.

Reentry is also keyed by context, not by process. Two different contexts in the same process still contend for the same key, because they are different owners.

A nested acquire can request a longer TTL, but it does not extend the existing lease. The deadline was fixed at the first acquisition. If the inner code asks for 30 seconds while the outer lease has 10 seconds left, the manager warns, because the inner code may assume a longer lifetime than the context actually has. That warning is deliberate. Silently extending the lease would turn a nested call into a renewal mechanism.

Cheap reentry is the reason fine-grained locking became practical. We could put a lock around the operation that needed it, including inside business-logic functions, instead of pushing the lock up to the caller or dropping it for speed.

## Cross-process reentrancy: sequential steps, not parallel branches

The context id was stable and unique. Generating it was never the hard part. The hard part was what happened when two workers entered the same context at the same time.

Worker A acquires `player:4172` under context `job:881`. Worker B joins the same context and acquires the same key. The store adds B to the holder set; B does not block. Both workers believe they hold the lock, and both are right: the context holds it. The lock does not serialize them; they may run concurrently.

That is the deliberate sharp edge. Reentrancy is for sequential steps inside one task, not parallel branches. Worker A does step one, hands the context to B, and B does step two; the join makes that handoff possible without a second ownership model. If two branches of the same context run at once, they join instead of contending, and the mutual exclusion the lock was supposed to provide is gone for that pair.

The same property can break ordering: a payment meant to run before releasing inventory can run after it, because the lock is an identity, not a barrier.

Many tasks can run in parallel; each stays sequential. The rule is about the shape inside one context, not the number of contexts.

To pass the context, put the id in the HTTP header, the gRPC metadata, or the queue message, and call `runInContext(id, fn)` on the other side. On the receiving side, the id is not enough; the worker must enter it before acquiring any lock. Calling `runLocked` outside a context creates a fresh context, which will contend instead of joining.

```ts
// Worker A: start the logical task
userServer.on('market:start', async () => {
  const contextId = `market:${id}`;

  await locks.runInContext(contextId, () =>
    locks.runLocked('player:4172', async () => {
      // first step
    }),
  );
});

// Worker B: service event joins the same context
serviceBus.on('market:continue', async ({ contextId }) => {
  await locks.runInContext(contextId, () =>
    locks.runLocked('player:4172', async () => {
      // both workers may run concurrently; sequence the handoff yourself
    }),
  );
});
```

Independent work should get its own context and contend for the key, or be routed through a queue so the ordering is explicit; joining unrelated work gives it shared locks and shared reentrant state it never asked for.

A join also does not extend the TTL. The deadline belongs to the logical task and is fixed at the first acquisition; otherwise a task could hop between workers and extend itself indefinitely. If the task needs more time, choose a larger TTL before the first acquire.

A join also does not prevent duplicate execution. Worker A can hand off to B and keep running, and both can do the same step. The lock will not stop them, because they are the same context. The handoff has to be sequenced in application code: use a request/response call and wait for B before A continues, or make A stop, or make the step idempotent, or let a queue enforce the order.

That is the trade-off I would make again. Cross-process reentrancy made the task code linear. It made sequence depend on the handoff. Name the edge and keep it sequential.

Applicability is the ironic part. This does not make the lock useless for a monolith: one worker owns a player, and nested calls re-enter the same key without another store round-trip. The established tools cover this: [Redisson](https://github.com/redisson/redisson)'s `RLock` and [Curator](https://curator.apache.org/docs/recipes-shared-reentrant-lock/)'s `InterProcessMutex` (both Java) are mature reentrant distributed locks, though their reentrancy is tied to a thread or process. On Node the field is thinner: [`node-redlock`](https://github.com/mike-marcacci/node-redlock) and [`redis-semaphore`](https://www.npmjs.com/package/redis-semaphore) are usable distributed mutexes but not reentrant; [`async-lock`](https://github.com/rogierschouten/async-lock) is reentrant only inside one process; [`node-redisson`](https://github.com/smilecc/node-redisson) adds a watchdog but does not make reentrancy the abstraction. Even for a monolith, this is not a solved choice on Node.

What became less useful was cross-worker reentrancy. That part fits microservices well: a task fans out across services, and the context carries ownership through the chain. But we were moving toward a scalable monolith. After distributed locks arrived, most data operations ran locally on the worker where the task started; other workers only got notifications that player data had changed. That removed most cross-worker locking. It is still needed for tricky flows that cannot be pinned to one worker, but it is no longer the default: the cross-worker part fits the architecture we moved away from better than the one we moved toward.

The next part starts with the lease itself: why the TTL is fixed, what the watchdog can and cannot stop, and how multi-key acquisition avoids hold-and-wait without pretending to be fair.

## See also

- Martin Kleppmann, *How to do distributed locking* — efficiency vs correctness locks, fencing tokens, the Redlock critique. <https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html>
- Redis, *Distributed Locks with Redis* — the Redlock algorithm. <https://redis.io/docs/latest/develop/use/patterns/distributed-locks/>
- Salvatore Sanfilippo (antirez), *Is Redlock safe?* — the other side of the fencing argument. <https://antirez.com/news/101>
- Apache Curator, *Shared Reentrant Lock* — a ZooKeeper reentrant lock. <https://curator.apache.org/docs/recipes-shared-reentrant-lock/>
- Redisson, *Locks and synchronizers* — reentrant, fair, MultiLock, watchdog. <https://redisson.pro/docs/data-and-services/locks-and-synchronizers/>
- Alibaba Cloud, *Implementation Principles and Best Practices of Distributed Lock* — a practical survey. <https://www.alibabacloud.com/blog/implementation-principles-and-best-practices-of-distributed-lock_600811>
- Microsoft, *etcd3 Mutex* — a queued mutex with a fencing token and lease keepalive. <https://github.com/microsoft/etcd3/blob/main/src/mutex.ts>
- C. Gray and D. Cheriton, *Leases: An Efficient Fault-Tolerant Mechanism for Distributed File Cache Consistency* (1989). <https://doi.org/10.1145/74850.74870>
- Mike Burrows, *The Chubby lock service for loosely-coupled distributed systems*. <https://research.google/pubs/pub27897/>
- Michael Naeem, *Coordinating Work with Advisory Locks* — PostgreSQL advisory-lock patterns. <https://blog.michaelsam94.com/postgres-advisory-locks-patterns/>
- microservices.io, *Saga*. <https://microservices.io/patterns/data/saga.html>
- Karthik Sukumaran, *Try-Confirm/Cancel (TCC): Reserve First, Commit Later*. <https://karthiksukumaran.com/blog/try-confirm-cancel/>
- AppScale, *2PC Alternatives: Saga vs TCC vs Outbox vs Reservation*. <https://appscale.blog/en/blog/microservices-pattern-two-phase-commit-alternatives-saga-tcc-outbox-reservation-2026>
- Node.js, *Async context tracking* (AsyncLocalStorage). <https://nodejs.org/api/async_context.html>

