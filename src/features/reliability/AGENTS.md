# Reliability contracts

Storage-independent outbox/inbox/deferred/deferred-inbound/cursor/claim contracts, backoff, retention windows and a memory test store. Production uses SQL. No network, SQL or protocol codec logic here.

Invariants: atomic claims with lease/attempt fencing; one worker per portal order; requeue same job ID; terminal jobs never re-claim; sent/dead/uncertain/abandoned payloads cleared, blocked retains payload until requeue/discard/30-day expiry. `EnqueueWithEcho` persists job+echo marker atomically. Inbound dedup is two-phase Claim→Commit/Release; content is never a key. Backoff is capped exponential with bounded jitter; retention never deletes active queued/unexpired state. MemoryStore mirrors SQL contracts for tests only (lease expiry, rollback, idempotency). Comments/retention docs must distinguish abandoned/terminal expiry from active work.
