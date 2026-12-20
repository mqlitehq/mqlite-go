# Changelog

## Unreleased

## v0.1.3 — 2026-12-20

Release target on `main`. Confirm the tag, archives, `SHA256SUMS`, and
completed qualification record on
[GitHub Releases](https://github.com/mqlitehq/mqlite-go/releases/tag/v0.1.3)
before installing. Preserves the Go 1.13 source floor and standard-library-only
runtime dependency contract.

- Export `ErrUnavailable` and map HTTP `503` with `code: "unavailable"` to it for
  ordinary RPCs. It means the broker confirmed the request did not commit
  (write backpressure, confirmed pre-COMMIT contention, or graceful drain), so a
  retry with backoff is safe; honor `Retry-After`. It is distinct from
  `ErrOutcomeUnknown` (`503 outcome_unknown`), where the write may have committed
  and must be reconciled with `MessageID` dedup or an idempotent business key
  instead of being resent blindly. Destructive queue and subscription deletion
  keeps `ErrOutcomeUnknown` for every HTTP 5xx. Callers that treated every
  `503` alike should review their retry policy.
- Confirm received messages that need an initial lease check in one fenced
  `RenewBatch` request before dispatching handlers, keeping the earliest
  original watchdog and ordered single-message fallback on older brokers.
- Isolate expired and short-deadline batch members in `Receiver` so an expired
  or near-expiry delivery is skipped individually (letting the broker's lease
  reaper reclaim it safely) without discarding or aborting healthy sibling
  deliveries in the same batch.
- With auto-renew enabled, finish a healthy in-flight renewal before handoff and
  continue renewing through the bounded 30-second Complete/Abandon confirmation
  budget (up to fifteen seconds per settlement attempt), reporting exhausted
  transient confirmation as `ErrOutcomeUnknown` while retaining the last cause.
- Use a valid `X-Mqlite-Server-Elapsed-Ms` response header to exclude broker
  processing from lease clock uncertainty while retaining the full RPC duration
  for renewal scheduling and request budgets.

## v0.1.2 — 2026-11-17

Published with maintainer-approved bounded qualification. The planned 24/48-hour
acceptance and eight spaced Turso windows were not completed; see the
[release notes](https://github.com/mqlitehq/mqlite-go/releases/tag/v0.1.2) for the
completed verification and its limits.

- Reject negative or positive sub-millisecond `Message.Abandon` delays before
  sending an HTTP request (MQLITE-156). Zero remains immediate; valid positive
  delays retain their existing millisecond precision and settlement identity.

- Validate each received batch before exposing any message: reject null entries,
  nonpositive or repeated sequence numbers, and missing Peek-Lock fencing tokens.
  Preserve valid empty bodies, empty batches and tokenless ReceiveAndDelete.
  A malformed destructive Receive remains `ErrOutcomeUnknown`; managed Peek-Lock
  recovery keeps the original receive-attempt ID without dispatching a prefix.

- Reject negative and JSON null sequence entries in successful Send replies
  (MQLITE-188). Such malformed acknowledgements return `ErrOutcomeUnknown` without
  replaying Send. Preserve valid zero slots and repeated positive dedup sequences.


- Write the complete `mqlitec receive` JSON batch before auto-completing any
  message (MQLITE-148). Failed or partial stdout writes leave the whole batch
  unsettled, and a closed stdout handle is rejected before claiming. Preserve
  printed output and the error when subsequent settlement fails.

- Preserve a fixed conservative lease estimate when legacy `Renew` replies carry
  no deadline. Repeated successful renewals no longer shorten later lease
  windows; each request still obeys its own bounded watchdog (MQLITE-196).

- Bound managed Receive reconnection: keep one receive-attempt ID, replay the
  first transient failure with no client-generated delay, then use equal-jitter
  exponential delays with a 500ms base and 3s generated cap. Valid `Retry-After`
  hints on HTTP 429 and 503 may raise one delay up to a separate 60s cap. A hint
  that raises the generated delay is reported before waiting, including on the
  first failure; cancellation remains immediately interruptible.
- Reject queue lock durations outside the broker's supported 1-second through
  1-hour range before sending a CreateQueue request. Zero still selects the
  broker's documented default, and both range endpoints are valid. This
  client-side check does not alter an existing queue or a lease already issued.
- Make managed delivery recovery exact: retain one receive-attempt ID across
  transient retries, replay ambiguous Complete/Abandon operations, retry lease
  renewal within the known lease window, and cancel the message-scoped handler
  once ownership can no longer be confirmed.
- Translate broker response time (`X-Mqlite-Server-Time-Ms`, with HTTP `Date` as
  an older-broker fallback) into a conservative local monotonic lease deadline.
  Measured response RTT starts renewal early without extending a still-usable
  exact mapped lease watchdog. An already-expired conservative long-poll lower
  bound gets one bounded confirmation before dispatch. Coarse `Date` horizons
  use bounded untrusted confirmation, pathologically short exact leases fail
  closed instead of hot-looping, and a missing-header degraded mode is reported
  once through the error handler and never schedules from an untrusted raw
  absolute deadline. Document that this fallback requires a lock comfortably
  above its 250ms cadence plus network latency when both headers are stripped.
- Retry a broker-produced HTTP 499 in managed exact-operation loops while the
  controlling context remains live. This prevents an older broker or
  intermediary cancellation response from stopping a Receiver without retrying
  caller cancellation, and Receive retains the same attempt ID.
- Stop managed receiving before releasing handler capacity when renewal returns
  a permanent authentication or permission error. A synchronous error callback
  can no longer leave a window for one more claim with rejected credentials.
- Fence a replayed receive with one broker renewal even when managed auto-renew
  is disabled. This avoids discarding a broker-valid lease solely because the
  client wall clock is ahead.
- Reuse a tuned owned HTTP connection pool, reject every RPC redirect, expose
  HTTP status through `HTTPError`, and bound successful and error responses.
  When the process-wide `http.DefaultTransport` is a wrapper, the wrapper is
  preserved and remains externally owned; callers are responsible for its pool
  sizing and lifecycle.
- Let `errors.Is(err, ErrNotFound)` also match queue-not-found responses while
  retaining the more specific `ErrQueueNotFound` match.

## v0.1.1 — 2026-10-28

- Present the package as MQLite Remote Client for Go while preserving its
  repository, module, import, package, and CLI names.
- Derive managed auto-renew cadence from half the initially observed remaining
  lease, including sub-two-second leases; retry one transient renewal and stop
  the renewal loop before terminal settlement.
- Sanitize malformed connection-string errors, reject ambiguous userinfo and
  query forms, and request JSON explicitly from HTTP endpoints.
- Reject nil batch inputs and incomplete, reordered, or internally inconsistent
  batch settlement acknowledgements instead of panicking or accepting malformed
  success responses.
- Compare linked size with an equivalent handwritten HTTP/JSON Status client so
  the Go network stack is not misreported as SDK-specific overhead.
- Document and continuously verify the supported long-lived topic-listener
  pattern: a permanent subscription consumed by one managed `Receiver.Run`,
  with explicit competing-consumer, fan-out, monitoring, and at-least-once
  boundaries.

## v0.1.0 — 2026-10-27

- Add the standard-library-only remote MQLite SDK with a Go 1.13 source floor.
- Cover queue data-plane operations, fenced settlement, managed receiving,
  queue/subscription lifecycle, fixed subscription TTL, DLQ operations, and
  broker status.
- Add `mqlitec`, a current-Go-built diagnostic client.
- Verify Go 1.13.15, Go 1.18.10, current stable, a real v0.4.1 broker, dependency
  isolation, release binaries, and linked size.
