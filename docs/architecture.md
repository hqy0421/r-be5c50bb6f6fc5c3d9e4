# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Name reservations

When a withdrawal removes a key's **last** active source, the consumer reserves the display key for a bounded retention window rather than letting any qualified source immediately take it over. The reservation is stored in `name_holds`, keyed by `namespace/name`, and records the source cluster, service UID, withdrawal epoch and absolute deadline.

- **During the window** the import is absent, but a different source arriving under the same name is deferred: it stays recorded in `remote_exports`, is listed in the decision's rejected sources, and projects nothing.
- **The holding source returns legitimately** — the same `(cluster_id, service_uid)` with an export epoch strictly greater than the withdrawn epoch and not itself withdrawn — the reservation is cancelled and the name is projected again. This is the short-link recovery path.
- **Old messages cannot cancel the reservation.** A replayed withdrawal is a duplicate sequence, and a stale non-withdrawn export is rejected by epoch monotonicity, so neither alters the deadline. A duplicate withdrawal, or a restart, reuses the persisted deadline.
- **After expiry** a waiting qualified source takes the key. A fresh decision revision with the reason `reservation expired; takeover allowed` is written, and a `takeover` receipt records the change.

Reservations are evaluated against the store clock and released by the reconcile pass, so expiry is derived from the persisted deadline, never from process lifetime. A withdrawal that leaves another source still serving the key does **not** start a reservation: shared names keep their existing coalescing behavior. The reservation is keyed to its own display name and never touches imports for other keys.

The `/v1/holds` and `/v1/holds/{namespace}/{name}` endpoints expose reservations, and `GET /v1/imports/{namespace}/{name}` includes a `hold` field when one protects the key. `GET /v1/audit` reports `HOLD_WITH_LIVE_IMPORT` and `HOLD_SOURCE_ACTIVE` inconsistencies.

## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3. Schema version 4 adds a durable name-reservation table; the upgrade is additive, so every established import survives it. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.
