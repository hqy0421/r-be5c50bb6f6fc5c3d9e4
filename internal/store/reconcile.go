package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

// ApplyInbox is the atomic receive-to-projection boundary. It updates the
// remote source view, computes the current multi-source decision, materializes
// endpoints and their source references, writes a receipt, and only then lets
// the inbound acknowledgement advance.
func (s *Store) ApplyInbox(ctx context.Context, sourceCluster string, sequence int64) (Decision, *Receipt, error) {
	if err := s.ensureOpen(); err != nil {
		return Decision{}, nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Decision{}, nil, fmt.Errorf("begin apply transaction: %w", err)
	}
	defer tx.Rollback()
	var recordJSON, status string
	err = tx.QueryRowContext(ctx, `SELECT record_json,status FROM inbox WHERE source_cluster=? AND sequence=?`, sourceCluster, sequence).
		Scan(&recordJSON, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return Decision{}, nil, ErrNotFound
	}
	if err != nil {
		return Decision{}, nil, fmt.Errorf("read inbox row: %w", err)
	}
	if status == "applied" {
		var record ExportRecord
		if err := unmarshalJSON(recordJSON, &record); err != nil {
			return Decision{}, nil, err
		}
		decision, err := decisionTx(ctx, tx, record.Key())
		return decision, nil, err
	}
	if status != "received" {
		return Decision{}, nil, fmt.Errorf("inbox row is %s", status)
	}
	var record ExportRecord
	if err := unmarshalJSON(recordJSON, &record); err != nil {
		return Decision{}, nil, err
	}
	if err := record.Validate(); err != nil {
		return Decision{}, nil, err
	}
	var existingEpoch int64
	var existingDigest string
	err = tx.QueryRowContext(ctx, `SELECT epoch,digest FROM remote_exports WHERE source_cluster=? AND service_uid=?`, sourceCluster, record.ServiceUID).
		Scan(&existingEpoch, &existingDigest)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Decision{}, nil, fmt.Errorf("read remote export head: %w", err)
	}
	if err == nil && record.Epoch < existingEpoch {
		return Decision{}, nil, fmt.Errorf("%w: remote export current=%d supplied=%d", ErrStaleGeneration, existingEpoch, record.Epoch)
	}
	if err == nil && record.Epoch == existingEpoch && record.Digest != existingDigest {
		return Decision{}, nil, fmt.Errorf("same export epoch changed payload: %w", ErrDigestMismatch)
	}
	now := s.now()
	// Read the reservation before the remote view changes so the reconciliation
	// can tell a legitimately returned source from a different source trying
	// to take the name during the retention window.
	hold, err := holdTx(ctx, tx, record.Key())
	if err != nil {
		return Decision{}, nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO remote_exports(
		source_cluster,service_uid,namespace,name,epoch,generation,withdrawn,record_json,digest,received_sequence,updated_at
	) VALUES(?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(source_cluster,service_uid) DO UPDATE SET namespace=excluded.namespace,name=excluded.name,epoch=excluded.epoch,
		generation=excluded.generation,withdrawn=excluded.withdrawn,record_json=excluded.record_json,digest=excluded.digest,
		received_sequence=excluded.received_sequence,updated_at=excluded.updated_at`, sourceCluster, record.ServiceUID,
		record.Namespace, record.Name, record.Epoch, record.Generation, boolInt(record.Withdrawn), recordJSON, record.Digest,
		sequence, dbTime(now)); err != nil {
		return Decision{}, nil, fmt.Errorf("write remote export: %w", err)
	}
	// When this withdrawal empties the name and no live reservation already
	// protects it, a new reservation is about to be created. Reflect it in the
	// decision now so the withdrawal's own receipt and reason describe the
	// reservation it established.
	displayHold := hold
	if record.Withdrawn {
		active, err := namedSourceIDsTx(ctx, tx, record.Key())
		if err != nil {
			return Decision{}, nil, err
		}
		if len(active) == 0 && (hold == nil || !hold.Live(now)) {
			displayHold = &Hold{Key: record.Key(), SourceCluster: sourceCluster, ServiceUID: record.ServiceUID,
				WithdrawEpoch: record.Epoch, HoldUntil: now.Add(s.holdDuration()), CreatedAt: now}
		}
	}
	decision, err := reconcileTx(ctx, tx, record.Key(), now, displayHold, "")
	if err != nil {
		return Decision{}, nil, err
	}
	if err := s.reconcileHoldTx(ctx, tx, decision, sourceCluster, record, now); err != nil {
		return Decision{}, nil, err
	}
	if err := projectTx(ctx, tx, decision, now); err != nil {
		return Decision{}, nil, err
	}
	kind := "projected"
	detail := "remote export applied"
	switch {
	case record.Withdrawn && decision.HoldingSource != "" && decision.HoldUntil != nil:
		kind = "held"
		detail = "withdrawal retained name; reservation prevents takeover"
	case record.Withdrawn:
		kind = "withdrawn"
		detail = "source removed and remaining references preserved"
	case decision.Reclaimed:
		kind = "reclaimed"
		detail = "returning source cancelled name reservation with a newer export"
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO receipts(kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at)
		VALUES(?,?,?,?,?,?,?,?,?)`, kind, sourceCluster, record.ServiceUID, record.Epoch, sequence, record.Namespace,
		record.Name, detail, dbTime(now))
	if err != nil {
		return Decision{}, nil, fmt.Errorf("write projection receipt: %w", err)
	}
	receiptID, err := result.LastInsertId()
	if err != nil {
		return Decision{}, nil, fmt.Errorf("read receipt id: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE inbox SET status='applied',applied_at=?,error='' WHERE source_cluster=? AND sequence=?`,
		dbTime(now), sourceCluster, sequence); err != nil {
		return Decision{}, nil, fmt.Errorf("mark inbox applied: %w", err)
	}
	if err := advanceInboundAck(ctx, tx, sourceCluster, now); err != nil {
		return Decision{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return Decision{}, nil, fmt.Errorf("commit projection: %w", err)
	}
	receipt := &Receipt{ID: receiptID, Kind: kind, SourceCluster: sourceCluster, ServiceUID: record.ServiceUID,
		Epoch: record.Epoch, Sequence: sequence, ImportKey: record.Key(), Detail: detail, CreatedAt: now}
	return decision, receipt, nil
}

// reconcileTx computes the decision for a key. It ranks the currently active
// source exports but never lets a different source displace a live name
// reservation: the holding source may rejoin with a legitimate newer export,
// and everyone else waits for the reservation to expire.
func reconcileTx(ctx context.Context, tx *sql.Tx, key ServiceKey, now time.Time, hold *Hold, reasonOverride string) (Decision, error) {
	all, err := sourceExportsTx(ctx, tx, key)
	if err != nil {
		return Decision{}, err
	}
	decision := Decision{Key: key, RejectedSources: make(map[string]string), CreatedAt: now}
	var currentRevision int64
	err = tx.QueryRowContext(ctx, `SELECT revision FROM decision_heads WHERE namespace=? AND name=?`, key.Namespace, key.Name).Scan(&currentRevision)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Decision{}, fmt.Errorf("read decision head: %w", err)
	}
	decision.Revision = currentRevision + 1
	if hold != nil && hold.Live(now) {
		decision.HoldingSource = hold.SourceCluster
		until := hold.HoldUntil
		decision.HoldUntil = &until
	}
	candidates, reclaimed := rankSources(all, hold, now)
	if reclaimed {
		decision.Reclaimed = true
		decision.HoldingSource = ""
		decision.HoldUntil = nil
	}
	if len(candidates) == 0 {
		if decision.HoldingSource != "" {
			decision.Reason = "name reserved after source withdrawal"
			for _, source := range all {
				if source.Record.SourceCluster != decision.HoldingSource {
					decision.RejectedSources[source.Record.SourceCluster] = "name reserved after source withdrawal"
				}
			}
			sort.Strings(decision.ActiveSources)
		} else {
			decision.Reason = "no active sources"
		}
	} else {
		winner := candidates[0]
		decision.Ports = CanonicalPorts(winner.Record.Ports)
		for _, source := range candidates {
			if !ContractsEqual(decision.Ports, source.Record.Ports) {
				decision.RejectedSources[source.Record.SourceCluster] = "port contract conflicts with higher-priority source"
				continue
			}
			decision.ActiveSources = append(decision.ActiveSources, source.Record.SourceCluster)
		}
		switch {
		case decision.Reclaimed:
			decision.Reason = "returning source reclaimed name before reservation expiry"
		case reasonOverride != "":
			decision.Reason = reasonOverride
		default:
			decision.Reason = "compatible sources projected"
		}
		endpointMap := make(map[string]ProjectedEndpoint)
		for _, source := range candidates {
			if _, rejected := decision.RejectedSources[source.Record.SourceCluster]; rejected {
				continue
			}
			for _, endpoint := range source.Record.Endpoints {
				current, ok := endpointMap[endpoint.UID]
				if ok && (current.Host != endpoint.Host || current.InstanceGeneration != endpoint.InstanceGeneration) {
					decision.RejectedSources[source.Record.SourceCluster] = "endpoint uid conflicts with another active source"
					continue
				}
				if !ok {
					current = ProjectedEndpoint{UID: endpoint.UID, Host: endpoint.Host, InstanceGeneration: endpoint.InstanceGeneration}
				}
				current.Sources = appendUnique(current.Sources, source.Record.SourceCluster)
				endpointMap[endpoint.UID] = current
			}
		}
		for _, endpoint := range endpointMap {
			sort.Strings(endpoint.Sources)
			decision.Endpoints = append(decision.Endpoints, endpoint)
		}
		sort.Slice(decision.Endpoints, func(i, j int) bool { return decision.Endpoints[i].UID < decision.Endpoints[j].UID })
		sort.Strings(decision.ActiveSources)
	}
	decisionJSON, err := marshalJSON(decision)
	if err != nil {
		return Decision{}, fmt.Errorf("marshal decision: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO decisions(namespace,name,revision,decision_json,created_at) VALUES(?,?,?,?,?)`,
		key.Namespace, key.Name, decision.Revision, decisionJSON, dbTime(now)); err != nil {
		return Decision{}, fmt.Errorf("write decision: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO decision_heads(namespace,name,revision) VALUES(?,?,?)
		ON CONFLICT(namespace,name) DO UPDATE SET revision=excluded.revision`, key.Namespace, key.Name, decision.Revision); err != nil {
		return Decision{}, fmt.Errorf("write decision head: %w", err)
	}
	return decision, nil
}

// rankSources narrows the active source exports to the set allowed to compete
// for the name right now. Absent a live reservation all sources compete. With
// a live reservation only the holding source may re-enter, and only through a
// legitimate newer export (higher epoch than the reservation recorded and not
// withdrawn). Every other source stays deferred until the reservation expires;
// a competing source must not win merely because the holder returned.
func rankSources(all []SourceExport, hold *Hold, now time.Time) ([]SourceExport, bool) {
	if hold == nil || !hold.Live(now) {
		return all, false
	}
	var holder []SourceExport
	for _, source := range all {
		if source.Record.SourceCluster == hold.SourceCluster && source.Record.ServiceUID == hold.ServiceUID &&
			!source.Record.Withdrawn && source.Record.Epoch > hold.WithdrawEpoch {
			holder = append(holder, source)
		}
	}
	if len(holder) > 0 {
		return holder, true
	}
	return nil, false
}

type rowQuerier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func holdTx(ctx context.Context, q rowQuerier, key ServiceKey) (*Hold, error) {
	var hold Hold
	var untilText, createdText string
	err := q.QueryRowContext(ctx, `SELECT source_cluster,service_uid,withdraw_epoch,hold_until,created_at FROM name_holds
		WHERE namespace=? AND name=?`, key.Namespace, key.Name).
		Scan(&hold.SourceCluster, &hold.ServiceUID, &hold.WithdrawEpoch, &untilText, &createdText)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read name reservation: %w", err)
	}
	hold.Key = key
	hold.HoldUntil, err = parseDBTime(untilText)
	if err != nil {
		return nil, err
	}
	hold.CreatedAt, err = parseDBTime(createdText)
	if err != nil {
		return nil, err
	}
	return &hold, nil
}

// reconcileHoldTx persists the reservation consequence of a decision.
//
// A reservation is created only when the applying withdrawal removes the key's
// last active source, so shared names keep their earlier sharing behavior. It
// is keyed by the source and export epoch that owned the name, so a duplicate
// withdrawal for the same owner cannot push the deadline out, while a
// different source arriving during the window is prevented from taking the
// name at all. A legitimate early return by the holding source cancels it.
func (s *Store) reconcileHoldTx(ctx context.Context, tx *sql.Tx, decision Decision, source string, record ExportRecord, now time.Time) error {
	current, err := holdTx(ctx, tx, decision.Key)
	if err != nil {
		return err
	}
	if len(decision.ActiveSources) > 0 {
		// A live projection owns the name; no reservation may linger.
		if current != nil {
			if _, err := tx.ExecContext(ctx, `DELETE FROM name_holds WHERE namespace=? AND name=?`, decision.Key.Namespace, decision.Key.Name); err != nil {
				return fmt.Errorf("clear name reservation: %w", err)
			}
		}
		return nil
	}
	if !record.Withdrawn {
		return nil
	}
	// existing lists the non-withdrawn exports for the key after this record
	// was written; it tells us whether the name is still served by anyone.
	existing, err := namedSourceIDsTx(ctx, tx, decision.Key)
	if err != nil {
		return err
	}
	if len(existing) > 0 {
		// At least one other source still serves the name; no reservation.
		return nil
	}
	if current != nil && current.Live(now) {
		// The last active source just withdrew while a reservation is live.
		// Neither the same owner repeating the withdrawal nor a different
		// source may move the established deadline.
		return nil
	}
	until := now.Add(s.holdDuration())
	if _, err := tx.ExecContext(ctx, `INSERT INTO name_holds(namespace,name,source_cluster,service_uid,withdraw_epoch,hold_until,created_at)
		VALUES(?,?,?,?,?,?,?) ON CONFLICT(namespace,name) DO UPDATE SET source_cluster=excluded.source_cluster,
		service_uid=excluded.service_uid,withdraw_epoch=excluded.withdraw_epoch,hold_until=excluded.hold_until,created_at=excluded.created_at`,
		decision.Key.Namespace, decision.Key.Name, source, record.ServiceUID, record.Epoch, dbTime(until), dbTime(now)); err != nil {
		return fmt.Errorf("write name reservation: %w", err)
	}
	return nil
}

// namedSourceIDsTx returns the active (non-withdrawn) source clusters for a
// key after the applying record has been written to remote_exports.
func namedSourceIDsTx(ctx context.Context, tx *sql.Tx, key ServiceKey) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT source_cluster FROM remote_exports
		WHERE namespace=? AND name=? AND withdrawn=0 ORDER BY source_cluster`, key.Namespace, key.Name)
	if err != nil {
		return nil, fmt.Errorf("list active name sources: %w", err)
	}
	defer rows.Close()
	var sources []string
	for rows.Next() {
		var source string
		if err := rows.Scan(&source); err != nil {
			return nil, fmt.Errorf("scan active name source: %w", err)
		}
		sources = append(sources, source)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active name sources: %w", err)
	}
	return sources, nil
}

func projectTx(ctx context.Context, tx *sql.Tx, decision Decision, now time.Time) error {
	importID := "import:" + decision.Key.String()
	if len(decision.ActiveSources) == 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM imports WHERE id=?`, importID); err != nil {
			return fmt.Errorf("remove empty import: %w", err)
		}
		return nil
	}
	portsJSON, err := marshalJSON(decision.Ports)
	if err != nil {
		return fmt.Errorf("marshal projected ports: %w", err)
	}
	sourcesJSON, err := marshalJSON(decision.ActiveSources)
	if err != nil {
		return fmt.Errorf("marshal projected sources: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO imports(id,namespace,name,decision_revision,ports_json,sources_json,created_at,updated_at)
		VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(namespace,name) DO UPDATE SET decision_revision=excluded.decision_revision,
		ports_json=excluded.ports_json,sources_json=excluded.sources_json,updated_at=excluded.updated_at`, importID,
		decision.Key.Namespace, decision.Key.Name, decision.Revision, portsJSON, sourcesJSON, dbTime(now), dbTime(now)); err != nil {
		return fmt.Errorf("write import: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM import_endpoints WHERE import_id=?`, importID); err != nil {
		return fmt.Errorf("replace import endpoints: %w", err)
	}
	for _, endpoint := range decision.Endpoints {
		if _, err := tx.ExecContext(ctx, `INSERT INTO import_endpoints(import_id,uid,host,instance_generation,created_at,updated_at)
			VALUES(?,?,?,?,?,?)`, importID, endpoint.UID, endpoint.Host, endpoint.InstanceGeneration, dbTime(now), dbTime(now)); err != nil {
			return fmt.Errorf("write import endpoint: %w", err)
		}
		for _, source := range endpoint.Sources {
			var serviceUID string
			var epoch int64
			if err := tx.QueryRowContext(ctx, `SELECT service_uid,epoch FROM remote_exports
				WHERE source_cluster=? AND namespace=? AND name=? AND withdrawn=0 ORDER BY epoch DESC LIMIT 1`,
				source, decision.Key.Namespace, decision.Key.Name).Scan(&serviceUID, &epoch); err != nil {
				return fmt.Errorf("resolve endpoint source %q: %w", source, err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO endpoint_sources(import_id,endpoint_uid,source_cluster,service_uid,export_epoch)
				VALUES(?,?,?,?,?)`, importID, endpoint.UID, source, serviceUID, epoch); err != nil {
				return fmt.Errorf("write endpoint source: %w", err)
			}
		}
	}
	return nil
}

func sourceExportsTx(ctx context.Context, tx *sql.Tx, key ServiceKey) ([]SourceExport, error) {
	rows, err := tx.QueryContext(ctx, `SELECT r.record_json,r.received_sequence,r.updated_at,COALESCE(p.priority,100)
		FROM remote_exports r LEFT JOIN peers p ON p.id=r.source_cluster
		WHERE r.namespace=? AND r.name=? AND r.withdrawn=0
		ORDER BY COALESCE(p.priority,100),r.source_cluster,r.epoch DESC`, key.Namespace, key.Name)
	if err != nil {
		return nil, fmt.Errorf("list source exports: %w", err)
	}
	defer rows.Close()
	type ranked struct {
		source   SourceExport
		priority int
	}
	var rankedSources []ranked
	seen := make(map[string]struct{})
	for rows.Next() {
		var source SourceExport
		var recordJSON, updatedText string
		var priority int
		if err := rows.Scan(&recordJSON, &source.ReceivedSequence, &updatedText, &priority); err != nil {
			return nil, fmt.Errorf("scan source export: %w", err)
		}
		if err := unmarshalJSON(recordJSON, &source.Record); err != nil {
			return nil, err
		}
		if _, ok := seen[source.Record.SourceCluster]; ok {
			continue
		}
		seen[source.Record.SourceCluster] = struct{}{}
		source.Applied = true
		source.UpdatedAt, err = parseDBTime(updatedText)
		if err != nil {
			return nil, err
		}
		rankedSources = append(rankedSources, ranked{source: source, priority: priority})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate source exports: %w", err)
	}
	sort.SliceStable(rankedSources, func(i, j int) bool {
		if rankedSources[i].priority == rankedSources[j].priority {
			return rankedSources[i].source.Record.SourceCluster < rankedSources[j].source.Record.SourceCluster
		}
		return rankedSources[i].priority < rankedSources[j].priority
	})
	sources := make([]SourceExport, 0, len(rankedSources))
	for _, ranked := range rankedSources {
		sources = append(sources, ranked.source)
	}
	return sources, nil
}

func decisionTx(ctx context.Context, tx *sql.Tx, key ServiceKey) (Decision, error) {
	var encoded string
	err := tx.QueryRowContext(ctx, `SELECT d.decision_json FROM decisions d JOIN decision_heads h
		ON h.namespace=d.namespace AND h.name=d.name AND h.revision=d.revision WHERE d.namespace=? AND d.name=?`,
		key.Namespace, key.Name).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return Decision{}, ErrNotFound
	}
	if err != nil {
		return Decision{}, fmt.Errorf("read decision: %w", err)
	}
	var decision Decision
	if err := unmarshalJSON(encoded, &decision); err != nil {
		return Decision{}, err
	}
	return decision, nil
}

func (s *Store) Decision(ctx context.Context, key ServiceKey) (Decision, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Decision{}, err
	}
	defer tx.Rollback()
	decision, err := decisionTx(ctx, tx, key)
	if err != nil {
		return Decision{}, err
	}
	if err := tx.Commit(); err != nil {
		return Decision{}, err
	}
	return decision, nil
}

// Hold reports the reservation currently protecting a display key, if any.
// Expired is evaluated against the store clock so callers can show whether a
// reservation is still live without recomputing the deadline.
func (s *Store) Hold(ctx context.Context, key ServiceKey) (Hold, error) {
	if err := key.Validate(); err != nil {
		return Hold{}, err
	}
	hold, err := holdTx(ctx, s.db, key)
	if err != nil {
		return Hold{}, err
	}
	if hold == nil {
		return Hold{}, ErrNotFound
	}
	hold.Expired = !hold.Live(s.now())
	return *hold, nil
}

// ListHolds returns every reservation, live or expired, ordered by key.
func (s *Store) ListHolds(ctx context.Context) ([]Hold, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT namespace,name FROM name_holds ORDER BY namespace,name`)
	if err != nil {
		return nil, fmt.Errorf("list name reservations: %w", err)
	}
	defer rows.Close()
	var keys []ServiceKey
	for rows.Next() {
		var key ServiceKey
		if err := rows.Scan(&key.Namespace, &key.Name); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	now := s.now()
	holds := make([]Hold, 0, len(keys))
	for _, key := range keys {
		hold, err := holdTx(ctx, s.db, key)
		if err != nil {
			return nil, err
		}
		if hold == nil {
			continue
		}
		hold.Expired = !hold.Live(now)
		holds = append(holds, *hold)
	}
	return holds, nil
}

// ExpireHolds releases reservations whose deadline has passed. It records a
// fresh decision revision with a takeover reason only when a qualified source
// is now waiting to claim the key, so an expired reservation with no successor
// is simply dropped. Expiry is derived from the persisted deadline, never from
// a restart, so this is safe to run repeatedly.
func (s *Store) ExpireHolds(ctx context.Context) ([]Decision, error) {
	now := s.now()
	// Compare deadlines numerically rather than lexicographically: RFC3339Nano
	// trims trailing fractional zeros, so SQLite text ordering of two
	// same-second timestamps is unreliable.
	rows, err := s.db.QueryContext(ctx, `SELECT namespace,name,hold_until FROM name_holds ORDER BY namespace,name`)
	if err != nil {
		return nil, fmt.Errorf("list expired name reservations: %w", err)
	}
	var keys []ServiceKey
	for rows.Next() {
		var key ServiceKey
		var untilText string
		if err := rows.Scan(&key.Namespace, &key.Name, &untilText); err != nil {
			rows.Close()
			return nil, err
		}
		until, err := parseDBTime(untilText)
		if err != nil {
			rows.Close()
			return nil, err
		}
		if !until.After(now) {
			keys = append(keys, key)
		}
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	decisions := make([]Decision, 0, len(keys))
	for _, key := range keys {
		decision, err := s.expireHold(ctx, key, now)
		if err != nil {
			return decisions, err
		}
		if decision != nil {
			decisions = append(decisions, *decision)
		}
	}
	return decisions, nil
}

// liveHoldCount counts reservations whose deadline has not yet passed, using
// numeric timestamp comparison to avoid the lexicographic pitfalls of
// RFC3339Nano text ordering.
func (s *Store) liveHoldCount(ctx context.Context, now time.Time) (int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT hold_until FROM name_holds`)
	if err != nil {
		return 0, fmt.Errorf("count name reservations: %w", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var untilText string
		if err := rows.Scan(&untilText); err != nil {
			return 0, fmt.Errorf("scan name reservation: %w", err)
		}
		until, err := parseDBTime(untilText)
		if err != nil {
			return 0, err
		}
		if until.After(now) {
			count++
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("iterate name reservations: %w", err)
	}
	return count, nil
}

func (s *Store) expireHold(ctx context.Context, key ServiceKey, now time.Time) (*Decision, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin hold expiry transaction: %w", err)
	}
	defer tx.Rollback()
	current, err := holdTx(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	if current == nil || current.Live(now) {
		return nil, nil
	}
	active, err := sourceExportsTx(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM name_holds WHERE namespace=? AND name=?`, key.Namespace, key.Name); err != nil {
		return nil, fmt.Errorf("release expired name reservation: %w", err)
	}
	if len(active) == 0 {
		// Nothing is waiting to take the name; dropping the reservation is the
		// whole change.
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit hold release: %w", err)
		}
		return nil, nil
	}
	decision, err := reconcileTx(ctx, tx, key, now, nil, "reservation expired; takeover allowed")
	if err != nil {
		return nil, err
	}
	if err := projectTx(ctx, tx, decision, now); err != nil {
		return nil, err
	}
	winner := decision.ActiveSources[0]
	var serviceUID string
	var epoch int64
	if err := tx.QueryRowContext(ctx, `SELECT service_uid,epoch FROM remote_exports
		WHERE source_cluster=? AND namespace=? AND name=? AND withdrawn=0 ORDER BY epoch DESC LIMIT 1`,
		winner, key.Namespace, key.Name).Scan(&serviceUID, &epoch); err != nil {
		return nil, fmt.Errorf("resolve takeover source: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO receipts(kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at)
		VALUES('takeover',?,?,?,0,?,?,?,?)`, winner, serviceUID, epoch, key.Namespace, key.Name,
		"reservation expired; another source took the name", dbTime(now)); err != nil {
		return nil, fmt.Errorf("write takeover receipt: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit hold takeover: %w", err)
	}
	return &decision, nil
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func appendUnique(values []string, value string) []string {
	for _, existing := range values {
		if existing == value {
			return values
		}
	}
	return append(values, value)
}
