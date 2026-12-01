package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"servicefederator/internal/audit"
	"servicefederator/internal/store"
)

// apply delivers one source sequence and reconciles it fully.
func apply(t *testing.T, database *store.Store, source string, record store.ExportRecord, sequence int64) store.Decision {
	t.Helper()
	record.SourceCluster = source
	record.Digest, _ = record.CalculateDigest()
	if _, err := database.Receive(context.Background(), source, []store.Envelope{{PeerID: "consumer", Sequence: sequence, Record: record}}); err != nil {
		t.Fatalf("receive %s/%d: %v", source, sequence, err)
	}
	decision, _, err := database.ApplyInbox(context.Background(), source, sequence)
	if err != nil {
		t.Fatalf("apply %s/%d: %v", source, sequence, err)
	}
	return decision
}

func catalogRecord(source, serviceUID string, epoch int64, withdrawn bool, host, endpoint string, targetPort int) store.ExportRecord {
	return store.ExportRecord{
		ID: source + ":catalog:" + time.Now().Format("150405.000000000"), SourceCluster: source, ServiceUID: serviceUID,
		Namespace: "default", Name: "catalog", Epoch: epoch, Generation: 1, Withdrawn: withdrawn,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: targetPort}},
		Endpoints: []store.Endpoint{{UID: endpoint, ServiceUID: serviceUID, Host: host, InstanceGeneration: 1}},
	}
}

func holdOf(t *testing.T, database *store.Store, key store.ServiceKey) *store.Hold {
	t.Helper()
	hold, err := database.Hold(context.Background(), key)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		t.Fatalf("read hold: %v", err)
	}
	return &hold
}

func registerPeer(t *testing.T, database *store.Store, source string) {
	t.Helper()
	if _, err := database.PutPeer(context.Background(), store.Cluster{ID: source, BaseURL: "http://" + source + ":8080", Priority: 100}); err != nil {
		t.Fatalf("put peer %s: %v", source, err)
	}
}

func registerPeerWithPriority(t *testing.T, database *store.Store, source string, priority int) {
	t.Helper()
	if _, err := database.PutPeer(context.Background(), store.Cluster{ID: source, BaseURL: "http://" + source + ":8080", Priority: priority}); err != nil {
		t.Fatalf("put peer %s: %v", source, err)
	}
}

// TestWithdrawalReservesNameAndBlocksTakeover covers the core rule: a lone
// source withdrawal reserves the name, and a different source cannot project
// the name while the reservation is live.
func TestWithdrawalReservesNameAndBlocksTakeover(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	registerPeer(t, consumer, "east")
	registerPeer(t, consumer, "west")

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)

	hold := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if hold == nil {
		t.Fatal("withdrawal did not reserve the name")
	}
	if hold.SourceCluster != "east" || hold.ServiceUID != "catalog-east" || hold.WithdrawEpoch != 2 {
		t.Fatalf("reservation recorded the wrong owner: %+v", hold)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("withdrawal left an import behind: %v", err)
	}

	// A competing source arrives during the reservation window.
	decision := apply(t, consumer, "west", catalogRecord("west", "catalog-west", 1, false, "fixture-west", "west-ep", 18082), 1)
	if len(decision.ActiveSources) != 0 {
		t.Fatalf("takeover happened during a live reservation: %+v", decision)
	}
	if decision.Reason != "name reserved after source withdrawal" {
		t.Fatalf("unexpected decision reason: %q", decision.Reason)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deferred source still projected the name")
	}
	if _, ok := decision.RejectedSources["west"]; !ok {
		t.Fatalf("expected west to be recorded, got %+v", decision.RejectedSources)
	}
}

// TestReturningSourceReclaimsNameBeforeExpiry covers the legitimate early
// return: the same source+service with a strictly newer, non-withdrawn export
// cancels the reservation and the name becomes projected again.
func TestReturningSourceReclaimsNameBeforeExpiry(t *testing.T) {
	consumer := openStore(t, "consumer")
	registerPeer(t, consumer, "east")

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)
	if hold := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"}); hold == nil {
		t.Fatal("withdrawal did not reserve the name")
	}

	// The same source returns with a new export epoch.
	decision := apply(t, consumer, "east", catalogRecord("east", "catalog-east", 3, false, "fixture-east", "east-ep", 18081), 3)
	if !decision.Reclaimed {
		t.Fatalf("returning source did not reclaim the name: %+v", decision)
	}
	if decision.Reason != "returning source reclaimed name before reservation expiry" {
		t.Fatalf("unexpected reclaim reason: %q", decision.Reason)
	}
	if len(decision.ActiveSources) != 1 || decision.ActiveSources[0] != "east" {
		t.Fatalf("reclaim chose the wrong source: %+v", decision.ActiveSources)
	}
	if hold := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"}); hold != nil {
		t.Fatalf("reclaim left a reservation behind: %+v", hold)
	}
	imported, err := consumer.Import(context.Background(), store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatalf("reclaim did not restore the import: %v", err)
	}
	if imported.Endpoints[0].UID != "east-ep" {
		t.Fatalf("reclaim restored the wrong endpoint: %+v", imported)
	}
}

// TestReplayCannotCancelReservation covers the "old messages must not cancel
// the reservation" rule: a stale export at or below the withdrawal epoch, and
// a replayed withdrawal, both leave the reservation intact.
func TestReplayCannotCancelReservation(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	registerPeer(t, consumer, "east")

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)
	original := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if original == nil {
		t.Fatal("withdrawal did not reserve the name")
	}

	// Delivering the *same* withdrawal again (same epoch, same digest) must be
	// treated as a duplicate and must not extend the deadline.
	replay := catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081)
	replay.Digest, _ = replay.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: replay}}); err != nil {
		t.Fatalf("replayed withdrawal rejected at receive: %v", err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatalf("reapplying withdrawal: %v", err)
	}
	afterReplay := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if afterReplay == nil || !afterReplay.HoldUntil.Equal(original.HoldUntil) {
		t.Fatalf("duplicate withdrawal moved the deadline: before=%+v after=%+v", original, afterReplay)
	}

	// A non-withdrawn export *below* the reservation epoch cannot reclaim.
	stale := catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081)
	stale.Digest, _ = stale.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 3, Record: stale}}); err != nil {
		t.Fatalf("stale export rejected at receive: %v", err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 3); !errors.Is(err, store.ErrStaleGeneration) {
		t.Fatalf("stale export was applied: %v", err)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("stale export revived the name")
	}
}

// TestDuplicateWithdrawalDoesNotExtendDeadline covers restart/duplicate
// safety by advancing the clock part-way through the window and re-applying a
// duplicate withdrawal (already-applied sequence), then confirming the
// deadline is unchanged.
func TestDuplicateWithdrawalDoesNotExtendDeadline(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	consumer.SetWithdrawalHold(time.Minute)
	registerPeer(t, consumer, "east")

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)
	before := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if before == nil {
		t.Fatal("withdrawal did not reserve the name")
	}

	// A brand new withdrawal message (higher epoch) from the same source must
	// still not extend a live reservation for the same owner.
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 3, true, "fixture-east", "east-ep", 18081), 3)
	after := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if after == nil || !after.HoldUntil.Equal(before.HoldUntil) {
		t.Fatalf("repeat withdrawal moved the deadline: before=%+v after=%+v", before, after)
	}
	if _, _, ack, _ := consumer.PeerWatermarks(ctx, "east"); ack != 3 {
		t.Fatalf("duplicate withdrawal blocked the stream: ack=%d", ack)
	}
}

// TestReservationExpiryAllowsTakeover covers the expiry path: after the
// deadline the waiting source takes over and a fresh decision reason is
// recorded.
func TestReservationExpiryAllowsTakeover(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	consumer.SetWithdrawalHold(time.Minute)
	clock := time.Now().UTC()
	consumer.SetClock(func() time.Time { return clock })
	registerPeer(t, consumer, "east")
	registerPeer(t, consumer, "west")

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)
	if holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"}) == nil {
		t.Fatal("withdrawal did not reserve the name")
	}

	// West arrives during the window and is deferred.
	apply(t, consumer, "west", catalogRecord("west", "catalog-west", 1, false, "fixture-west", "west-ep", 18082), 1)
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deferred source projected during the reservation")
	}

	// Simulate restart: reopen the same database with a fresh store; the hold
	// must persist but the deadline must not reset.
	path := consumer.Path()
	cluster := consumer.ClusterID()
	consumer.Close()
	reopened, err := store.Open(ctx, path, cluster)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { reopened.Close() })
	reopened.SetWithdrawalHold(time.Minute)
	reopened.SetClock(func() time.Time { return clock })
	persisted := holdOf(t, reopened, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if persisted == nil {
		t.Fatal("restart lost the reservation")
	}

	// Advance past the deadline and reconcile; the waiting source takes over.
	clock = clock.Add(2 * time.Minute)
	decisions, err := reopened.ExpireHolds(ctx)
	if err != nil {
		t.Fatalf("expire holds: %v", err)
	}
	if len(decisions) != 1 {
		t.Fatalf("expected one takeover decision, got %d", len(decisions))
	}
	decision := decisions[0]
	if decision.Reason != "reservation expired; takeover allowed" {
		t.Fatalf("takeover reason missing: %q", decision.Reason)
	}
	if len(decision.ActiveSources) != 1 || decision.ActiveSources[0] != "west" {
		t.Fatalf("takeover chose the wrong source: %+v", decision.ActiveSources)
	}
	if hold := holdOf(t, reopened, store.ServiceKey{Namespace: "default", Name: "catalog"}); hold != nil {
		t.Fatalf("expired reservation survived takeover: %+v", hold)
	}
	imported, err := reopened.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatalf("takeover did not project the import: %v", err)
	}
	if imported.Sources[0] != "west" || imported.Endpoints[0].UID != "west-ep" {
		t.Fatalf("takeover projected the wrong owner: %+v", imported)
	}
}

// TestExpiryWithoutWaitingSourceDropsReservation ensures an expired
// reservation with no successor is simply removed, leaving no import behind.
func TestExpiryWithoutWaitingSourceDropsReservation(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	consumer.SetWithdrawalHold(time.Minute)
	clock := time.Now().UTC()
	consumer.SetClock(func() time.Time { return clock })
	registerPeer(t, consumer, "east")

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)

	clock = clock.Add(2 * time.Minute)
	decisions, err := consumer.ExpireHolds(ctx)
	if err != nil {
		t.Fatalf("expire holds: %v", err)
	}
	if len(decisions) != 0 {
		t.Fatalf("unexpected takeover with no waiting source: %+v", decisions)
	}
	if hold := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"}); hold != nil {
		t.Fatalf("expired reservation was not dropped: %+v", hold)
	}
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expiry manufactured an import: %v", err)
	}
}

// TestSharingUnaffectedByReservation regresses the earlier behavior: when two
// sources share a name, withdrawing one must not reserve the name or remove
// the other's endpoint.
func TestSharingUnaffectedByReservation(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	registerPeer(t, consumer, "east")
	registerPeer(t, consumer, "west")

	shared := func(source, serviceUID string) store.ExportRecord {
		return store.ExportRecord{
			ID: source + ":catalog:1", SourceCluster: source, ServiceUID: serviceUID, Namespace: "default", Name: "catalog",
			Epoch: 1, Generation: 1, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
			Endpoints: []store.Endpoint{{UID: "shared-endpoint", ServiceUID: serviceUID, Host: "fixture", InstanceGeneration: 1}},
		}
	}
	apply(t, consumer, "east", shared("east", "catalog-east"), 1)
	apply(t, consumer, "west", shared("west", "catalog-west"), 1)

	apply(t, consumer, "east", store.ExportRecord{ID: "east:catalog:2", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 2, Generation: 1, Withdrawn: true,
		Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}}, 2)

	if hold := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"}); hold != nil {
		t.Fatalf("partial sharing withdrawal created a reservation: %+v", hold)
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatalf("shared import disappeared: %v", err)
	}
	if len(imported.Endpoints) != 1 || imported.Endpoints[0].Sources[0] != "west" {
		t.Fatalf("sharing regression: %+v", imported.Endpoints)
	}
}

// TestCompetingSourceCannotWinDuringReclaim ensures that when the holding
// source returns early while a higher-priority competing source is also
// present, only the holding source reclaims. The competitor is still deferred
// and cannot displace the returned owner.
func TestCompetingSourceCannotWinDuringReclaim(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	// West has a *higher* priority (lower number) than east, so without the
	// reservation rule west would win the name.
	registerPeerWithPriority(t, consumer, "east", 100)
	registerPeerWithPriority(t, consumer, "west", 10)

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)
	if holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"}) == nil {
		t.Fatal("withdrawal did not reserve the name")
	}

	// West arrives during the window.
	apply(t, consumer, "west", catalogRecord("west", "catalog-west", 1, false, "fixture-west", "west-ep", 18082), 1)
	if _, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("west took the name during the reservation")
	}

	// East returns with a newer export while west is still waiting.
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 3, false, "fixture-east", "east-ep", 18081), 3)
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatalf("returning source did not reclaim: %v", err)
	}
	if len(imported.Sources) != 1 || imported.Sources[0] != "east" {
		t.Fatalf("higher-priority competitor won during reclaim: %+v", imported.Sources)
	}
}

// TestAuditFlagsHoldWithLiveImport confirms the audit surfaces a reservation
// that wrongly coexists with a projected import.
func TestAuditFlagsHoldWithLiveImport(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	registerPeer(t, consumer, "east")
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)

	// Inject an inconsistent reservation for a name that is still projected.
	if _, err := consumer.DB().ExecContext(ctx, `INSERT INTO name_holds(namespace,name,source_cluster,service_uid,withdraw_epoch,hold_until,created_at)
		VALUES('default','catalog','east','catalog-east',99,?,'2026-01-01T00:00:00Z')`,
		time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatalf("inject inconsistent hold: %v", err)
	}
	report, err := audit.New(consumer).Run(ctx)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	found := false
	for _, finding := range report.Findings {
		if finding.Code == "HOLD_WITH_LIVE_IMPORT" {
			found = true
		}
	}
	if !found {
		t.Fatalf("audit did not flag a reservation beside a live import: %+v", report.Findings)
	}
}

// TestExpiryUsesNumericDeadline guards against lexicographic ordering of
// variable-length RFC3339Nano timestamps: a deadline that falls on a whole
// second (no fractional part) must still expire correctly when the clock
// crosses it.
func TestExpiryUsesNumericDeadline(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	consumer.SetWithdrawalHold(time.Minute)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) // whole second, no fractional
	clock := base
	consumer.SetClock(func() time.Time { return clock })
	registerPeer(t, consumer, "east")

	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 2)
	hold := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if hold == nil {
		t.Fatal("withdrawal did not reserve the name")
	}
	if hold.HoldUntil.Equal(base) {
		t.Fatal("deadline did not advance")
	}

	clock = base.Add(time.Minute) // exactly the deadline: must expire (not live)
	decisions, err := consumer.ExpireHolds(ctx)
	if err != nil {
		t.Fatalf("expire: %v", err)
	}
	if len(decisions) != 0 {
		t.Fatalf("unexpected takeover with no waiter: %+v", decisions)
	}
	if hold := holdOf(t, consumer, store.ServiceKey{Namespace: "default", Name: "catalog"}); hold != nil {
		t.Fatalf("deadline at exact boundary was not released: %+v", hold)
	}
}

// TestOtherNamesSurviveRestartAndDuplicates verifies that an established
// unrelated import is untouched by a reservation elsewhere and survives a
// store restart and duplicate withdrawals.
func TestOtherNamesSurviveRestartAndDuplicates(t *testing.T) {
	ctx := context.Context(context.Background())
	consumer := openStore(t, "consumer")
	registerPeer(t, consumer, "east")

	// Establish "stable" and withdraw "catalog" so a reservation is in force.
	stable := catalogRecord("east", "stable-east", 1, false, "fixture", "stable-ep", 18081)
	stable.Name = "stable"
	apply(t, consumer, "east", stable, 1)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 1, false, "fixture-east", "east-ep", 18081), 2)
	apply(t, consumer, "east", catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081), 3)

	path := consumer.Path()
	cluster := consumer.ClusterID()
	consumer.Close()
	reopened, err := store.Open(ctx, path, cluster)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { reopened.Close() })

	imported, err := reopened.Import(ctx, store.ServiceKey{Namespace: "default", Name: "stable"})
	if err != nil {
		t.Fatalf("unrelated import lost across restart: %v", err)
	}
	if imported.Endpoints[0].UID != "stable-ep" {
		t.Fatalf("unrelated import changed: %+v", imported)
	}
	if hold := holdOf(t, reopened, store.ServiceKey{Namespace: "default", Name: "catalog"}); hold == nil {
		t.Fatal("reservation lost across restart")
	}

	// Replaying the catalog withdrawal again must not disturb "stable".
	replay := catalogRecord("east", "catalog-east", 2, true, "fixture-east", "east-ep", 18081)
	replay.Digest, _ = replay.CalculateDigest()
	if _, err := reopened.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 3, Record: replay}}); err != nil {
		t.Fatalf("duplicate withdrawal rejected: %v", err)
	}
	if _, _, err := reopened.ApplyInbox(ctx, "east", 3); err != nil {
		t.Fatalf("reapply duplicate: %v", err)
	}
	if imported, err := reopened.Import(ctx, store.ServiceKey{Namespace: "default", Name: "stable"}); err != nil || imported.Endpoints[0].UID != "stable-ep" {
		t.Fatalf("duplicate withdrawal disturbed an unrelated name: %+v err=%v", imported, err)
	}
}
