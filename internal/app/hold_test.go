package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

// TestWithdrawalHoldsNameEndToEnd exercises the full HTTP path: a producer
// withdrawal reserves the imported name on the consumer, a competing source
// is deferred, and after the reservation expires the name is taken over with
// a fresh decision reason.
func TestWithdrawalHoldsNameEndToEnd(t *testing.T) {
	ctx := context.Background()
	eastStore := openStore(t, "east")
	westStore := openStore(t, "west")
	consumerStore := openStore(t, "consumer")
	consumerStore.SetWithdrawalHold(time.Minute)
	clock := time.Now().UTC()
	consumerStore.SetClock(func() time.Time { return clock })

	consumer := app.New(app.Config{Store: consumerStore})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	east := app.New(app.Config{Store: eastStore})
	west := app.New(app.Config{Store: westStore})

	// Both sources publish the same name to the consumer.
	for _, source := range []struct {
		name    string
		handler http.Handler
		uid     string
		ep      string
		host    string
	}{
		{"east", east.Handler(), "catalog-east", "east-ep", "127.0.0.1"},
		{"west", west.Handler(), "catalog-west", "west-ep", "127.0.0.1"},
	} {
		putJSON(t, source.handler, "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL, "priority": 100}, http.StatusOK)
		postJSON(t, source.handler, "/v1/services", map[string]any{"uid": source.uid, "namespace": "default", "name": "catalog",
			"generation": 1, "ports": []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
			"endpoints": []map[string]any{{"uid": source.ep, "host": source.host, "instance_generation": 1}}}, http.StatusCreated)
	}

	// East publishes and the consumer projects it alone.
	postJSON(t, east.Handler(), "/v1/exports/catalog-east", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, east.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	if imported := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK); imported == nil {
		t.Fatal("east did not project")
	}

	// East withdraws: the name is reserved and the import disappears.
	deleteJSON(t, east.Handler(), "/v1/exports/catalog-east", map[string]any{"peers": []string{"consumer"}}, http.StatusOK)
	postJSON(t, east.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusNotFound)
	hold := getJSON(t, consumer.Handler(), "/v1/holds/default/catalog", http.StatusOK)
	var held store.Hold
	if err := json.Unmarshal(hold, &held); err != nil {
		t.Fatal(err)
	}
	if held.SourceCluster != "east" || held.ServiceUID != "catalog-east" || held.Expired {
		t.Fatalf("unexpected reservation: %+v", held)
	}
	receipts := getJSON(t, consumer.Handler(), "/v1/receipts", http.StatusOK)
	var values []store.Receipt
	if err := json.Unmarshal(receipts, &values); err != nil {
		t.Fatal(err)
	}
	if len(values) == 0 || values[0].Kind != "held" {
		t.Fatalf("withdrawal that emptied the name should emit a held receipt: %+v", values)
	}

	// West arrives during the window and is not projected.
	postJSON(t, west.Handler(), "/v1/exports/catalog-west", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, west.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusNotFound)

	// The reservation expires; reconcile releases it and west takes over.
	clock = clock.Add(2 * time.Minute)
	postJSON(t, consumer.Handler(), "/v1/reconcile", map[string]any{}, http.StatusOK)
	imported := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var value store.Import
	if err := json.Unmarshal(imported, &value); err != nil {
		t.Fatal(err)
	}
	if len(value.Sources) != 1 || value.Sources[0] != "west" {
		t.Fatalf("takeover chose the wrong source: %+v", value)
	}
	decision, err := consumerStore.Decision(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if decision.Reason != "reservation expired; takeover allowed" {
		t.Fatalf("takeover reason not recorded: %q", decision.Reason)
	}
	getJSON(t, consumer.Handler(), "/v1/holds/default/catalog", http.StatusNotFound)
}

// TestReturningSourceReclaimsOverHTTP covers the legitimate early return via
// the producer DELETE then re-POST path: a new export epoch from the same
// service reclaims the name while the reservation is still live.
func TestReturningSourceReclaimsOverHTTP(t *testing.T) {
	ctx := context.Background()
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	consumerStore.SetWithdrawalHold(time.Minute)
	producer := app.New(app.Config{Store: producerStore})
	consumer := app.New(app.Config{Store: consumerStore})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/services", map[string]any{"uid": "api-uid", "namespace": "default", "name": "api", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "api-1", "host": "127.0.0.1", "instance_generation": 1}}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/api-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	getJSON(t, consumer.Handler(), "/v1/imports/default/api", http.StatusOK)

	deleteJSON(t, producer.Handler(), "/v1/exports/api-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	getJSON(t, consumer.Handler(), "/v1/imports/default/api", http.StatusNotFound)
	if hold := getJSON(t, consumer.Handler(), "/v1/holds/default/api", http.StatusOK); len(hold) == 0 {
		t.Fatal("withdrawal did not reserve the name")
	}

	// Same service republishes (new export epoch); the reservation is cancelled.
	postJSON(t, producer.Handler(), "/v1/exports/api-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	imported := getJSON(t, consumer.Handler(), "/v1/imports/default/api", http.StatusOK)
	var value store.Import
	if err := json.Unmarshal(imported, &value); err != nil {
		t.Fatal(err)
	}
	if value.Sources[0] != "producer" {
		t.Fatalf("returning source did not reclaim: %+v", value)
	}
	getJSON(t, consumer.Handler(), "/v1/holds/default/api", http.StatusNotFound)
	decision, err := consumerStore.Decision(ctx, store.ServiceKey{Namespace: "default", Name: "api"})
	if err != nil {
		t.Fatal(err)
	}
	if decision.Reason != "returning source reclaimed name before reservation expiry" {
		t.Fatalf("reclaim reason not recorded: %q", decision.Reason)
	}
}

// TestReservationSurvivesRestart is covered in the store package; this guards
// that the audit endpoint stays healthy with a live reservation.
func TestAuditHealthyWithReservation(t *testing.T) {
	eastStore := openStore(t, "east")
	consumerStore := openStore(t, "consumer")
	consumerStore.SetWithdrawalHold(time.Minute)
	consumer := app.New(app.Config{Store: consumerStore})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	east := app.New(app.Config{Store: eastStore})
	putJSON(t, east.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL}, http.StatusOK)
	postJSON(t, east.Handler(), "/v1/services", map[string]any{"uid": "svc-uid", "namespace": "default", "name": "svc", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "svc-1", "host": "127.0.0.1", "instance_generation": 1}}}, http.StatusCreated)
	postJSON(t, east.Handler(), "/v1/exports/svc-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, east.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	deleteJSON(t, east.Handler(), "/v1/exports/svc-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusOK)
	postJSON(t, east.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)

	report := getJSON(t, consumer.Handler(), "/v1/audit", http.StatusOK)
	var auditReport struct {
		Counts map[string]int `json:"counts"`
	}
	if err := json.Unmarshal(report, &auditReport); err != nil {
		t.Fatal(err)
	}
	if auditReport.Counts["error"] != 0 {
		t.Fatalf("audit reported errors with a live reservation: %s", report)
	}
}
