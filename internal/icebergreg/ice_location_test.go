package icebergreg

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	icetable "github.com/apache/iceberg-go/table"

	"github.com/LevonGhukas/O_Rabbit/internal/failure"
	"github.com/LevonGhukas/O_Rabbit/internal/s3io"
)

// An existing table that lives somewhere other than the job's output prefix
// cannot take the run's files, and the ice engine refuses before anything is
// sent to the catalog. That refusal happens after the external-commit
// boundary is recorded, so it must be a definite rejection: as an ambiguous
// error it went to reconciliation, which found the table's earlier commit and
// quarantined the run as a conflicting commit that never happened.
func TestIceTableLocationMismatchIsDefiniteRejection(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	metadata, err := icetable.NewMetadata(schema, iceberg.UnpartitionedSpec, icetable.UnsortedSortOrder, "s3://bucket/clickhouse/default__orders", iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	const metadataLocation = "s3://bucket/clickhouse/default__orders/metadata/00001-abc.metadata.json"

	var mu sync.Mutex
	var mutations []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/config":
			_ = json.NewEncoder(w).Encode(map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}})
		case r.Method == http.MethodHead && r.URL.Path == "/v1/namespaces/ns":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/namespaces/ns/tables/orders":
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata-location": metadataLocation, "metadata": metadata, "config": map[string]string{}})
		default:
			// Anything else would change the catalog (create, commit, drop).
			mu.Lock()
			mutations = append(mutations, r.Method+" "+r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": "not implemented", "type": "ServerError", "code": 500}})
		}
	}))
	defer server.Close()

	durableSchema, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	req := RunRequest{RunID: "run-1", SourceEngine: "clickhouse", SourceMode: "table", DurableIcebergSchema: durableSchema}
	req.DatasetS3.Bucket = "bucket"
	reg := RunConfig{Enabled: true, Engine: "ice", URI: server.URL, Table: "ns.orders"}.Normalize()
	m, iceCalls := managerWithoutIce(t)

	err = m.executeRegistrationEngine(context.Background(), req, reg, "ns.orders", s3io.Config{}, "foo", []icebergObj{{key: "foo/part-00001.parquet", part: 1}})
	if err == nil {
		t.Fatal("registration into a table at another location must fail")
	}
	if !strings.Contains(err.Error(), "does not match dataset location") {
		t.Fatalf("err=%v, want the location mismatch", err)
	}
	if *iceCalls != 0 {
		t.Fatalf("ice ran %d times, want none", *iceCalls)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(mutations) != 0 {
		t.Fatalf("catalog requests=%v, want no change to the catalog", mutations)
	}
	got := ClassifyFailure(err, true)
	if got.Class != failure.FailureConfigurationInvalid || !got.DefiniteRejection || got.Retryable {
		t.Fatalf("classified=%+v, want definite non-retryable %s", got, failure.FailureConfigurationInvalid)
	}
}
