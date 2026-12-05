package adapter

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/metacubex/mihomo/adapter/outbound"
)

func TestNodeMetadataMarshalJSON(t *testing.T) {
	proxy := NewProxy(outbound.NewDirect())

	t.Setenv(nodeMetadataEnvVar, "")
	rawNoEnv, err := json.Marshal(proxy)
	if err != nil {
		t.Fatalf("marshal without env: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(rawNoEnv, &decoded); err != nil {
		t.Fatalf("unmarshal without env: %v", err)
	}
	if _, exists := decoded["metadata"]; exists {
		t.Fatalf("expected no metadata when env unset, got %v", decoded["metadata"])
	}

	dir := t.TempDir()
	sidecar := filepath.Join(dir, "node-metadata.json")
	t.Setenv(nodeMetadataEnvVar, sidecar)

	// Missing sidecar degrades gracefully.
	rawMissing, err := json.Marshal(proxy)
	if err != nil {
		t.Fatalf("marshal with missing sidecar: %v", err)
	}
	decoded = map[string]any{}
	if err := json.Unmarshal(rawMissing, &decoded); err != nil {
		t.Fatalf("unmarshal missing: %v", err)
	}
	if _, exists := decoded["metadata"]; exists {
		t.Fatalf("expected no metadata when sidecar missing, got %v", decoded["metadata"])
	}

	// Malformed JSON degrades gracefully.
	if err := os.WriteFile(sidecar, []byte("{not-json"), 0o644); err != nil {
		t.Fatalf("write malformed: %v", err)
	}
	rawMalformed, err := json.Marshal(proxy)
	if err != nil {
		t.Fatalf("marshal malformed: %v", err)
	}
	decoded = map[string]any{}
	if err := json.Unmarshal(rawMalformed, &decoded); err != nil {
		t.Fatalf("unmarshal malformed: %v", err)
	}
	if _, exists := decoded["metadata"]; exists {
		t.Fatalf("expected no metadata when sidecar malformed, got %v", decoded["metadata"])
	}

	// Atomic rename publishes initial metadata.
	firstTmp := filepath.Join(dir, ".tmp-1")
	firstBody := `{"generated_at":1,"uplink_id":"abc","nodes":{"DIRECT":{"cost_class":"unlimited","exit_eu_country":"DE","split_routed_ru":false,"speed_mbps":180.5,"uplink_score":3.2}}}`
	if err := os.WriteFile(firstTmp, []byte(firstBody), 0o644); err != nil {
		t.Fatalf("write first tmp: %v", err)
	}
	if err := os.Rename(firstTmp, sidecar); err != nil {
		t.Fatalf("rename first: %v", err)
	}

	rawFirst, err := json.Marshal(proxy)
	if err != nil {
		t.Fatalf("marshal first: %v", err)
	}
	decoded = map[string]any{}
	if err := json.Unmarshal(rawFirst, &decoded); err != nil {
		t.Fatalf("unmarshal first: %v", err)
	}
	meta, ok := decoded["metadata"].(map[string]any)
	if !ok {
		t.Fatalf("expected metadata map, got %T (%v)", decoded["metadata"], decoded["metadata"])
	}
	if meta["exit_eu_country"] != "DE" || meta["cost_class"] != "unlimited" {
		t.Fatalf("unexpected metadata: %#v", meta)
	}

	// Same-second atomic rename with updated country invalidates inode cache immediately.
	secondTmp := filepath.Join(dir, ".tmp-2")
	secondBody := `{"generated_at":2,"uplink_id":"abc","nodes":{"DIRECT":{"cost_class":"metered","exit_eu_country":"NL","exit_ru_country":"RU","split_routed_ru":true,"speed_mbps":42.0,"uplink_score":-1.5}}}`
	if err := os.WriteFile(secondTmp, []byte(secondBody), 0o644); err != nil {
		t.Fatalf("write second tmp: %v", err)
	}
	if err := os.Rename(secondTmp, sidecar); err != nil {
		t.Fatalf("rename second: %v", err)
	}

	rawSecond, err := json.Marshal(proxy)
	if err != nil {
		t.Fatalf("marshal second: %v", err)
	}
	decoded = map[string]any{}
	if err := json.Unmarshal(rawSecond, &decoded); err != nil {
		t.Fatalf("unmarshal second: %v", err)
	}
	meta2, ok := decoded["metadata"].(map[string]any)
	if !ok {
		t.Fatalf("expected updated metadata map, got %T", decoded["metadata"])
	}
	if meta2["exit_eu_country"] != "NL" || meta2["cost_class"] != "metered" || meta2["split_routed_ru"] != true {
		t.Fatalf("stale or wrong metadata after atomic rename: %#v", meta2)
	}
}
