package export

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store"
)

// Deterministic cross-implementation test vectors for the
// chronos.flight-bundle/v1 spec (docs/spec/FLIGHT_BUNDLE_V1.md). The bundle
// deliberately exercises every canonicalization edge the Python reference
// verifier must reproduce byte-exactly: HTML-unsafe chars in workflow_yaml
// (>, &, <), non-ASCII text, and a nested payload object.
//
// Regenerate committed vectors: CHRONOS_GEN_VECTORS=1 go test ./internal/export -run TestVectorFixtures

var vectorSeed = [32]byte{
	0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
	0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
	0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
	0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
}

func vectorKeypair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	priv := ed25519.NewKeyFromSeed(vectorSeed[:])
	return priv.Public().(ed25519.PublicKey), priv
}

func buildVectorBundle(t *testing.T) *FlightBundle {
	t.Helper()
	yaml := "name: vector-pipeline\n" +
		"tasks:\n" +
		"  - id: render\n" +
		"    command: echo 'a > b & c < d'\n" +
		"    note: \"line sep" + "\u2028" + "emoji \U0001F680\"\n"
	yamlSum := sha256.Sum256([]byte(yaml))
	run := store.RunRecord{
		RunID:        "run_vector_001",
		ParentRunID:  "run_parent_000",
		ForkFromSeq:  2,
		WorkflowName: "vector-pipeline",
		WorkflowHash: hex.EncodeToString(yamlSum[:]),
		WorkflowYAML: yaml,
		Status:       engine.RunStatusCompleted,
		CreatedAtNs:  1700000000000000000,
	}
	events := []engine.Event{
		{RunID: "run_vector_001", Seq: 1, TimestampNs: 1700000000000000001,
			Type:    engine.EventRunStarted,
			Payload: json.RawMessage(`{"workflow_name":"vector-pipeline","nested":{"a>b":1,"amp&":"x<y"},"unicode":"héllo 🚀"}`)},
		{RunID: "run_vector_001", Seq: 2, TimestampNs: 1700000000000000002,
			Type: engine.EventTaskLeased, TaskID: "render", Attempt: 1, FencingToken: 7, WorkerID: "worker-9",
			Payload: json.RawMessage(`{"lease_expires_at_ns":1700000005000000000}`)},
		{RunID: "run_vector_001", Seq: 3, TimestampNs: 1700000000000000003,
			Type: engine.EventTaskCompleted, TaskID: "render", Attempt: 1,
			Payload: json.RawMessage(`{"output":{"elapsed_ms":42}}`)},
		{RunID: "run_vector_001", Seq: 4, TimestampNs: 1700000000000000004,
			Type:    engine.EventTimelineForked,
			Payload: json.RawMessage(`{"parent_run_id":"run_parent_000","fork_from_seq":2}`)},
		{RunID: "run_vector_001", Seq: 5, TimestampNs: 1700000000000000005,
			Type: engine.EventRunCompleted},
	}
	sum, err := computeChecksum(run, events)
	if err != nil {
		t.Fatalf("computeChecksum: %v", err)
	}
	b := &FlightBundle{
		FormatVersion:  FormatVersionV1,
		ExportedAtNs:   1700000001000000000,
		Run:            run,
		Events:         events,
		ChecksumSHA256: sum,
	}
	_, priv := vectorKeypair(t)
	if err := SignBundle(b, priv); err != nil {
		t.Fatalf("SignBundle: %v", err)
	}
	return b
}

func testdataDir(t *testing.T) string {
	return filepath.Join("..", "..", "tools", "testdata")
}

func TestVectorFixtures(t *testing.T) {
	pub, _ := vectorKeypair(t)
	b := buildVectorBundle(t)
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatalf("marshal bundle: %v", err)
	}
	pubPEM, err := EncodePublicKeyPEM(pub)
	if err != nil {
		t.Fatalf("encode pubkey: %v", err)
	}

	dir := testdataDir(t)
	bundlePath := filepath.Join(dir, "vector-signed.json")
	pubPath := filepath.Join(dir, "vector.pub.pem")

	if os.Getenv("CHRONOS_GEN_VECTORS") == "1" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(bundlePath, raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pubPath, pubPEM, 0o644); err != nil {
			t.Fatal(err)
		}
		// Tampered companion vector: flip one hex nibble inside an event payload.
		tampered := make([]byte, len(raw))
		copy(tampered, raw)
		idx := len(tampered) / 2
		for i := idx; i < len(tampered); i++ {
			if tampered[i] == '1' {
				tampered[i] = '2'
				break
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "vector-tampered.json"), tampered, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Log("regenerated vectors in", dir)
		return
	}

	committed, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Skipf("vectors not generated yet: %v (run with CHRONOS_GEN_VECTORS=1)", err)
	}
	if string(committed) != string(raw) {
		t.Fatalf("committed vector drifted from regenerated bundle; rerun CHRONOS_GEN_VECTORS=1")
	}

	// Go-side verification of the committed vector.
	var committedBundle FlightBundle
	if err := json.Unmarshal(committed, &committedBundle); err != nil {
		t.Fatalf("unmarshal committed vector: %v", err)
	}
	rep, err := InspectBundle(&committedBundle, pub)
	if !rep.ChecksumValid {
		t.Fatal("vector checksum_invalid")
	}
	if !rep.SignatureChecked || !rep.SignatureValid {
		t.Fatalf("vector signature checks failed: %+v (%v)", rep, err)
	}

	// Cross-implementation check: run the Python reference verifier if present.
	py, lookErr := exec.LookPath("python3")
	if lookErr != nil {
		t.Skip("python3 not on PATH; skipping reference-verifier cross-check")
	}
	verify := filepath.Join("..", "..", "tools", "verify.py")

	out, runErr := exec.Command(py, verify, bundlePath, "--pubkey", pubPath, "--json").CombinedOutput()
	if runErr != nil {
		t.Fatalf("python verifier rejected valid vector: %v\n%s", runErr, out)
	}
	var pyRep struct {
		ChecksumValid    bool `json:"checksum_valid"`
		SignatureChecked bool `json:"signature_checked"`
		SignatureValid   bool `json:"signature_valid"`
	}
	if err := json.Unmarshal(out, &pyRep); err != nil {
		t.Fatalf("python report unparseable: %v\n%s", err, out)
	}
	if !pyRep.ChecksumValid || !pyRep.SignatureChecked || !pyRep.SignatureValid {
		t.Fatalf("python verifier disagrees with Go: %s", out)
	}

	// Negative vector: tampered bundle must fail integrity (exit 1).
	tamPath := filepath.Join(dir, "vector-tampered.json")
	if _, statErr := os.Stat(tamPath); statErr == nil {
		cmd := exec.Command(py, verify, tamPath, "--pubkey", pubPath)
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("python verifier accepted tampered vector:\n%s", out)
		}
	}

	// Pretty-printed variant: whitespace inside payload values must not break
	// the checksum — Go's json.RawMessage compacts on marshal, so the canonical
	// bytes are identical to the compact document. Locks the compaction rule.
	pretty, err := json.MarshalIndent(&committedBundle, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	prettyPath := filepath.Join(t.TempDir(), "vector-pretty.json")
	if err := os.WriteFile(prettyPath, pretty, 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(py, verify, prettyPath, "--pubkey", pubPath, "--json").CombinedOutput(); err != nil {
		t.Fatalf("python verifier rejected pretty-printed vector: %v\n%s", err, out)
	}
}
