package export

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"os"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store"
)

// Attestation constants for signed flight-recorder bundles (ADR-017).
const (
	SignatureAlgorithmEd25519 = "ed25519"
	privateKeyPEMType         = "PRIVATE KEY"
	publicKeyPEMType          = "PUBLIC KEY"
)

var (
	ErrMissingSignature  = errors.New("flight bundle has no signature")
	ErrInvalidSignature  = errors.New("flight bundle signature is invalid")
	ErrInvalidPrivateKey = errors.New("invalid Ed25519 private key")
	ErrInvalidPublicKey  = errors.New("invalid Ed25519 public key")
	ErrSignerKeyMismatch = errors.New("bundle signer key id does not match provided public key")
)

// GenerateKeypair creates a fresh Ed25519 attestation keypair.
func GenerateKeypair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// PublicKeyID returns the stable signer identifier for pub: the first 16 hex
// characters of the public key's SHA-256 digest. Key IDs are fingerprints, not
// secrets, and are embedded in signed bundles so verifiers can match keys.
func PublicKeyID(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:8])
}

// SignBundle attests b by signing the canonical (Run, Events) payload — the
// exact bytes covered by ChecksumSHA256 — with priv. It sets SignatureEd25519
// and SignerKeyID, overwriting any prior signature.
func SignBundle(b *FlightBundle, priv ed25519.PrivateKey) error {
	if b == nil {
		return ErrNilBundle
	}
	if l := len(priv); l != ed25519.PrivateKeySize {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrInvalidPrivateKey, l, ed25519.PrivateKeySize)
	}
	payload, err := canonicalPayload(b.Run, b.Events)
	if err != nil {
		return fmt.Errorf("canonicalize bundle for signing: %w", err)
	}
	sig := ed25519.Sign(priv, payload)
	b.SignatureEd25519 = hex.EncodeToString(sig)
	b.SignerKeyID = PublicKeyID(priv.Public().(ed25519.PublicKey))
	return nil
}

// ExportBundleSigned is ExportBundle followed by SignBundle: it produces a
// tamper-evident bundle that also attests which Ed25519 key holder produced it.
func ExportBundleSigned(ctx context.Context, st store.JournalStore, runID string, priv ed25519.PrivateKey) (*FlightBundle, error) {
	b, err := ExportBundle(ctx, st, runID)
	if err != nil {
		return nil, err
	}
	if err := SignBundle(b, priv); err != nil {
		return nil, err
	}
	return b, nil
}

// VerifyBundleSignature checks that b carries an Ed25519 signature created by
// the holder of pub over the canonical (Run, Events) payload. It also confirms
// the embedded SignerKeyID matches pub, so a swapped key is detectable even
// before signature math runs.
func VerifyBundleSignature(b *FlightBundle, pub ed25519.PublicKey) error {
	if b == nil {
		return ErrNilBundle
	}
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: got %d bytes, want %d", ErrInvalidPublicKey, len(pub), ed25519.PublicKeySize)
	}
	if b.SignatureEd25519 == "" {
		return ErrMissingSignature
	}
	if b.SignerKeyID != "" && b.SignerKeyID != PublicKeyID(pub) {
		return fmt.Errorf("%w: bundle signed by %q, verifier key is %q", ErrSignerKeyMismatch, b.SignerKeyID, PublicKeyID(pub))
	}
	sig, err := hex.DecodeString(b.SignatureEd25519)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("%w: malformed signature encoding", ErrInvalidSignature)
	}
	payload, err := canonicalPayload(b.Run, b.Events)
	if err != nil {
		return fmt.Errorf("canonicalize bundle for verification: %w", err)
	}
	if !ed25519.Verify(pub, payload, sig) {
		return fmt.Errorf("%w: signature does not match payload or key", ErrInvalidSignature)
	}
	return nil
}

// VerificationReport is the machine-readable result of inspecting a flight
// bundle: every independent check is reported separately so CI systems and
// auditors can consume partial results and exact failure points.
type VerificationReport struct {
	FormatVersion     string   `json:"format_version"`
	RunID             string   `json:"run_id"`
	WorkflowName      string   `json:"workflow_name"`
	WorkflowHash      string   `json:"workflow_hash"`
	FinalStatus       string   `json:"final_status"`
	Events            int      `json:"events"`
	ChecksumSHA256    string   `json:"checksum_sha256"`
	ChecksumValid     bool     `json:"checksum_valid"`
	WorkflowHashValid bool     `json:"workflow_hash_valid"`
	ReplayValid       bool     `json:"replay_valid"`
	TasksCompleted    int      `json:"tasks_completed"`
	TasksTotal        int      `json:"tasks_total"`
	Checkpoints       int      `json:"checkpoints"`
	AmbiguousEvents   int      `json:"ambiguous_events"`
	Signed            bool     `json:"signed"`
	SignerKeyID       string   `json:"signer_key_id,omitempty"`
	SignatureChecked  bool     `json:"signature_checked"`
	SignatureValid    bool     `json:"signature_valid"`
	Errors            []string `json:"errors,omitempty"`
}

// InspectBundle runs every verification check and returns a full report. Unlike
// VerifyBundle it does not stop at the first failure, so a report can show both
// a valid checksum and a failed replay, for example. The returned error is nil
// when every check passes; the report itself carries per-check booleans.
func InspectBundle(b *FlightBundle, pub ed25519.PublicKey) (*VerificationReport, error) {
	rep := &VerificationReport{}
	if b == nil {
		rep.Errors = append(rep.Errors, ErrNilBundle.Error())
		return rep, ErrNilBundle
	}

	rep.FormatVersion = b.FormatVersion
	rep.RunID = b.Run.RunID
	rep.WorkflowName = b.Run.WorkflowName
	rep.WorkflowHash = b.Run.WorkflowHash
	rep.FinalStatus = string(b.Run.Status)
	rep.Events = len(b.Events)
	rep.ChecksumSHA256 = b.ChecksumSHA256
	rep.Signed = b.SignatureEd25519 != ""

	var failed []string
	fail := func(format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		rep.Errors = append(rep.Errors, msg)
		failed = append(failed, msg)
	}

	if b.FormatVersion != FormatVersionV1 {
		fail("format_version: got %q, want %q", b.FormatVersion, FormatVersionV1)
	}

	expected, err := computeChecksum(b.Run, b.Events)
	if err != nil {
		fail("checksum: compute failed: %v", err)
	} else if subtleCompare(b.ChecksumSHA256, expected) {
		rep.ChecksumValid = true
	} else {
		fail("checksum: got %q, expected %q", b.ChecksumSHA256, expected)
	}

	dag, dagErr := engine.ParseDAG([]byte(b.Run.WorkflowYAML))
	if dagErr != nil {
		fail("workflow_dag: %v", dagErr)
	} else if b.Run.WorkflowHash == "" || b.Run.WorkflowHash == dag.WorkflowHash {
		rep.WorkflowHashValid = true
	} else {
		fail("workflow_hash: bundle=%s parsed=%s", b.Run.WorkflowHash, dag.WorkflowHash)
	}

	if dagErr == nil {
		rep2, replayErr := engine.VerifyReplay(dag, b.Events)
		if replayErr != nil {
			fail("replay: %v", replayErr)
		} else {
			rep.ReplayValid = true
			rep.TasksCompleted = rep2.CompletedTasks
			rep.TasksTotal = rep2.TotalTasks
			rep.Checkpoints = rep2.Checkpoints
			rep.AmbiguousEvents = rep2.AmbiguousEvents
		}
	}

	if len(pub) > 0 {
		rep.SignatureChecked = true
		if err := VerifyBundleSignature(b, pub); err != nil {
			fail("signature: %v", err)
		} else {
			rep.SignatureValid = true
		}
	}
	rep.SignerKeyID = b.SignerKeyID

	if len(failed) > 0 {
		return rep, fmt.Errorf("bundle verification failed: %s", failed[0])
	}
	return rep, nil
}

func subtleCompare(got, want string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func canonicalPayload(run store.RunRecord, events []engine.Event) ([]byte, error) {
	normalized := events
	if normalized == nil {
		normalized = []engine.Event{}
	}
	return json.Marshal(canonicalBundlePayload{Run: run, Events: normalized})
}

// EncodePrivateKeyPEM marshals an Ed25519 private key to PKCS8 PEM.
func EncodePrivateKeyPEM(priv ed25519.PrivateKey) ([]byte, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: got %d bytes", ErrInvalidPrivateKey, len(priv))
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: privateKeyPEMType, Bytes: der}), nil
}

// EncodePublicKeyPEM marshals an Ed25519 public key to PKIX PEM.
func EncodePublicKeyPEM(pub ed25519.PublicKey) ([]byte, error) {
	if len(pub) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: got %d bytes", ErrInvalidPublicKey, len(pub))
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: publicKeyPEMType, Bytes: der}), nil
}

// LoadPrivateKeyFile reads a PKCS8 PEM Ed25519 private key from path.
func LoadPrivateKeyFile(path string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(raw)
	if block == nil || block.Type != privateKeyPEMType {
		return nil, fmt.Errorf("%w: %s does not contain a %s PEM block", ErrInvalidPrivateKey, path, privateKeyPEMType)
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPrivateKey, err)
	}
	priv, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%w: key is %T, not ed25519", ErrInvalidPrivateKey, key)
	}
	return priv, nil
}

// LoadPublicKeyFile reads a PKIX PEM Ed25519 public key from path.
func LoadPublicKeyFile(path string) (ed25519.PublicKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(raw)
	if block == nil || block.Type != publicKeyPEMType {
		return nil, fmt.Errorf("%w: %s does not contain a %s PEM block", ErrInvalidPublicKey, path, publicKeyPEMType)
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPublicKey, err)
	}
	pub, ok := key.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("%w: key is %T, not ed25519", ErrInvalidPublicKey, key)
	}
	return pub, nil
}
