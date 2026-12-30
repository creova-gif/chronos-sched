package export

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store/sqlite"
)

func TestSignedBundleRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcDB, err := sqlite.Open(filepath.Join(t.TempDir(), "src.db"))
	if err != nil {
		t.Fatalf("open src db: %v", err)
	}
	defer func() { _ = srcDB.Close() }()

	_, rootRunID, _ := seedSampleRunAndFork(t, srcDB)

	pub, priv, err := GenerateKeypair()
	if err != nil {
		t.Fatalf("GenerateKeypair: %v", err)
	}

	bundle, err := ExportBundleSigned(ctx, srcDB, rootRunID, priv)
	if err != nil {
		t.Fatalf("ExportBundleSigned: %v", err)
	}
	if bundle.SignerKeyID == "" || bundle.SignatureEd25519 == "" {
		t.Fatalf("expected signer_key_id and signature_ed25519 set, got %+v", bundle)
	}
	if bundle.SignerKeyID != PublicKeyID(pub) {
		t.Fatalf("SignerKeyID=%q, want %q", bundle.SignerKeyID, PublicKeyID(pub))
	}

	// JSON round-trip preserves the attestation fields.
	raw, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	var decoded FlightBundle
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if decoded.SignatureEd25519 != bundle.SignatureEd25519 || decoded.SignerKeyID != bundle.SignerKeyID {
		t.Fatalf("attestation fields lost in JSON round-trip")
	}

	// Unsigned-path verifier still accepts a signed bundle.
	if err := VerifyBundle(&decoded); err != nil {
		t.Fatalf("VerifyBundle on signed bundle: %v", err)
	}
	if err := VerifyBundleSignature(&decoded, pub); err != nil {
		t.Fatalf("VerifyBundleSignature: %v", err)
	}
}

func TestVerifyBundleSignatureRejects(t *testing.T) {
	ctx := context.Background()
	srcDB, err := sqlite.Open(filepath.Join(t.TempDir(), "src.db"))
	if err != nil {
		t.Fatalf("open src db: %v", err)
	}
	defer func() { _ = srcDB.Close() }()
	_, rootRunID, _ := seedSampleRunAndFork(t, srcDB)

	pub, priv, err := GenerateKeypair()
	if err != nil {
		t.Fatalf("GenerateKeypair: %v", err)
	}
	otherPub, _, err := GenerateKeypair()
	if err != nil {
		t.Fatalf("GenerateKeypair other: %v", err)
	}

	signed, err := ExportBundleSigned(ctx, srcDB, rootRunID, priv)
	if err != nil {
		t.Fatalf("ExportBundleSigned: %v", err)
	}

	// Unsigned bundle -> ErrMissingSignature.
	unsigned, err := ExportBundle(ctx, srcDB, rootRunID)
	if err != nil {
		t.Fatalf("ExportBundle: %v", err)
	}
	if err := VerifyBundleSignature(unsigned, pub); !errors.Is(err, ErrMissingSignature) {
		t.Fatalf("expected ErrMissingSignature, got %v", err)
	}

	// Wrong key -> ErrSignerKeyMismatch (key id differs) surfaced inside the error.
	if err := VerifyBundleSignature(signed, otherPub); !errors.Is(err, ErrSignerKeyMismatch) {
		t.Fatalf("expected ErrSignerKeyMismatch, got %v", err)
	}

	// Same key id but tampered signature bytes -> ErrInvalidSignature.
	tamperedSig := *signed
	tamperedSig.SignatureEd25519 = "00" + signed.SignatureEd25519[2:]
	if err := VerifyBundleSignature(&tamperedSig, pub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for corrupted signature, got %v", err)
	}

	// Forged bundle: re-sign tampered events with the attacker's own key but
	// keep the victim's signer_key_id -> mismatch detected before crypto.
	forged, err := ExportBundle(ctx, srcDB, rootRunID)
	if err != nil {
		t.Fatalf("ExportBundle forged: %v", err)
	}
	forged.Events = append([]engine.Event(nil), forged.Events...)
	forged.Events[1].WorkerID = "attacker-worker"
	if err := SignBundle(forged, priv); err != nil {
		t.Fatalf("SignBundle forged: %v", err)
	}
	forged.SignerKeyID = PublicKeyID(otherPub)
	if err := VerifyBundleSignature(forged, pub); !errors.Is(err, ErrSignerKeyMismatch) {
		t.Fatalf("expected ErrSignerKeyMismatch on forged key id, got %v", err)
	}

	// Nil bundle.
	if err := VerifyBundleSignature(nil, pub); !errors.Is(err, ErrNilBundle) {
		t.Fatalf("expected ErrNilBundle, got %v", err)
	}
}

func TestInspectBundleReport(t *testing.T) {
	ctx := context.Background()
	srcDB, err := sqlite.Open(filepath.Join(t.TempDir(), "src.db"))
	if err != nil {
		t.Fatalf("open src db: %v", err)
	}
	defer func() { _ = srcDB.Close() }()
	_, rootRunID, _ := seedSampleRunAndFork(t, srcDB)

	pub, priv, err := GenerateKeypair()
	if err != nil {
		t.Fatalf("GenerateKeypair: %v", err)
	}

	signed, err := ExportBundleSigned(ctx, srcDB, rootRunID, priv)
	if err != nil {
		t.Fatalf("ExportBundleSigned: %v", err)
	}

	rep, err := InspectBundle(signed, pub)
	if err != nil {
		t.Fatalf("InspectBundle: %v (report %+v)", err, rep)
	}
	if !rep.ChecksumValid || !rep.WorkflowHashValid || !rep.ReplayValid || !rep.SignatureValid {
		t.Fatalf("expected all checks true, got %+v", rep)
	}
	if !rep.Signed || !rep.SignatureChecked {
		t.Fatalf("expected signed+checked, got %+v", rep)
	}
	if rep.RunID != rootRunID || rep.TasksTotal != 3 || rep.TasksCompleted != 3 || rep.FinalStatus != string(engine.RunStatusCompleted) {
		t.Fatalf("unexpected report contents: %+v", rep)
	}
	if len(rep.Errors) != 0 {
		t.Fatalf("expected no errors, got %v", rep.Errors)
	}

	// Report is JSON-serializable for CI consumption.
	if _, err := json.Marshal(rep); err != nil {
		t.Fatalf("marshal report: %v", err)
	}

	// Unsigned bundle, no key: passes with signed=false, signature unchecked.
	unsigned, err := ExportBundle(ctx, srcDB, rootRunID)
	if err != nil {
		t.Fatalf("ExportBundle: %v", err)
	}
	rep2, err := InspectBundle(unsigned, nil)
	if err != nil {
		t.Fatalf("InspectBundle unsigned: %v", err)
	}
	if rep2.Signed || rep2.SignatureChecked || rep2.SignatureValid {
		t.Fatalf("unsigned report should be signed=false checked=false, got %+v", rep2)
	}

	// Tampered bundle: integrity checks (checksum, signature) fail even though
	// the mutated field leaves replay invariants intact — replay verifies
	// structural legality of the event stream, not provenance. The report must
	// surface exactly which layers caught the tamper.
	tampered := *signed
	tampered.Events = append([]engine.Event(nil), signed.Events...)
	tampered.Events[1].WorkerID = "evil"
	rep3, err := InspectBundle(&tampered, pub)
	if err == nil {
		t.Fatalf("expected InspectBundle error for tampered bundle")
	}
	if rep3.ChecksumValid || rep3.SignatureValid {
		t.Fatalf("expected checksum+signature to fail, got %+v", rep3)
	}
	if !rep3.ReplayValid {
		t.Fatalf("replay should still pass on structurally legal tampered events, got %+v", rep3)
	}
	if len(rep3.Errors) < 2 {
		t.Fatalf("expected >=2 errors listed in report, got %v", rep3.Errors)
	}
}

func TestKeyfileRoundTrip(t *testing.T) {
	dir := t.TempDir()
	pub, priv, err := GenerateKeypair()
	if err != nil {
		t.Fatalf("GenerateKeypair: %v", err)
	}

	privPEM, err := EncodePrivateKeyPEM(priv)
	if err != nil {
		t.Fatalf("EncodePrivateKeyPEM: %v", err)
	}
	pubPEM, err := EncodePublicKeyPEM(pub)
	if err != nil {
		t.Fatalf("EncodePublicKeyPEM: %v", err)
	}

	privPath := filepath.Join(dir, "k.pem")
	pubPath := filepath.Join(dir, "k.pub.pem")
	writeFile := func(p string, b []byte) {
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}
	writeFile(privPath, privPEM)
	writeFile(pubPath, pubPEM)

	priv2, err := LoadPrivateKeyFile(privPath)
	if err != nil {
		t.Fatalf("LoadPrivateKeyFile: %v", err)
	}
	pub2, err := LoadPublicKeyFile(pubPath)
	if err != nil {
		t.Fatalf("LoadPublicKeyFile: %v", err)
	}
	if !priv2.Equal(priv) || !pub2.Equal(pub) {
		t.Fatalf("key material changed across PEM round-trip")
	}

	// Wrong-type files are rejected with typed errors.
	if _, err := LoadPrivateKeyFile(pubPath); !errors.Is(err, ErrInvalidPrivateKey) {
		t.Fatalf("expected ErrInvalidPrivateKey for public key file, got %v", err)
	}
	if _, err := LoadPublicKeyFile(privPath); !errors.Is(err, ErrInvalidPublicKey) {
		t.Fatalf("expected ErrInvalidPublicKey for private key file, got %v", err)
	}
	if _, err := LoadPrivateKeyFile(filepath.Join(dir, "missing.pem")); err == nil {
		t.Fatalf("expected error for missing file")
	}
}
