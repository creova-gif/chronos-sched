package engine

import (
	"strings"
	"testing"
)

func TestSuspectSecretPatterns(t *testing.T) {
	cases := map[string][]byte{
		"pem private key": []byte("cert stuff\n-----BEGIN RSA PRIVATE KEY-----\nMIIE..."),
		"generic pem":     []byte("-----BEGIN PRIVATE KEY-----\nabcdef"),
		"openssh key":     []byte("-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaA=="),
		"aws access key":  []byte("config: AKIAIOSFODNN7EXAMPLE region=us-east-1"),
		"github pat":      []byte("token=ghp_" + strings.Repeat("a", 36)),
		"github fine pat": []byte("github_pat_" + strings.Repeat("A1_", 10)),
		"slack token":     []byte("xoxb-1234567890-abcdefghijkl"),
		"google api key":  []byte("key=AIza" + strings.Repeat("Sy", 17) + "q "), // AIza + exactly 35 chars
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			match, ok := SuspectSecret(data)
			if !ok {
				t.Fatal("expected detection")
			}
			if len(match) > 24 {
				t.Fatalf("match preview should be truncated, got %d chars", len(match))
			}
		})
	}
}

func TestSuspectSecretCleanData(t *testing.T) {
	clean := []byte(`{"status":"ok","rows":42,"note":"no credentials here"}`)
	if match, ok := SuspectSecret(clean); ok {
		t.Fatalf("false positive on clean data: %q", match)
	}
	// Public cert PEM is not flagged — it is not credential material.
	cert := []byte("-----BEGIN CERTIFICATE-----\nMIIB...")
	if match, ok := SuspectSecret(cert); ok {
		t.Fatalf("false positive on public cert: %q", match)
	}
}
