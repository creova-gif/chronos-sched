package engine

import "regexp"

// High-signal credential patterns for warn-only artifact scanning. Deliberately
// small — this is a tripwire, not a DLP engine; false positives are worse than
// a narrow list because the warning is advisory (artifacts still store).
var secretPatterns = []*regexp.Regexp{
	// PEM-encoded private key material.
	regexp.MustCompile(`-----BEGIN (?:RSA |EC |DSA |OPENSSH |PGP |ENCRYPTED )?PRIVATE KEY(?: BLOCK)?-----`),
	// AWS access key ID.
	regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
	// GitHub PATs (classic + fine-grained).
	regexp.MustCompile(`\bghp_[A-Za-z0-9]{36}\b`),
	regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{22,}\b`),
	// Slack tokens.
	regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`),
	// Google API keys.
	regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`),
}

// SuspectSecret scans data for high-signal credential patterns and returns the
// first match (truncated to a safe prefix so the secret itself is never echoed
// into logs or responses). Binary data may produce false positives; callers
// should treat a hit as warn-only.
func SuspectSecret(data []byte) (match string, ok bool) {
	for _, re := range secretPatterns {
		if m := re.Find(data); m != nil {
			preview := string(m)
			if len(preview) > 16 {
				preview = preview[:16] + "…"
			}
			return preview, true
		}
	}
	return "", false
}
