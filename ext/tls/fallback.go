package tls

import (
	cryptotls "crypto/tls"
	"crypto/x509"
	"errors"
	"strings"

	"github.com/ShellMonster/anansi-spider/anansi"
)

// IsTLSHandshakeError reports whether err is a verified TLS handshake,
// certificate, alert, or record-layer protocol failure rather than a timeout,
// cancellation, DNS, TCP connect, unsupported scheme, policy rejection, or
// HTTP-level error.
//
// It is designed as a pure predicate for composable fallback downloaders
// (such as anansi.FallbackDownloader) deciding whether to fall back from
// ext/tls to another anansi.Downloader (e.g., anansi.HTTPDownloader or ext/rod).
func IsTLSHandshakeError(err error) bool {
	if err == nil {
		return false
	}
	if anansi.IsNonFallbackError(err) ||
		errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrUnknownProfile) ||
		errors.Is(err, ErrInvalidFingerprint) ||
		errors.Is(err, ErrDisallowedContentType) {
		return false
	}

	// 1. Typed stdlib crypto/tls and x509 errors.
	var (
		stdRecordErr  cryptotls.RecordHeaderError
		stdCertVerErr *cryptotls.CertificateVerificationError
		stdAlertErr   cryptotls.AlertError
		unknownAuth   x509.UnknownAuthorityError
		hostnameErr   x509.HostnameError
		certInvalid   x509.CertificateInvalidError
		sysRootsErr   x509.SystemRootsError
		insecureAlg   x509.InsecureAlgorithmError
		constraintErr x509.ConstraintViolationError
	)
	if errors.As(err, &stdRecordErr) ||
		errors.As(err, &stdCertVerErr) ||
		errors.As(err, &stdAlertErr) ||
		errors.As(err, &unknownAuth) ||
		errors.As(err, &hostnameErr) ||
		errors.As(err, &certInvalid) ||
		errors.As(err, &sysRootsErr) ||
		errors.As(err, &insecureAlg) ||
		errors.As(err, &constraintErr) {
		return true
	}

	// 2. String match for bogdanfinn/utls (separate fork whose unexported/forked
	// TLS error types do not match stdlib crypto/tls types via errors.As).
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "anansi/tls:") ||
		strings.Contains(msg, "context canceled") ||
		strings.Contains(msg, "deadline exceeded") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "unsupported protocol scheme") {
		return false
	}
	for _, needle := range []string{
		"remote error: tls:",
		"local error: tls:",
		"tls: ",
		"tls handshake",
		"x509:",
		"handshake failure",
		"protocol version",
		"unrecognized name",
		"first record does not look like a tls handshake",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}
