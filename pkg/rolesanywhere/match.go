package rolesanywhere

import (
	"crypto/x509"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// CertField selects which certificate name is matched against the selection
// regex: the leaf's Subject CN or its Issuer CN.
type CertField int

const (
	// FieldSubject matches against the certificate's Subject CommonName.
	FieldSubject CertField = iota
	// FieldIssuer matches against the certificate's Issuer CommonName.
	FieldIssuer
)

// String returns the wire name of the field ("subject" or "issuer"), matching
// the value ParseCertField accepts. It is used in selection error messages.
func (f CertField) String() string {
	switch f {
	case FieldSubject:
		return "subject"
	case FieldIssuer:
		return "issuer"
	default:
		return fmt.Sprintf("CertField(%d)", int(f))
	}
}

// ParseCertField parses the config value naming which CN to match. Only
// "subject" and "issuer" are accepted.
func ParseCertField(s string) (CertField, error) {
	switch s {
	case "subject":
		return FieldSubject, nil
	case "issuer":
		return FieldIssuer, nil
	default:
		return 0, fmt.Errorf("invalid certificate field %q: want \"subject\" or \"issuer\"", s)
	}
}

// StoreLoc selects which system certificate store to scan.
type StoreLoc int

const (
	// StoreUser is the per-user certificate store.
	StoreUser StoreLoc = iota
	// StoreMachine is the machine/system certificate store.
	StoreMachine
)

// String returns the wire name of the store ("user" or "machine"), matching
// the value ParseStoreLoc accepts. It is used in scan diagnostics.
func (l StoreLoc) String() string {
	switch l {
	case StoreUser:
		return "user"
	case StoreMachine:
		return "machine"
	default:
		return fmt.Sprintf("StoreLoc(%d)", int(l))
	}
}

// ParseStoreLoc parses the config value naming which store to scan. Only
// "user" and "machine" are accepted.
func ParseStoreLoc(s string) (StoreLoc, error) {
	switch s {
	case "user":
		return StoreUser, nil
	case "machine":
		return StoreMachine, nil
	default:
		return 0, fmt.Errorf("invalid certificate store %q: want \"user\" or \"machine\"", s)
	}
}

// matchCert reports whether the certificate's selected CN matches re. The
// match is unanchored (plain re.MatchString), so the regex is a substring
// selector — this is the caddy-certstore selection contract. First-wins
// semantics across multiple identities live in the caller.
func matchCert(cert *x509.Certificate, f CertField, re *regexp.Regexp) bool {
	var cn string
	switch f {
	case FieldSubject:
		cn = cert.Subject.CommonName
	case FieldIssuer:
		cn = cert.Issuer.CommonName
	}
	return re.MatchString(cn)
}

// noMatchError reports a scan of scanned identities that selected none.
// issuers are the Issuer CNs of the parsed certificates, in scan order; the
// error lists each once, so a log shows which CA the store's certificates
// actually came from. Subject CNs are left out: they can name a user.
func noMatchError(f CertField, re *regexp.Regexp, scanned int, issuers []string) error {
	var distinct []string
	for _, cn := range issuers {
		if !slices.Contains(distinct, cn) {
			distinct = append(distinct, cn)
		}
	}
	quoted := make([]string, len(distinct))
	for i, cn := range distinct {
		quoted[i] = strconv.Quote(cn)
	}
	return fmt.Errorf("no certificate with %s CN matching %q (scanned %d identities; issuers: %s)",
		f, re, scanned, strings.Join(quoted, ", "))
}
