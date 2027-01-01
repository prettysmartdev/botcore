package instkey

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"time"
)

// ErrNotOurs means that the other side of a connection of the bus showed a
// certificate that the authority of this installation didn't sign.
var ErrNotOurs = errors.New("the other side of the bus is no instance of this installation")

// BusServerName is the name in the certificate of every instance. They reach each
// other by address, so the name is a constant, and each side asks for it.
const BusServerName = "instance.bus.botcore.internal"

// The authority has the same key and name at every instance, and its certificate fixed
// dates: no clock decides whether it is valid.
var (
	authorityFrom  = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	authorityUntil = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
)

// certificateFor is how long the certificate of an instance is valid: longer than any
// process runs.
const certificateFor = 20 * 365 * 24 * time.Hour

// authority makes the certificate authority of the installation's bus. Its private key
// stays in this function's callers, which are in this package.
func (k Key) authority() (*mldsa.PrivateKey, *x509.Certificate, error) {
	key, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), k.derive(forAuthority, mldsa.PrivateKeySize))
	if err != nil {
		return nil, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "botcore installation bus"},
		NotBefore:             authorityFrom,
		NotAfter:              authorityUntil,
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	// The signature differs each time. Nobody looks at it: an instance compares with its own
	// authority, by the key and the name.
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return key, cert, err
}

// BusTLS is what an instance needs for the connections of the bus, in both directions:
// a certificate of its own that the installation's authority signed just now, for a key
// pair that is made here and kept in memory, and the rule that the other side must show
// one of the same authority, over TLS 1.3. The signatures are ML-DSA-65, and the key
// exchange has ML-KEM in it, so neither is for a quantum computer to break. clock is this instance's clock, and nil is
// time.Now. The certificate is valid from a day before it, so that an instance whose
// clock is behind takes it.
//
// Each side checks the other's certificate itself, in VerifyConnection, against the
// authority and the one name that every instance has. So it doesn't matter which name
// or address the side that connects asked for, and nothing but the authority is trusted:
// no certificate of the system, and none of another installation.
//
// Nothing is written anywhere, and the authority's private key is gone when this returns.
func (k Key) BusTLS(clock func() time.Time) (*tls.Config, error) {
	if clock == nil {
		clock = time.Now
	}
	now := clock()
	caKey, ca, err := k.authority()
	if err != nil {
		return nil, err
	}
	priv, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		return nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: BusServerName},
		DNSNames:     []string{BusServerName},
		NotBefore:    now.Add(-24 * time.Hour),
		NotAfter:     now.Add(certificateFor),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, priv.Public(), caKey)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	verify := func(cs tls.ConnectionState) error {
		if cs.Version != tls.VersionTLS13 {
			return errors.New("the bus takes TLS 1.3 only")
		}
		if len(cs.PeerCertificates) == 0 {
			return errors.New("the other side of the bus shows no certificate")
		}
		inter := x509.NewCertPool()
		for _, c := range cs.PeerCertificates[1:] {
			inter.AddCert(c)
		}
		_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: pool, Intermediates: inter, DNSName: BusServerName,
			CurrentTime: clock(), KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}})
		if err != nil {
			return fmt.Errorf("%w: %w", ErrNotOurs, err)
		}
		return nil
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		// The side that accepts asks for a certificate, and the side that connects
		// leaves the check to VerifyConnection, which both sides run: Go's own check
		// would compare the name with the address that was dialled.
		ClientAuth:         tls.RequireAnyClientCert,
		InsecureSkipVerify: true,
		VerifyConnection:   verify,
		ServerName:         BusServerName,
		CurvePreferences:   []tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024},
		MinVersion:         tls.VersionTLS13,
		MaxVersion:         tls.VersionTLS13,
	}, nil
}
