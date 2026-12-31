package instkey

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"time"
)

// BusServerName is the name in the certificate of every instance. They reach each
// other by address, so the name is a constant, and each side asks for it.
const BusServerName = "instance.bus.botcore.internal"

// The certificate of the authority is the same at every instance, byte for byte, and
// has fixed dates: no clock decides whether it is valid.
var (
	authorityFrom  = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	authorityUntil = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
)

// certificateFor is how long the certificate of an instance is valid: longer than any
// process runs.
const certificateFor = 20 * 365 * 24 * time.Hour

// authority makes the certificate authority of the installation's bus. Its private key
// stays in this function's callers, which are in this package.
func (k Key) authority() (ed25519.PrivateKey, *x509.Certificate, error) {
	key := ed25519.NewKeyFromSeed(k.derive(forAuthority, ed25519.SeedSize))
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
	// Ed25519 signs without random numbers, so this is the same everywhere.
	der, err := x509.CreateCertificate(nil, tmpl, tmpl, key.Public(), key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return key, cert, err
}

// BusTLS is what an instance needs for the connections of the bus, in both directions:
// a certificate of its own that the installation's authority signed just now, for a key
// pair that is made here and kept in memory, and the rule that the other side must show
// one of the same authority, over TLS 1.3. now is this instance's clock. The certificate
// is valid from a day before it, so that an instance whose clock is behind takes it.
//
// Nothing is written anywhere, and the authority's private key is gone when this returns.
func (k Key) BusTLS(now time.Time) (*tls.Config, error) {
	caKey, ca, err := k.authority()
	if err != nil {
		return nil, err
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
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
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, pub, caKey)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}},
		RootCAs:      pool,
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ServerName:   BusServerName,
		MinVersion:   tls.VersionTLS13,
	}, nil
}
