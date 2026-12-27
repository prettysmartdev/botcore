package config

import (
	"bytes"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"
)

// certificateAge is for how long a certificate is used before the files are read
// again.
const certificateAge = 10 * time.Second

// TLS reads the certificate and its key. It is nil if there is none. The files are
// read again while botcore runs, so a renewed certificate needs no restart. If the
// new files can't be used, the certificate from before stays, and the log says so.
func (c Config) TLS(log *slog.Logger) (*tls.Config, error) {
	if c.TLSCert == "" {
		return nil, nil
	}
	f := &certificate{cert: c.TLSCert, key: c.TLSKey, log: log, age: certificateAge}
	if err := f.read(); err != nil {
		return nil, Invalid(err)
	}
	f.at = time.Now()
	return &tls.Config{GetCertificate: f.get}, nil
}

// certificate is a pair of files and what was last read from them.
type certificate struct {
	cert, key string
	log       *slog.Logger
	age       time.Duration

	mu         sync.Mutex
	reading    bool // somebody does, and the others don't wait for that
	at         time.Time
	pem        [2][]byte
	pair       *tls.Certificate
	complained string
}

func (f *certificate) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reading || time.Since(f.at) < f.age {
		return f.pair, nil
	}
	f.reading = true
	f.mu.Unlock()
	err := f.read()
	f.mu.Lock()
	f.at = time.Now()
	f.reading = false
	if err == nil {
		f.complained = ""
	} else if err.Error() != f.complained {
		f.complained = err.Error()
		f.log.Error("the TLS certificate can't be read again, and the one from before is still used", "err", err)
	}
	return f.pair, nil
}

// read takes what the files have now. It changes nothing if that isn't a certificate
// with its key, as when only one of the two has been replaced yet. One call at a time,
// and mu is free while the files are read, which can take long on a file system that is
// away.
func (f *certificate) read() error {
	cert, err := os.ReadFile(f.cert)
	if err != nil {
		return fmt.Errorf("can't use the certificate %s with the key %s: %w", f.cert, f.key, err)
	}
	key, err := os.ReadFile(f.key)
	if err != nil {
		return fmt.Errorf("can't use the certificate %s with the key %s: %w", f.cert, f.key, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pair != nil && bytes.Equal(cert, f.pem[0]) && bytes.Equal(key, f.pem[1]) {
		return nil
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err == nil && cutShort(cert) {
		err = errors.New("the last certificate in the file isn't complete")
	}
	if err != nil {
		return fmt.Errorf("can't use the certificate %s with the key %s: %w", f.cert, f.key, err)
	}
	if f.pair != nil {
		f.log.Info("the TLS certificate was renewed")
	}
	f.pem, f.pair = [2][]byte{cert, key}, &pair
	return nil
}

// cutShort reports whether a PEM file ends in the middle of a block, as when it is read
// while somebody writes it. crypto/tls takes the blocks before that and says nothing.
func cutShort(file []byte) bool {
	for {
		block, rest := pem.Decode(file)
		if block == nil {
			break
		}
		file = rest
	}
	const begin = "-----BEGIN "
	last := file[bytes.LastIndexByte(file, '\n')+1:]
	return bytes.Contains(file, []byte(begin)) || len(last) > 0 && bytes.HasPrefix([]byte(begin), last)
}
