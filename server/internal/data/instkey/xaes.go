package instkey

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/subtle"
	"fmt"
)

// NewAEAD returns XAES-256-GCM, as c2sp.org/XAES-256-GCM has it, for a key of 32 bytes.
// Each message gets a key of its own, made from the key and the first half of its nonce,
// and is sealed with AES-256-GCM under the other half. The nonce has 24 bytes, so random
// ones don't repeat in any number of messages that an installation can make. AES-256-GCM
// alone takes 12, and a key that is the same for years must not be used with more than
// 2^32 random ones of that length.
//
// All of it is from NIST: the key of a message is that of SP 800-108 in counter mode with
// CMAC and AES-256, and the rest is SP 800-38D.
func NewAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, fmt.Errorf("a key of %d bytes is not for AES-256", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	// The subkey of CMAC for whole blocks.
	x := &xaes{block: block}
	block.Encrypt(x.k1[:], x.k1[:])
	var carry byte
	for i := len(x.k1) - 1; i >= 0; i-- {
		x.k1[i], carry = x.k1[i]<<1|carry, x.k1[i]>>7
	}
	x.k1[len(x.k1)-1] ^= carry * 0x87
	return x, nil
}

type xaes struct {
	block cipher.Block
	k1    [aes.BlockSize]byte
}

func (x *xaes) NonceSize() int { return 24 }
func (x *xaes) Overhead() int  { return 16 }

// of is the cipher for the one message that has this nonce.
func (x *xaes) of(nonce []byte) cipher.AEAD {
	if len(nonce) != x.NonceSize() {
		panic("instkey: a nonce of the wrong length")
	}
	var key [32]byte
	for i := range 2 {
		half := key[i*aes.BlockSize:][:aes.BlockSize]
		copy(half, []byte{0, byte(i + 1), 'X', 0})
		copy(half[4:], nonce[:12])
		subtle.XORBytes(half, half, x.k1[:])
		x.block.Encrypt(half, half)
	}
	block, err := aes.NewCipher(key[:])
	if err == nil {
		var gcm cipher.AEAD
		if gcm, err = cipher.NewGCM(block); err == nil {
			return gcm
		}
	}
	panic(fmt.Sprintf("instkey: %v", err)) // only for a key of another length
}

func (x *xaes) Seal(dst, nonce, plain, extra []byte) []byte {
	return x.of(nonce).Seal(dst, nonce[12:], plain, extra)
}

func (x *xaes) Open(dst, nonce, sealed, extra []byte) ([]byte, error) {
	return x.of(nonce).Open(dst, nonce[12:], sealed, extra)
}
