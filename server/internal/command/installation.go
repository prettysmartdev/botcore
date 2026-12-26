package command

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"sync/atomic"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// installation has what is made of the key of the installation. It reads the key from
// the store once.
type installation struct {
	st  store.Store
	key atomic.Pointer[installationKey]
}

type installationKey struct {
	pages cipher.AEAD    // seals page tokens
	ids   *model.NameIDs // for the metrics, the spans and the runners
}

func (i *installation) get(ctx context.Context) (*installationKey, error) {
	if k := i.key.Load(); k != nil {
		return k, nil
	}
	key, err := i.st.PageKey(ctx)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("the key of the installation: %w", err)
	}
	pages, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	// Of two calls at once, both have read the same key.
	i.key.CompareAndSwap(nil, &installationKey{pages: pages, ids: model.NewNameIDs(key)})
	return i.key.Load(), nil
}
