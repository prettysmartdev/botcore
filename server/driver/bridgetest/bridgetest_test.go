package bridgetest_test

import (
	"fmt"
	"testing"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/bridgetest"
)

func TestTable(t *testing.T) {
	for _, shares := range []bool{true, false} {
		t.Run(fmt.Sprintf("SharesTx %v", shares), func(t *testing.T) {
			t.Parallel()
			bridgetest.Run(t, func(t *testing.T, databaseURL string) (driver.Bridge, bridgetest.App) {
				q, err := bridgetest.OpenTable(t.Context(), databaseURL, shares)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(q.Close)
				return q, q
			})
		})
	}
}
