//go:build vmtest

package vmruntime

import (
	"os"
	"testing"

	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vm/node"
)

// startNodes exercises the network protocol even when both hosts run locally.
func startNodes(t *testing.T) map[string]node.Host {
	t.Helper()
	a, b := os.Getenv("STZ_TEST_NODE_A"), os.Getenv("STZ_TEST_NODE_B")
	if a != "" || b != "" {
		if a == "" || b == "" || a == b {
			t.Fatal("set two distinct test node endpoints")
		}
		hosts := make(map[string]node.Host)
		for name, endpoint := range map[string]string{"a": a, "b": b} {
			host, err := node.NewRemote(endpoint, os.Getenv("STZ_TEST_CA"), os.Getenv("STZ_TEST_CERT"), os.Getenv("STZ_TEST_KEY"))
			if err != nil {
				t.Fatal(err)
			}
			hosts[name] = host
		}
		return hosts
	}
	return vmnodes.Pair(t).Hosts
}
