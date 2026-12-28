package main

import (
	"strings"
	"testing"
)

func TestNodeClosed(t *testing.T) {
	closed := "0.0.0.0/8,10.0.0.0/8,172.16.0.0/12, 192.168.0.0/16,fc00::/7,203.0.113.7/32"
	for _, node := range []string{"10.1.2.3", "172.18.0.4", "192.168.1.1", "203.0.113.7", "fd00::1", "::ffff:10.0.0.1"} {
		if err := nodeClosed(node, closed); err != nil {
			t.Errorf("%s: %v", node, err)
		}
	}
	for node, want := range map[string]string{
		"203.0.113.8": "add 203.0.113.8/32 to networkPolicy.public.except",
		"2001:db8::1": "add 2001:db8::1/128 to networkPolicy.public.except",
		"":            "can't be read",
		"node-1":      "can't be read",
	} {
		if err := nodeClosed(node, closed); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v", node, err)
		}
	}
	if err := nodeClosed("10.0.0.1", "10.0.0.0/8,what"); err != nil {
		t.Errorf("a range after the one that fits isn't read: %v", err)
	}
	if err := nodeClosed("8.8.8.8", "10.0.0.0/8,what"); err == nil || !strings.Contains(err.Error(), `"what"`) {
		t.Errorf("a range that can't be read: %v", err)
	}
}
