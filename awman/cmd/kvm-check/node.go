package main

import (
	"fmt"
	"net/netip"
	"strings"
)

// nodeClosed says whether the pods' NetworkPolicy keeps them from the node's own address.
// closed are the ranges that the policy leaves out of the public addresses, separated by
// commas, as the chart renders them. A node whose address is in none of them is a public
// address to the policy like any other, so an agent could reach what the node itself has at
// the ports that are open to public addresses.
func nodeClosed(node, closed string) error {
	ip, err := netip.ParseAddr(node)
	if err != nil {
		return fmt.Errorf("the node's address %q can't be read: %w", node, err)
	}
	ip = ip.Unmap()
	for _, text := range strings.Split(closed, ",") {
		if text = strings.TrimSpace(text); text == "" {
			continue
		}
		block, err := netip.ParsePrefix(text)
		if err != nil {
			return fmt.Errorf("the range %q of the NetworkPolicy can't be read: %w", text, err)
		}
		if block.Contains(ip) {
			return nil
		}
	}
	bits := 32
	if ip.Is6() {
		bits = 128
	}
	return fmt.Errorf("this node's own address %s is a public address, and the chart's NetworkPolicy lets the pods reach public addresses: add %s/%d to networkPolicy.public.except, and the addresses of the other nodes that are public as well", ip, ip, bits)
}
