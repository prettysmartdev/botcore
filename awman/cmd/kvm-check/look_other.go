//go:build !linux

package main

import "errors"

// look finds nothing: KVM is a part of Linux.
func look(device string) facts {
	return facts{device: device, statErr: errors.New("only Linux has KVM")}
}
