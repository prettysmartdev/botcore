package main

import (
	"os"
	"slices"
	"syscall"
)

// The two requests to the device, from the kernel's linux/kvm.h.
const (
	kvmGetAPIVersion = 0xAE00
	kvmCreateVM      = 0xAE01
)

// look tries the device as awman would, and leaves nothing behind.
func look(device string) facts {
	f := facts{device: device, user: os.Geteuid()}
	f.groups, _ = os.Getgroups()
	if own := os.Getegid(); !slices.Contains(f.groups, own) {
		f.groups = append([]int{own}, f.groups...)
	}
	if cpu, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		f.cpu = string(cpu)
	}
	if f.info, f.statErr = os.Stat(device); f.statErr != nil {
		return f
	}
	if s, ok := f.info.Sys().(*syscall.Stat_t); ok {
		f.group = int(s.Gid)
	}
	// Anything else, such as a pipe, could keep the check waiting.
	if f.info.Mode()&os.ModeCharDevice == 0 {
		return f
	}
	var fd int
	if fd, f.openErr = syscall.Open(device, syscall.O_RDWR|syscall.O_CLOEXEC, 0); f.openErr != nil {
		return f
	}
	defer syscall.Close(fd)
	if f.version, f.versionErr = ioctl(fd, kvmGetAPIVersion); f.versionErr != nil || f.version != apiVersion {
		return f
	}
	vm, err := ioctl(fd, kvmCreateVM)
	if f.createErr = err; err == nil {
		syscall.Close(vm)
	}
	return f
}

// ioctl sends a request without an argument, again if a signal cut it off.
func ioctl(fd int, request uintptr) (int, error) {
	for {
		n, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), request, 0)
		switch errno {
		case 0:
			return int(n), nil
		case syscall.EINTR:
			continue
		}
		return 0, errno
	}
}
