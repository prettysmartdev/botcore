package main

import (
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"syscall"
)

// apiVersion is the only one that KVM has had since 2007. Its documentation says to
// refuse any other.
const apiVersion = 12

// facts are what there is to see of the device. Each step is tried only if the ones
// before it went well.
type facts struct {
	device string
	// info is of the device, or statErr says why there is none.
	info    fs.FileInfo
	statErr error
	// group owns the device.
	group int
	// user and groups are those of this process.
	user   int
	groups []int
	// openErr, versionErr and createErr are what opening the device, asking for its
	// version and making a virtual machine ended with.
	openErr    error
	version    int
	versionErr error
	createErr  error
	// cpu is /proc/cpuinfo, or empty.
	cpu string
}

// judge returns what is fine, or an error that says what is wrong and what to do. gid is
// the value kvm.gid of the chart, or less than 0 if it isn't known.
func judge(f facts, gid int) (string, error) {
	switch {
	case errors.Is(f.statErr, fs.ErrNotExist):
		return "", fmt.Errorf("there is no %s. %s", f.device, missing(f.cpu))
	case f.statErr != nil:
		return "", fmt.Errorf("%s can't be looked at: %w", f.device, f.statErr)
	case f.info.Mode()&fs.ModeCharDevice == 0:
		return "", fmt.Errorf("%s is %s and not a device. Something else has made it on the node, or in the container: remove it there, and load the module kvm_intel or kvm_amd", f.device, kind(f.info.Mode()))
	case errors.Is(f.openErr, syscall.ENXIO), errors.Is(f.openErr, syscall.ENODEV):
		// The file is there, and nothing in the kernel stands behind it.
		return "", fmt.Errorf("%s is there, but the node's kernel has no KVM behind it (%w). %s", f.device, f.openErr, missing(f.cpu))
	case errors.Is(f.openErr, fs.ErrPermission):
		return "", fmt.Errorf("no permission to open %s: %w. %s", f.device, f.openErr, denied(f, gid))
	case f.openErr != nil:
		return "", fmt.Errorf("%s can't be opened: %w", f.device, f.openErr)
	case f.versionErr != nil:
		return "", fmt.Errorf("%s doesn't answer as KVM does: %w. Look at the node's kernel log (dmesg)", f.device, f.versionErr)
	case f.version != apiVersion:
		return "", fmt.Errorf("%s has version %d of KVM's interface, and awman needs %d", f.device, f.version, apiVersion)
	case f.createErr != nil:
		return "", fmt.Errorf("%s can be opened, but it can't make a virtual machine: %w. %s", f.device, f.createErr, broken(f.cpu))
	}
	return fmt.Sprintf("%s can make virtual machines", f.device), nil
}

// flags are those of the first processor.
func flags(cpu string) []string {
	for line := range strings.Lines(cpu) {
		if name, value, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(name) == "flags" {
			return strings.Fields(value)
		}
	}
	return nil
}

// virtual says whether this is a virtual machine, and nested whether its processor can
// run virtual machines itself.
func virtual(cpu string) (virtual, nested bool) {
	have := flags(cpu)
	return slices.Contains(have, "hypervisor"), slices.Contains(have, "vmx") || slices.Contains(have, "svm")
}

const otherNodes = "or let nodeSelector and tolerations choose nodes that have KVM"

func missing(cpu string) string {
	switch vm, can := virtual(cpu); {
	case vm && !can:
		return "This node is a virtual machine without nested virtualization: turn that on for the machine, " + otherNodes
	case can:
		return "The processor can do it, so the module isn't loaded: load kvm_intel or kvm_amd on the node (modprobe), and at each start (/etc/modules-load.d)"
	}
	return "This node has no KVM. Its processor doesn't have it, or it is turned off in the firmware (VT-x or AMD-V): turn it on, " + otherNodes
}

func broken(cpu string) string {
	if vm, _ := virtual(cpu); vm {
		return "This node is a virtual machine, and its nested virtualization is off or doesn't work: turn it on for the machine, " + otherNodes
	}
	return "Look at the node's kernel log (dmesg). VT-x or AMD-V may be turned off in the firmware, or another hypervisor on the node has it"
}

func denied(f facts, gid int) string {
	perm := f.info.Mode().Perm()
	is := fmt.Sprintf("It belongs to group %d with mode %04o, and this process is user %d in the groups %s.", f.group, perm, f.user, list(f.groups))
	switch {
	case perm&0o060 != 0o060:
		return is + " The mode keeps the group out: on the node, set it to 0660, usually with a rule for udev"
	case gid >= 0 && gid != f.group:
		return is + fmt.Sprintf(" kvm.gid is %d in the chart's values, and the node's %s belongs to group %d: set kvm.gid to %d", gid, f.device, f.group, f.group)
	case !slices.Contains(f.groups, f.group):
		return is + fmt.Sprintf(" The process has to be in group %d: set kvm.gid to %d in the chart's values", f.group, f.group)
	}
	// The groups are right, so it isn't the file that says no.
	return is + " That is enough for the file, so the container itself may not use the device: it needs kvm.mode privileged, or a device plugin that gives it the device"
}

func list(groups []int) string {
	return strings.Trim(strings.ReplaceAll(fmt.Sprint(groups), " ", ", "), "[]")
}

func kind(m fs.FileMode) string {
	switch {
	case m.IsDir():
		return "a directory"
	case m.IsRegular():
		return "a file"
	}
	return "something else (" + m.String() + ")"
}
