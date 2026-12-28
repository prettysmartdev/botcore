package main

import (
	"io/fs"
	"strings"
	"syscall"
	"testing"
	"time"
)

type info struct{ mode fs.FileMode }

func (info) Name() string        { return "kvm" }
func (info) Size() int64         { return 0 }
func (i info) Mode() fs.FileMode { return i.mode }
func (info) ModTime() time.Time  { return time.Time{} }
func (info) IsDir() bool         { return false }
func (info) Sys() any            { return nil }

const (
	bare   = "processor\t: 0\nflags\t\t: fpu vme\n\nprocessor\t: 1\nflags\t\t: fpu vme\n"
	intel  = "flags\t\t: fpu vmx sse\n"
	amd    = "flags\t\t: fpu svm sse\n"
	guest  = "flags\t\t: fpu hypervisor sse\n"
	nested = "flags\t\t: fpu hypervisor vmx sse\n"
)

// good is a device that works, for a process that may use it.
func good() facts {
	return facts{
		device: "/dev/kvm", info: info{fs.ModeDevice | fs.ModeCharDevice | 0o660}, group: 992,
		user: 1000, groups: []int{1000, 992}, version: 12, cpu: intel,
	}
}

func TestJudge(t *testing.T) {
	notThere := &fs.PathError{Op: "stat", Path: "/dev/kvm", Err: syscall.ENOENT}
	cases := []struct {
		what   string
		change func(*facts)
		gid    int
		// says has parts of the message, and not has what would be wrong in it.
		says, not []string
	}{
		{"no device in a virtual machine", func(f *facts) { f.statErr, f.cpu = notThere, guest }, 992,
			[]string{"there is no /dev/kvm", "without nested virtualization", "nodeSelector"}, []string{"modprobe"}},
		{"no device, though the processor can", func(f *facts) { f.statErr, f.cpu = notThere, nested }, 992,
			[]string{"there is no /dev/kvm", "module isn't loaded", "modprobe"}, []string{"without nested"}},
		{"the same with a processor of AMD", func(f *facts) { f.statErr, f.cpu = notThere, amd }, 992,
			[]string{"kvm_amd"}, []string{"without nested"}},
		{"no device and no processor for it", func(f *facts) { f.statErr, f.cpu = notThere, bare }, 992,
			[]string{"there is no /dev/kvm", "This node has no KVM", "firmware", "nodeSelector"}, []string{"nested"}},
		{"nothing known of the processor", func(f *facts) { f.statErr, f.cpu = notThere, "" }, 992,
			[]string{"This node has no KVM"}, []string{"nested"}},
		{"it can't be looked at", func(f *facts) { f.statErr = syscall.EIO }, 992,
			[]string{"can't be looked at", "input/output error"}, nil},
		{"a directory, as a hostPath without a type makes", func(f *facts) { f.info = info{fs.ModeDir | 0o755} }, 992,
			[]string{"is a directory and not a device"}, nil},
		{"a file", func(f *facts) { f.info = info{0o644} }, 992, []string{"is a file and not a device"}, nil},
		{"a disk", func(f *facts) { f.info = info{fs.ModeDevice | 0o660} }, 992, []string{"and not a device"}, nil},
		{"a device without a driver", func(f *facts) { f.openErr, f.cpu = syscall.ENXIO, guest }, 992,
			[]string{"no KVM behind it", "without nested virtualization"}, nil},
		{"another group than the values say", func(f *facts) { f.openErr, f.groups = syscall.EACCES, []int{1000, 108} }, 108,
			[]string{"no permission", "group 992 with mode 0660", "user 1000 in the groups 1000, 108",
				"kvm.gid is 108 in the chart's values, and the node's /dev/kvm belongs to group 992: set kvm.gid to 992"}, nil},
		{"the process isn't in the group", func(f *facts) { f.openErr, f.groups = syscall.EACCES, []int{1000} }, -1,
			[]string{"has to be in group 992: set kvm.gid to 992"}, []string{"kvm.gid is"}},
		{"a mode that keeps the group out", func(f *facts) {
			f.openErr, f.info = syscall.EACCES, info{fs.ModeDevice | fs.ModeCharDevice | 0o600}
		}, 992, []string{"mode 0600", "keeps the group out", "udev"}, []string{"set kvm.gid"}},
		{"the container may not use the device", func(f *facts) { f.openErr = syscall.EPERM }, 992,
			[]string{"the container itself may not use the device", "kvm.mode privileged"}, []string{"set kvm.gid"}},
		{"another error", func(f *facts) { f.openErr = syscall.EMFILE }, 992, []string{"can't be opened", "too many open files"}, nil},
		{"something else than KVM", func(f *facts) { f.version, f.versionErr = 0, syscall.ENOTTY }, 992,
			[]string{"doesn't answer as KVM does"}, nil},
		{"another version", func(f *facts) { f.version = 11 }, 992, []string{"version 11", "needs 12"}, nil},
		{"no virtual machine inside a virtual machine", func(f *facts) { f.createErr, f.cpu = syscall.ENODEV, nested }, 992,
			[]string{"can't make a virtual machine", "nested virtualization is off or doesn't work"}, nil},
		{"no virtual machine on a real one", func(f *facts) { f.createErr = syscall.EBUSY }, 992,
			[]string{"can't make a virtual machine", "firmware"}, []string{"nested"}},
	}
	for _, c := range cases {
		t.Run(c.what, func(t *testing.T) {
			f := good()
			c.change(&f)
			_, err := judge(f, c.gid)
			if err == nil {
				t.Fatal("it finds nothing wrong")
			}
			for _, s := range c.says {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("the message doesn't say %q:\n%v", s, err)
				}
			}
			for _, s := range c.not {
				if strings.Contains(err.Error(), s) {
					t.Errorf("the message says %q:\n%v", s, err)
				}
			}
		})
	}
}

func TestNothingWrong(t *testing.T) {
	for _, gid := range []int{-1, 992, 5} { // a device that everybody may open needs no group
		if says, err := judge(good(), gid); err != nil || says != "/dev/kvm can make virtual machines" {
			t.Errorf("with -gid %d: %q, %v", gid, says, err)
		}
	}
}
