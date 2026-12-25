package sqlite

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// fileID names the file at path. A copy that is put in its place has another
// name, unless it was written over the old one. Empty if that can't be told.
func fileID(path string) string {
	var st unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, 0, unix.STATX_INO|unix.STATX_BTIME, &st); err != nil || st.Mask&unix.STATX_INO == 0 {
		return ""
	}
	id := fmt.Sprintf("inode %d", st.Ino)
	if st.Mask&unix.STATX_BTIME != 0 {
		// A number of a file that was removed is soon given to another one.
		id += fmt.Sprintf(", made at %d.%09d", st.Btime.Sec, st.Btime.Nsec)
	}
	return id
}
