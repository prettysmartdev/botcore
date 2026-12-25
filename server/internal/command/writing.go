package command

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// writing is a set of files to write all or none of.
type writing struct {
	files []written
	// dirs are those that were made, the outermost first.
	dirs []string
}

// written is one file. Once it is there, undo takes it away again.
type written struct {
	name, path string
	data       []byte
	undo       func() error
}

// add plans a file. name is relative to dir, with slashes.
func (w *writing) add(dir, name string, data []byte) {
	w.files = append(w.files, written{name: name, path: filepath.Join(dir, filepath.FromSlash(name)), data: data})
}

// run writes the files. If one fails, the others are as they were before.
func (w *writing) run() error {
	for i := range w.files {
		f := &w.files[i]
		err := w.mkdir(filepath.Dir(f.path))
		if err == nil {
			err = f.write()
		}
		if err != nil {
			if undone := w.back(); undone != nil {
				return fmt.Errorf("%w; what was written before that couldn't be taken back: %w", err, undone)
			}
			return fmt.Errorf("nothing was changed in the project: %w", err)
		}
	}
	return nil
}

// mkdir makes a directory and those above it, and remembers which.
func (w *writing) mkdir(dir string) error {
	var missing []string
	for d := dir; ; d = filepath.Dir(d) {
		if _, err := os.Lstat(d); !errors.Is(err, fs.ErrNotExist) || d == filepath.Dir(d) {
			break
		}
		missing = append([]string{d}, missing...)
	}
	for _, d := range missing {
		if err := os.Mkdir(d, 0o755); err != nil {
			return err
		}
		w.dirs = append(w.dirs, d)
	}
	return nil
}

func (w *writing) back() error {
	var errs []error
	for i := len(w.files) - 1; i >= 0; i-- {
		if undo := w.files[i].undo; undo != nil {
			errs = append(errs, undo())
		}
	}
	for i := len(w.dirs) - 1; i >= 0; i-- {
		errs = append(errs, os.Remove(w.dirs[i]))
	}
	return errors.Join(errs...)
}

// write puts the file into its place in one step, so that a crash leaves the old one
// or the new one and no half of it.
func (f *written) write() error {
	mode := fs.FileMode(0o644)
	was, err := os.Lstat(f.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		f.undo = func() error { return os.Remove(f.path) }
	case err != nil:
		return err
	default:
		old, err := os.ReadFile(f.path)
		if err != nil {
			return err
		}
		mode = was.Mode().Perm()
		f.undo = func() error { return replaceFile(f.path, old, mode) }
	}
	if err := replaceFile(f.path, f.data, mode); err != nil {
		f.undo = nil // it is as it was
		return err
	}
	return nil
}

func replaceFile(path string, data []byte, mode fs.FileMode) error {
	t, err := os.CreateTemp(filepath.Dir(path), ".botcore-*")
	if err != nil {
		return err
	}
	_, err = t.Write(data)
	if err == nil {
		// So that the name doesn't get to the disk before what is in the file.
		err = t.Sync()
	}
	if err = errors.Join(err, t.Chmod(mode), t.Close()); err == nil {
		if err = os.Rename(t.Name(), path); err == nil {
			return nil
		}
	}
	return errors.Join(err, os.Remove(t.Name()))
}
