package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// discover finds the socket of the awman daemon on this machine. A running
// daemon writes it to server.json in its data home.
func discover() (string, error) {
	home, err := dataHome()
	if err != nil {
		return "", err
	}
	file := filepath.Join(home, "data", "daemon", "server.json")
	data, err := os.ReadFile(file)
	if errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("there is no %s: is the awman daemon running?", file)
	}
	if err != nil {
		return "", fmt.Errorf("looking for the awman daemon: %w", err)
	}
	var server struct {
		Transport struct {
			Kind    string `json:"kind"`
			Address string `json:"address"`
		} `json:"transport"`
	}
	if err := json.Unmarshal(data, &server); err != nil {
		return "", fmt.Errorf("%s is not what awman writes: %w", file, err)
	}
	if server.Transport.Kind != "unix_socket" {
		return "", fmt.Errorf("%s names a transport of the kind %q, and only a unix_socket can be used", file, server.Transport.Kind)
	}
	if server.Transport.Address == "" {
		return "", fmt.Errorf("%s names no socket", file)
	}
	return server.Transport.Address, nil
}

// dataHome is where awman keeps its data. The order is awman's own, and so is
// the rule that an empty variable counts as one that isn't set.
func dataHome() (string, error) {
	if v := os.Getenv("AWMAN_HOME"); strings.TrimSpace(v) != "" {
		return v, nil
	}
	if v := os.Getenv("XDG_DATA_HOME"); v != "" {
		return filepath.Join(v, "awman"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("looking for awman's data home: %w", err)
	}
	return filepath.Join(home, ".awman"), nil
}
