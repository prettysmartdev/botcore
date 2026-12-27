package journaltest

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
)

// EnvAw names a checkout of aw that is built. README.md has more.
const EnvAw = "BOTCORE_TEST_AW"

// aw's own tests kill agents and start them again. They hold with this
// package's service in the place of aw's example.
func TestAwsOwnTests(t *testing.T) {
	aw := os.Getenv(EnvAw)
	if aw == "" {
		t.Skip(EnvAw + " names no checkout of aw")
	}
	service := filepath.Join(aw, "target", "debug", "journal-service")
	example := service + ".example"
	// A run of this test that was killed left it there.
	if err := os.Rename(example, service); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := os.Stat(service); err != nil {
		t.Fatalf("aw's example service is not built: %v", err)
	}
	ours := service + ".botcore"
	build := exec.Command("go", "build", "-o", ours, "./cmd/journal-service")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	// It is moved and not written over, because cargo has a second name for the
	// same file.
	if err := os.Rename(service, example); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Rename(example, service); err != nil {
			t.Errorf("the example service is still at %s: %v", example, err)
		}
	}()
	if err := os.Rename(ours, service); err != nil {
		t.Fatal(err)
	}

	tests := exec.CommandContext(t.Context(), "cargo", "test", "-p", "aw", "--test", "journal")
	tests.Dir = aw
	out, err := tests.CombinedOutput()
	if err != nil {
		t.Errorf("%v\n%s", err, out)
	}
	passed, failed := results(out)
	if passed < awsTests || failed > 0 {
		t.Errorf("%d of aw's tests passed and %d failed, want at least %d and 0:\n%s", passed, failed, awsTests, out)
	}
	t.Logf("%d of aw's tests passed, and %d failed", passed, failed)
}

// awsTests is how many tests of the journal aw had when this package was last
// tried with it. Fewer say that some were not found or were left out.
const awsTests = 35

var cargoResult = regexp.MustCompile(`(?m)^test result: \w+\. (\d+) passed; (\d+) failed;`)

// results adds up what cargo says of its tests.
func results(out []byte) (passed, failed int) {
	for _, m := range cargoResult.FindAllSubmatch(out, -1) {
		// They are digits. A number that is too large for an int is none of cargo's.
		p, _ := strconv.Atoi(string(m[1]))
		f, _ := strconv.Atoi(string(m[2]))
		passed, failed = passed+p, failed+f
	}
	return passed, failed
}

func TestResultsOfCargo(t *testing.T) {
	const all = "running 35 tests\ntest a ... ok\n\ntest result: ok. 35 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 9.13s\n"
	for _, test := range []struct {
		about, out     string
		passed, failed int
	}{
		{"all", all, 35, 0},
		{"none", "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 35 filtered out; finished in 0.00s\n", 0, 0},
		{"one failed", "test result: FAILED. 34 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 9.13s\n", 34, 1},
		{"two programs", all + "test result: FAILED. 1 passed; 2 failed; 0 ignored\n", 36, 2},
		{"no result", "error: no test target named `journal`\n", 0, 0},
		{"another line", "said: test result: ok. 35 passed; 0 failed;\n", 0, 0},
	} {
		if passed, failed := results([]byte(test.out)); passed != test.passed || failed != test.failed {
			t.Errorf("%s: %d passed and %d failed, want %d and %d", test.about, passed, failed, test.passed, test.failed)
		}
	}
}
