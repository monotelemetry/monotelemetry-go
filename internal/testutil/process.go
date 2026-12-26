package testutil

import (
	"os"
	"os/exec"
	"testing"
)

func RunIsolated(t *testing.T) (string, bool) {
	t.Helper()
	if os.Getenv("MTEL_TEST_CHILD") == t.Name() {
		return "", false
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "MTEL_TEST_CHILD="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return string(out), true
}
