//go:build !windows

package websocket

import (
	"os"
	"testing"
)

func preventRecoveryRead(t *testing.T, path string) error {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("permission bits do not apply to root")
	}
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0600) })
	return os.ErrPermission
}
