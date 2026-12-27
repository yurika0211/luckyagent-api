package websocket

import (
	"testing"

	"golang.org/x/sys/windows"
)

// Windows Chmod(0) sets read-only and still allows opening for read.
// Keep a handle without FILE_SHARE_READ to exercise a real transient error.
func preventRecoveryRead(t *testing.T, path string) error {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := windows.CloseHandle(handle); err != nil {
			t.Error(err)
		}
	})
	return windows.ERROR_SHARING_VIOLATION
}
