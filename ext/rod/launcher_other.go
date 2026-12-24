//go:build windows

package rod

import (
	"os"
	"os/exec"
)

// setProcessGroup is a no-op on Windows where Unix process groups are absent.
func setProcessGroup(_ *exec.Cmd) {}

// killProcessGroup terminates the launched browser process by PID on Windows.
func killProcessGroup(pid int) {
	if pid <= 0 {
		return
	}
	if proc, err := os.FindProcess(pid); err == nil {
		_ = proc.Kill()
	}
}
