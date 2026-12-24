//go:build !windows

package rod

import (
	"os"
	"os/exec"
	"syscall"
)

// setProcessGroup places the launched Chromium binary and all of its spawned
// helper processes (renderer, GPU, utility, crashpad) into a dedicated Unix
// process group so cleanup can terminate the entire tree atomically.
func setProcessGroup(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// killProcessGroup forcefully terminates the process group rooted at pid.
func killProcessGroup(pid int) {
	if pid <= 0 {
		return
	}
	_ = syscall.Kill(-pid, syscall.SIGKILL)
	if proc, err := os.FindProcess(pid); err == nil {
		_ = proc.Kill()
	}
}
