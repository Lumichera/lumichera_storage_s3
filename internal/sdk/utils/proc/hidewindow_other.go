//go:build !windows

package proc

import "os/exec"

// HideWindow 在非 Windows 平台上没有对应概念，这里是空实现，
// 好让调用方不必自己写平台判断。
func HideWindow(cmd *exec.Cmd) {}
