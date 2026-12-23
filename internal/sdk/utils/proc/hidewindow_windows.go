//go:build windows

package proc

import (
	"os/exec"
	"syscall"
)

// createNoWindow 对应 Win32 的 CREATE_NO_WINDOW，syscall 包没有导出它。
// 单靠 HideWindow（STARTF_USESHOWWINDOW + SW_HIDE）对控制台子系统的程序
// 并不总是生效，两个一起用才能可靠地不弹窗。
const createNoWindow = 0x08000000

// HideWindow 让子进程不要弹出控制台窗口。
//
// 托盘应用自身没有控制台，启动 powershell、nvidia-smi、exiftool 这类控制台程序时
// 系统会为它新建一个窗口并一闪而过。调用方在 Start/Run 之前调用本函数即可避免。
func HideWindow(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.HideWindow = true
	cmd.SysProcAttr.CreationFlags |= createNoWindow
}
