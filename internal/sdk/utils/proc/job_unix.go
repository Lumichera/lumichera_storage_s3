//go:build linux || darwin || freebsd || openbsd || netbsd

package proc

import (
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"syscall"
)

// Supported 报告当前平台是否具备进程树隔离与整组回收能力。
func Supported() bool { return true }

// Job 在 Unix 平台基于独立进程组（Setpgid）实现进程树清理。
// 注意：Unix 进程组终止覆盖主动停止、父进程退出 Close 及预检超时回收，
// 但不等同于 Windows Job Object 在宿主自身被 SIGKILL 强杀时的内核自动清理语义。
type Job struct {
	mu   sync.Mutex
	pgid int
}

// NewKillOnCloseJob 创建 Unix 进程组管理器。
func NewKillOnCloseJob() (*Job, error) { return &Job{}, nil }

// Prepare 在 cmd.Start() 前配置 Setpgid=true，使子进程成为新进程组组长（pgid == pid）。
func (j *Job) Prepare(cmd *exec.Cmd) {
	if j == nil || cmd == nil {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// Assign 在 cmd.Start() 后核验子进程确实位于自身独立的进程组（pgid == pid），
// 确保后续 Terminate/Close 绝不会向宿主自身进程组发送信号。
func (j *Job) Assign(cmd *exec.Cmd) error {
	if j == nil {
		return errors.New("job is nil")
	}
	if cmd == nil || cmd.Process == nil {
		return errors.New("process is not started")
	}
	pid := cmd.Process.Pid
	pgid, err := syscall.Getpgid(pid)
	if err != nil {
		return fmt.Errorf("getpgid(%d): %w", pid, err)
	}
	if pgid != pid {
		return fmt.Errorf("process %d is not its own process group leader (pgid=%d)", pid, pgid)
	}
	j.mu.Lock()
	j.pgid = pgid
	j.mu.Unlock()
	return nil
}

// Terminate 向已确认归属的进程组发送 SIGKILL（幂等，组已退出时忽略 ESRCH）。
func (j *Job) Terminate() error {
	return j.killGroup()
}

// Close 清理同组残留后代进程并释放状态（幂等，组已退出时忽略 ESRCH）。
func (j *Job) Close() error {
	return j.killGroup()
}

func (j *Job) killGroup() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.pgid <= 0 {
		return nil
	}
	if err := syscall.Kill(-j.pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	j.pgid = 0
	return nil
}
