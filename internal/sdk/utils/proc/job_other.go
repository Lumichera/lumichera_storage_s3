//go:build !windows && !linux && !darwin && !freebsd && !openbsd && !netbsd

package proc

import (
	"errors"
	"os/exec"
)

// ErrUnsupported 表示当前平台尚不支持进程树隔离与整组回收。
var ErrUnsupported = errors.New("process-tree job isolation is unsupported on this platform")

// Supported 报告当前平台是否具备进程树隔离能力。
func Supported() bool { return false }

// Job 在非 Windows 且非 Unix 平台为显式不支持的占位实现。
type Job struct{}

func NewKillOnCloseJob() (*Job, error) { return &Job{}, nil }
func (j *Job) Prepare(_ *exec.Cmd)     {}
func (j *Job) Assign(_ *exec.Cmd) error {
	return ErrUnsupported
}
func (j *Job) Terminate() error { return nil }
func (j *Job) Close() error     { return nil }
