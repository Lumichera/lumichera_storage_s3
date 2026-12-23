//go:build windows

package proc

import (
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"syscall"
	"unsafe"
)

var (
	modKernel32              = syscall.NewLazyDLL("kernel32.dll")
	procCreateJobObjectW     = modKernel32.NewProc("CreateJobObjectW")
	procSetInfoJobObject     = modKernel32.NewProc("SetInformationJobObject")
	procAssignProcessToJob   = modKernel32.NewProc("AssignProcessToJobObject")
	procTerminateJobObject   = modKernel32.NewProc("TerminateJobObject")
	procOpenProcess          = modKernel32.NewProc("OpenProcess")
	procCreateToolhelp32Snap = modKernel32.NewProc("CreateToolhelp32Snapshot")
	procThread32First        = modKernel32.NewProc("Thread32First")
	procThread32Next         = modKernel32.NewProc("Thread32Next")
	procOpenThread           = modKernel32.NewProc("OpenThread")
	procResumeThread         = modKernel32.NewProc("ResumeThread")
)

const (
	jobObjectExtendedLimitInformation = 9
	jobObjectLimitKillOnJobClose      = 0x00002000
	processSetQuota                   = 0x0100
	processTerminate                  = 0x0001
	createSuspended                   = 0x00000004
	th32csSnapThread                  = 0x00000004
	threadSuspendResume               = 0x0002
	invalidResumeThreadCount          = uint32(0xffffffff)
)

// isResumeThreadFailed 按 Win32 DWORD 宽度判断 ResumeThread 是否失败（失败值为 (DWORD)-1 = 0xffffffff）。
// 在 64 位 Windows 上 LazyProc.Call 返回 0x00000000ffffffff，必须转为 uint32 比较而不能用 ^uintptr(0)。
func isResumeThreadFailed(ret uintptr) bool {
	return uint32(ret) == invalidResumeThreadCount
}

// resumeProcessThreadsFn 允许单元测试注入线程唤醒失败分支。
var resumeProcessThreadsFn = resumeProcessThreads

type jobObjectBasicLimitInformation struct {
	PerProcessUserTimeLimit int64
	PerJobUserTimeLimit     int64
	LimitFlags              uint32
	MinimumWorkingSetSize   uintptr
	MaximumWorkingSetSize   uintptr
	ActiveProcessLimit      uint32
	Affinity                uintptr
	PriorityClass           uint32
	SchedulingClass         uint32
}

type ioCounters struct {
	ReadOperationCount  uint64
	WriteOperationCount uint64
	OtherOperationCount uint64
	ReadTransferCount   uint64
	WriteTransferCount  uint64
	OtherTransferCount  uint64
}

type jobObjectExtendedLimitInfo struct {
	BasicLimitInformation jobObjectBasicLimitInformation
	IoInfo                ioCounters
	ProcessMemoryLimit    uintptr
	JobMemoryLimit        uintptr
	PeakProcessMemoryUsed uintptr
	PeakJobMemoryUsed     uintptr
}

type threadEntry32 struct {
	dwSize             uint32
	cntUsage           uint32
	th32ThreadID       uint32
	th32OwnerProcessID uint32
	tpBasePri          int32
	tpDeltaPri         int32
	dwFlags            uint32
}

// Supported 报告当前平台是否具备进程树隔离与整树回收能力。
func Supported() bool { return true }

// Job 封装 Windows Job Object，启用 JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE。
// 配合 Prepare(CREATE_SUSPENDED) + Assign(AssignProcessToJobObject + ResumeThread)，
// 确保子进程在执行首条用户指令前已受 Job 管控，避免早期派生子进程逃逸。
type Job struct {
	mu        sync.Mutex
	handle    syscall.Handle
	suspended bool
}

// NewKillOnCloseJob 创建一个关闭即杀子进程树的 Job Object。
func NewKillOnCloseJob() (*Job, error) {
	h, _, err := procCreateJobObjectW.Call(0, 0)
	if h == 0 {
		return nil, fmt.Errorf("CreateJobObjectW: %w", err)
	}
	var info jobObjectExtendedLimitInfo
	info.BasicLimitInformation.LimitFlags = jobObjectLimitKillOnJobClose
	r1, _, setErr := procSetInfoJobObject.Call(
		h,
		uintptr(jobObjectExtendedLimitInformation),
		uintptr(unsafe.Pointer(&info)),
		unsafe.Sizeof(info),
	)
	if r1 == 0 {
		_ = syscall.CloseHandle(syscall.Handle(h))
		return nil, fmt.Errorf("SetInformationJobObject: %w", setErr)
	}
	return &Job{handle: syscall.Handle(h)}, nil
}

// Prepare 在 cmd.Start() 之前配置 CREATE_SUSPENDED（保留既有的 HideWindow 等标志），
// 使子进程在被 Assign 纳入 Job Object 前处于挂起态，无法提前派生逃逸子进程。
func (j *Job) Prepare(cmd *exec.Cmd) {
	if j == nil || cmd == nil {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= createSuspended
	j.mu.Lock()
	j.suspended = true
	j.mu.Unlock()
}

// Assign 将已启动的 cmd 进程加入 Job Object；若此前通过 Prepare 挂起启动，则在入组成功后恢复其主线程。
func (j *Job) Assign(cmd *exec.Cmd) error {
	if j == nil {
		return errors.New("job is nil")
	}
	if cmd == nil || cmd.Process == nil {
		return errors.New("process is not started")
	}
	j.mu.Lock()
	h := j.handle
	suspended := j.suspended
	j.mu.Unlock()
	if h == 0 {
		return errors.New("job handle already closed")
	}

	pid := uint32(cmd.Process.Pid)
	ph, _, err := procOpenProcess.Call(
		uintptr(processSetQuota|processTerminate),
		0,
		uintptr(pid),
	)
	if ph == 0 {
		return fmt.Errorf("OpenProcess(%d): %w", pid, err)
	}
	defer syscall.CloseHandle(syscall.Handle(ph))

	r1, _, assignErr := procAssignProcessToJob.Call(uintptr(h), ph)
	if r1 == 0 {
		return fmt.Errorf("AssignProcessToJobObject(%d): %w", pid, assignErr)
	}

	if suspended {
		if err := resumeProcessThreadsFn(pid); err != nil {
			_ = j.Terminate()
			return fmt.Errorf("resume process %d after job assign: %w", pid, err)
		}
		j.mu.Lock()
		j.suspended = false
		j.mu.Unlock()
	}
	return nil
}

func resumeProcessThreads(pid uint32) error {
	snap, _, err := procCreateToolhelp32Snap.Call(uintptr(th32csSnapThread), 0)
	if snap == uintptr(syscall.InvalidHandle) || snap == 0 {
		return fmt.Errorf("CreateToolhelp32Snapshot: %w", err)
	}
	defer syscall.CloseHandle(syscall.Handle(snap))

	var entry threadEntry32
	entry.dwSize = uint32(unsafe.Sizeof(entry))
	r1, _, firstErr := procThread32First.Call(snap, uintptr(unsafe.Pointer(&entry)))
	if r1 == 0 {
		return fmt.Errorf("Thread32First: %w", firstErr)
	}

	resumed := 0
	for {
		if entry.th32OwnerProcessID == pid {
			th, _, openErr := procOpenThread.Call(uintptr(threadSuspendResume), 0, uintptr(entry.th32ThreadID))
			if th == 0 {
				return fmt.Errorf("OpenThread(%d): %w", entry.th32ThreadID, openErr)
			}
			prev, _, resErr := procResumeThread.Call(th)
			_ = syscall.CloseHandle(syscall.Handle(th))
			if isResumeThreadFailed(prev) {
				return fmt.Errorf("ResumeThread(%d): %w", entry.th32ThreadID, resErr)
			}
			resumed++
		}
		entry.dwSize = uint32(unsafe.Sizeof(entry))
		next, _, _ := procThread32Next.Call(snap, uintptr(unsafe.Pointer(&entry)))
		if next == 0 {
			break
		}
	}
	if resumed == 0 {
		return fmt.Errorf("no threads found for pid %d", pid)
	}
	return nil
}

// Terminate 终止 Job 内所有进程（包括孙子进程）并关闭句柄（幂等且并发安全）。
func (j *Job) Terminate() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.handle == 0 {
		return nil
	}
	r1, _, termErr := procTerminateJobObject.Call(uintptr(j.handle), 1)
	closeErr := j.closeLocked()
	if r1 == 0 {
		return errors.Join(termErr, closeErr)
	}
	return closeErr
}

// Close 关闭 Job 句柄（启用 KILL_ON_JOB_CLOSE 时关闭句柄也会终止作业内全部残留后代进程，幂等且并发安全）。
func (j *Job) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.closeLocked()
}

func (j *Job) closeLocked() error {
	if j.handle != 0 {
		if err := syscall.CloseHandle(j.handle); err != nil {
			return err
		}
		j.handle = 0
	}
	return nil
}
