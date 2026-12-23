package plugintransport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	commonv1 "lumichera_storage_s3/internal/sdk/proto/plugin/common/v1"
)

// ProcessJob 是进程树隔离器的抽象，由 utils/proc 的 Job 实现。
// Prepare 必须在 cmd.Start 之前调用，Assign 必须在 Start 之后立即调用以恢复挂起进程。
type ProcessJob interface {
	Prepare(cmd *exec.Cmd)
	Assign(cmd *exec.Cmd) error
	Terminate() error
	Close() error
}

// ProcessStartOptions 配置带启动帧的托管插件进程启动。
type ProcessStartOptions struct {
	Command string
	Args    []string
	Dir     string
	Env     []string
	Job     ProcessJob
	// Ctx 在取消时中止首帧写入并回收进程树；nil 表示仅受 WriteTimeout 限制。
	Ctx context.Context
	// Bootstrap 为首个启动帧（通常为 INIT）。进程启动后经匿名管道单向下发。
	Bootstrap *commonv1.BootstrapEnvelope
	// WriteTimeout 是首帧写入期限，缺省 10 秒。
	WriteTimeout time.Duration
	Stdout       io.Writer
	Stderr       io.Writer
	// PrepareCommand 由应用层注入平台相关设置（如隐藏窗口）。
	PrepareCommand func(*exec.Cmd)
}

// ManagedProcess 是纳入 Job 的托管插件进程会话。
// stdin 仅供宿主单向下发启动与轮换指令，stdout/stderr 仅作日志。
type ManagedProcess struct {
	Cmd    *exec.Cmd
	Job    ProcessJob
	writer *BootstrapWriter
	stdin  *os.File

	waitOnce sync.Once
	waitErr  error
	waitDone chan struct{}
	doneOnce sync.Once
}

// StartWithBootstrap 挂起启动子进程、纳入进程树 Job、恢复运行，并限时写入首帧。
// 任一阶段失败都会回收进程树并返回错误，禁止在残帧后继续写入。
func StartWithBootstrap(opts ProcessStartOptions) (*ManagedProcess, error) {
	if opts.Command == "" {
		return nil, errors.New("plugintransport: command is required")
	}
	if opts.Job == nil {
		return nil, errors.New("plugintransport: process job is required")
	}
	if opts.Bootstrap == nil {
		return nil, ErrInvalidEnvelope
	}
	if err := validateEnvelope(opts.Bootstrap); err != nil {
		return nil, err
	}
	timeout := opts.WriteTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	readEnd, writeEnd, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("plugintransport: create bootstrap pipe: %w", err)
	}

	cmd := exec.Command(opts.Command, opts.Args...)
	cmd.Dir = opts.Dir
	if opts.Env != nil {
		cmd.Env = opts.Env
	}
	cmd.Stdin = readEnd
	if opts.Stdout != nil {
		cmd.Stdout = opts.Stdout
	}
	if opts.Stderr != nil {
		cmd.Stderr = opts.Stderr
	}
	if opts.PrepareCommand != nil {
		opts.PrepareCommand(cmd)
	}
	opts.Job.Prepare(cmd)

	abort := func(cause error) (*ManagedProcess, error) {
		_ = writeEnd.Close()
		_ = readEnd.Close()
		_ = opts.Job.Terminate()
		_ = opts.Job.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			// 回收进程句柄，避免启动失败路径泄漏。
			_ = cmd.Wait()
		}
		return nil, cause
	}

	if err := cmd.Start(); err != nil {
		_ = readEnd.Close()
		_ = writeEnd.Close()
		_ = opts.Job.Close()
		return nil, fmt.Errorf("plugintransport: start plugin process: %w", err)
	}
	// 读端仅目标子进程继承；父进程在 Start 后立即关闭本地读端。
	_ = readEnd.Close()

	if err := opts.Job.Assign(cmd); err != nil {
		return abort(fmt.Errorf("plugintransport: attach process to job: %w", err))
	}

	writer := NewBootstrapWriter(writeEnd)
	writeCtx, cancel := context.WithTimeout(context.Background(), timeout)
	if opts.Ctx != nil {
		// 外层取消（父上下文）优先中止首帧写入。
		stop := context.AfterFunc(opts.Ctx, cancel)
		defer stop()
	}
	sendErr := writer.SendCtx(writeCtx, opts.Bootstrap)
	cancel()
	if sendErr != nil {
		return abort(fmt.Errorf("plugintransport: deliver bootstrap frame: %w", sendErr))
	}

	return &ManagedProcess{
		Cmd:      cmd,
		Job:      opts.Job,
		writer:   writer,
		stdin:    writeEnd,
		waitDone: make(chan struct{}),
	}, nil
}

// SendBootstrap 经同一管道串行下发后续帧（轮换、信任更新）。
func (p *ManagedProcess) SendBootstrap(ctx context.Context, env *commonv1.BootstrapEnvelope) error {
	if p == nil || p.writer == nil {
		return ErrWriterClosed
	}
	if ctx == nil {
		return p.writer.Send(env)
	}
	return p.writer.SendCtx(ctx, env)
}

// CloseStdin 关闭启动管道，拒绝后续写入。
func (p *ManagedProcess) CloseStdin() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}

// Wait 等待进程退出（幂等，可多次调用）。
func (p *ManagedProcess) Wait() error {
	if p == nil || p.Cmd == nil {
		return nil
	}
	p.waitOnce.Do(func() {
		p.waitErr = p.Cmd.Wait()
		close(p.waitDone)
	})
	<-p.waitDone
	return p.waitErr
}

// Done 返回进程退出信号（只启动一个等待协程，可被反复调用）。
func (p *ManagedProcess) Done() <-chan struct{} {
	if p == nil || p.Cmd == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	p.doneOnce.Do(func() { go func() { _ = p.Wait() }() })
	return p.waitDone
}

// PID 返回子进程 ID（未启动时为 0）。
func (p *ManagedProcess) PID() int {
	if p == nil || p.Cmd == nil || p.Cmd.Process == nil {
		return 0
	}
	return p.Cmd.Process.Pid
}

// WaitTimeout 在给定期限内等待进程退出，超时返回错误（进程仍由 Job 回收）。
func (p *ManagedProcess) WaitTimeout(d time.Duration) error {
	if p == nil || p.Cmd == nil {
		return nil
	}
	done := make(chan error, 1)
	go func() { done <- p.Wait() }()
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return fmt.Errorf("plugintransport: wait process exit timed out after %s", d)
	}
}

// Terminate 回收进程树并关闭管道。
func (p *ManagedProcess) Terminate() error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.writer != nil {
		errs = append(errs, p.writer.Close())
	}
	if p.Job != nil {
		errs = append(errs, p.Job.Terminate())
		errs = append(errs, p.Job.Close())
	}
	return errors.Join(errs...)
}
