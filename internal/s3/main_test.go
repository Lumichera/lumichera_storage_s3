package s3

import (
	"os"
	"testing"
)

// TestMain 在测试结束后清理配置包 init 生成的 app.toml。
//
// 背景：config 包在 init() 里会确保存在 RSA 密钥，缺失时直接生成并落盘，
// 路径相对于进程工作目录，而测试进程的工作目录就是本包目录。
// 本包的测试需要读取 config.StorageConfig 来验证「配置层 → 注册表」的接缝，
// 因此运行测试会连带产生该文件。这里显式删除，避免把生成物带进仓库。
func TestMain(m *testing.M) {
	code := m.Run()

	_ = os.Remove("app.toml")
	os.Exit(code)
}
