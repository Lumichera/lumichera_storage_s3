package storage

import (
	"bufio"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"io"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"time"
)

// MD5ByPath 计算本地文件内容的 MD5，用于 ETag 与完整性校验。
//
// 读取以 io.Reader 方式流式进行，避免大文件一次性载入内存。
func MD5ByPath(filePath string) (string, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer f.Close()

	hash := md5.New()
	if _, err := io.Copy(hash, bufio.NewReader(f)); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// MD5ByReader 计算 Reader 内容的 MD5，不关闭传入的 Reader。
func MD5ByReader(r io.Reader) (string, error) {
	if r == nil {
		return "", errors.New("storage: md5 source is nil")
	}
	hash := md5.New()
	if _, err := io.Copy(hash, r); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// TempPath 生成 rootDir 之下一个唯一的临时路径。
//
// 用于两个场景：
//   - 远端驱动的 Materialize：把对象下载到本地临时文件；
//   - 上传落盘：先写临时文件，校验完整后再改名到目标 key（避免半成品被识别为已完成）。
//
// rootDir 为空时回退到 TempDir()，这样驱动的 Materialize 可以直接透传
// 调用方给的目录参数（可能为空），无需各自重复兜底逻辑。
//
// 文件名以 "." 开头，使其在按文件名前缀枚举分块时天然被排除。
func TempPath(rootDir string, purpose string) (string, error) {
	if rootDir == "" {
		rootDir = TempDir()
	}
	if err := os.MkdirAll(rootDir, 0750); err != nil {
		return "", err
	}

	name := tempName(purpose)
	target := filepath.Join(rootDir, name)
	if _, err := os.Stat(target); err != nil {
		if os.IsNotExist(err) {
			return target, nil
		}
		return "", err
	}

	// 极小概率撞名，换一个带随机数的名字再试一次。
	return filepath.Join(rootDir, tempName(purpose)), nil
}

func tempName(purpose string) string {
	if purpose == "" {
		purpose = "tmp"
	}
	purpose = path.Base(Normalize(purpose))
	if purpose == "." || purpose == "/" || purpose == "" {
		purpose = "tmp"
	}
	return "." + purpose + "-" + time.Now().Format("20060102150405") + "-" + randomSuffix()
}

const suffixAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789"

func randomSuffix() string {
	buf := make([]byte, 6)
	for i := range buf {
		buf[i] = suffixAlphabet[rand.Intn(len(suffixAlphabet))]
	}
	return string(buf)
}
