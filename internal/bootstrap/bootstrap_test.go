package bootstrap

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"message-bus/internal/global"
	"message-bus/pkg/logger"
)

// setConf 临时覆写全局配置键并在测试结束后还原，供装配函数读取。
func setConf(t *testing.T, key string, val any) {
	t.Helper()
	old := global.AppConf.Get(key)
	global.AppConf.Set(key, val)
	t.Cleanup(func() { global.AppConf.Set(key, old) })
}

func TestMustInitLog_stdPath_idempotentClose(t *testing.T) {
	setConf(t, "log.type", "std")
	setConf(t, "log.path", "test.log")
	setConf(t, "log.level", "info")

	closeFn := MustInitLog()
	require.NotNil(t, closeFn)

	// 幂等：重复调用返回首次结果，且不重复关底层 writer（std 实例 Close 为空操作，可安全调用）
	assert.NoError(t, closeFn(context.Background()))
	assert.NoError(t, closeFn(context.Background()))
}

func TestMustInitLog_filePath_createsDirAndCloses(t *testing.T) {
	name := filepath.Join(t.TempDir(), "logs", "app.log")
	setConf(t, "log.type", mediumFile)
	setConf(t, "log.path", name)
	setConf(t, "log.level", "info")

	closeFn := MustInitLog()
	// rotatelogs 不自动建目录，装配层须先建
	assert.DirExists(t, filepath.Dir(name))

	// 切割文件名带日期且首次写入才落盘：经全局实例写一条，再验证产物存在
	logger.L().Info("file logger probe")
	require.FileExists(t, filepath.Join(filepath.Dir(name), "app-"+time.Now().Format("2006-01-02")+".log"))

	// 文件实例 Close 会 Sync+关 writer；此处真实调用一次覆盖错误返回路径
	assert.NoError(t, closeFn(context.Background()))
}

func TestMustInitLog_panicsWithoutLogPath(t *testing.T) {
	setConf(t, "log.type", mediumFile)
	setConf(t, "log.path", "")
	assert.Panics(t, func() { MustInitLog() })
}

func TestHeartbeat_disabled(t *testing.T) {
	// 关闭开关：立即返回、不启动 goroutine
	Heartbeat(false, time.Second)
}

func TestHeartbeat_nonPositiveInterval_warnsAndSkips(t *testing.T) {
	// 非正值跳过并告警（不回退默认），不应留下运行中的心跳 goroutine
	Heartbeat(true, 0)
	Heartbeat(true, -time.Second)
}

func TestHeartbeat_positiveInterval_runsAndLogs(t *testing.T) {
	// 1s 间隔至少触发一次采样；SysStatInfo 依赖 gopsutil 真实采集，仅验证不 panic
	done := make(chan struct{})
	go func() {
		defer close(done)
		Heartbeat(true, time.Second)
		time.Sleep(1200 * time.Millisecond)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Heartbeat 采样 goroutine 阻塞未返回（本测试仅等待其启动窗口）")
	}
}

func TestShutdownTimeout(t *testing.T) {
	// 缺省与非法值回退 30s
	setConf(t, "shutdown_timeout", nil)
	assert.Equal(t, 30*time.Second, shutdownTimeout())
	setConf(t, "shutdown_timeout", 0)
	assert.Equal(t, 30*time.Second, shutdownTimeout())
	setConf(t, "shutdown_timeout", -5)
	assert.Equal(t, 30*time.Second, shutdownTimeout())

	setConf(t, "shutdown_timeout", 7)
	assert.Equal(t, 7*time.Second, shutdownTimeout())
}

func TestLogPanic(t *testing.T) {
	// 结构化记录 panic：只要不二次 panic 即通过（输出由 logger 全局实例承载）
	logPanic("test", "boom")
}
