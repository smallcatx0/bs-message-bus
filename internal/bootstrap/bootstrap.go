// Package bootstrap 负责进程级资源装配与生命周期编排：
// 全局日志装载、心跳采样、退出信号/服务故障等待与命名清理步骤（见 lifecycle.go）。
package bootstrap

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"

	"message-bus/internal/global"
	"message-bus/pkg/logger"
)

// 日志写入介质的配置取值（配置语义属于装配层，不放入 pkg/logger）
const mediumFile = "file"

// MustInitLog 唯一装载全局日志；返回可报告错误的幂等清理函数（吸收自 tank 脚手架）。
//
// 决策：清理签名统一 func(context.Context) error（见 lifecycle.go Cleanup），
// sync.Once 保证幂等——重复调用不重复关 writer，错误只报告首次结果；
// ctx 当前未使用（Holder.Close 为同步操作），保留形参以契合统一签名。
func MustInitLog() func(context.Context) error {
	conf := global.AppConf
	var err error

	// 从配置文件中获取日志参数
	filename := conf.GetString("log.path")
	if filename == "" {
		panic("log.path 未配置")
	}
	level := conf.GetString("log.level")
	logType := conf.GetString("log.type")

	var h *logger.Holder
	if logType == mediumFile {
		// rotatelogs 不会自动建目录，先确保日志目录存在（否则首次启动 panic）
		if dir := filepath.Dir(filename); dir != "" && dir != "." {
			if err = os.MkdirAll(dir, 0o755); err != nil {
				panic(err)
			}
		}
		h, err = logger.NewFileLogger(filename, level)
	} else {
		h, err = logger.NewStdLogger(level)
	}
	if err != nil {
		panic(err)
	}
	// 装载全局实例并登记等级句柄（并发安全由 zap.ReplaceGlobals 保证）
	logger.SetGlobal(h)

	// 幂等关闭：Once 包裹 Close 结果，供 WaitingExit 清理步骤安全重复引用
	var once sync.Once
	var closeErr error
	return func(context.Context) error {
		once.Do(func() { closeErr = h.Close() })
		return closeErr
	}
}

// Heartbeat 按开关启动进程级状态采样，不提供关闭句柄，不影响服务退出码：
// 心跳随进程退出结束，退出窗口内丢日志可接受（吸收自 tank 脚手架的显式参数风格）。
func Heartbeat(enabled bool, interval time.Duration) {
	if !enabled {
		return
	}
	// 非正值不回退默认而是跳过并告警：配置写了 0/负值说明意图不明，静默兜底会掩盖配置错误
	if interval <= 0 {
		logger.L().Warn("心跳间隔非正值，已跳过", zap.Duration("interval", interval))
		return
	}
	go func() {
		// 规范第 5 节：每个 goroutine 必须 recover；心跳 panic 不拖垮进程
		defer func() {
			if r := recover(); r != nil {
				logPanic("heartbeat", r)
			}
		}()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range ticker.C {
			logger.SysStatInfo(logger.L())
		}
	}()
}
