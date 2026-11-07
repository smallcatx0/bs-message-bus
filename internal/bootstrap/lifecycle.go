package bootstrap

// 生命周期编排：退出信号/服务故障等待、命名清理步骤与强制退出看门狗。
// 设计吸收自脚手架工程（tank/internal/bootstrap），结合本工程可注入单测约定。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"message-bus/internal/global"
	"message-bus/pkg/logger"
)

// Cleanup 是一个具名关闭步骤；调用方按期望执行顺序传入，日志步骤必须最后。
//
// 决策（吸收 tank 脚手架）：清理函数签名统一为 func(ctx context.Context) error——
// ctx 携带整体关闭期限（超期即放弃等待）、error 上报清理失败，
// 取代旧版无参无返回的 func()，避免清理错误被静默吞掉、也无法定位是哪个组件失败。
type Cleanup struct {
	Name string
	Stop func(context.Context) error
}

// logCleanupName 日志步骤约定名：该步骤失败不再写日志（日志链路已不可靠），
// 且运行故障须在它执行前记录。
const logCleanupName = "log"

// shutdownSignals 需要触发优雅关闭的信号集合（跨平台编译安全：
// Windows 下 SIGHUP/SIGQUIT 有定义但不投递，仅作预留不构成错误）。
var shutdownSignals = []os.Signal{
	syscall.SIGHUP,
	os.Interrupt,
	syscall.SIGTERM,
	syscall.SIGQUIT,
}

// WaitingExit 在启动成功后调用：等待终止信号或服务故障，按顺序执行清理步骤，
// 返回进程退出码（由调用方交给 os.Exit）：
//   - 清理全部成功且无服务故障 → 0
//   - 任一清理失败/panic、整体超时或服务异常退出 → 1
//   - 清理期间收到二次信号 → 看门狗直接 forceExit(1)
//
// serviceDone 为运行中服务的 Done() 通道（可为 nil，nil 分支不参与等待）；
// 后续 M1 生产链路接入时，传入 broker/gateway 等服务退出通道即可复用本编排。
func WaitingExit(serviceDone <-chan error, steps ...Cleanup) int {
	quit := make(chan os.Signal, 2)
	signal.Notify(quit, shutdownSignals...)
	defer signal.Stop(quit)
	return waitForExit(shutdownTimeout(), quit, serviceDone, os.Exit, steps...)
}

// waitForExit 可测核心：从 quit 收取首个信号或等待 serviceDone 故障后编排清理与强制退出。
// quit/serviceDone/forceExit 均注入以便单测不碰真实信号与进程终止
// （Windows 下无法模拟 SIGTERM，信号链路只能走单元测试覆盖）。
func waitForExit(timeout time.Duration, quit <-chan os.Signal, serviceDone <-chan error,
	forceExit func(int), steps ...Cleanup) int {
	// 步骤1：同时等待终止信号与服务故障，二者都进入清理编排，仅退出码不同
	var failure error
	select {
	case sig := <-quit:
		// 记录触发信号，将优雅/快杀的语义判读交给运维，不硬编码文案
		logger.L().Info("收到终止信号", zap.String("signal", sig.String()))
	case failure = <-serviceDone:
		if failure == nil {
			failure = errors.New("服务意外停止")
		}
		logger.L().Error("服务运行失败，进入退出编排", zap.Error(failure))
	}

	// 步骤2：独立看门狗——二次信号或整体超期立即强退，不等 hang 住的清理；
	// finished/done 配对保证清理正常完成后看门狗退出，无 goroutine 泄漏（规范第 5 节）
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	finished, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				logPanic("shutdown watcher", r)
			}
		}()
		select {
		case s := <-quit:
			logger.L().Error("收到二次终止信号，强制退出", zap.String("signal", s.String()))
			_ = logger.L().Sync()
			forceExit(1)
		case <-ctx.Done():
			logger.L().Error("关闭超出期限，强制退出", zap.Duration("timeout", timeout))
			_ = logger.L().Sync()
			forceExit(1)
		case <-finished:
		}
	}()
	defer func() { close(finished); <-done }()

	// 步骤3：逐项执行清理；panic 与 error 都隔离并汇总到退出码
	code := 0
	if failure != nil {
		code = 1
	}
	for _, step := range steps {
		// 运行故障须在日志步骤关闭前记录，否则 Error 落不了盘
		if step.Name == logCleanupName && failure != nil {
			logger.L().Error("服务运行失败", zap.Error(failure))
		}
		if err := closeResource(ctx, step); err != nil {
			code = 1
		}
	}
	if ctx.Err() != nil {
		code = 1
	}

	// 步骤4：os.Exit 会绕过 main 的 defer 链，退出前显式 Sync 落盘
	_ = logger.L().Sync()
	return code
}

// closeResource 执行单个清理步骤：nil 步骤跳过；panic 恢复为 error；
// 失败记录结构化日志（log 步骤除外——其自身链路已不可靠），错误上抛不吞掉。
// ctx 为整体关闭期限，由编排层下传，各步骤自行派生局部超时。
func closeResource(ctx context.Context, step Cleanup) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("bootstrap: 清理步骤 %q panic: %v", step.Name, r)
			if step.Name != logCleanupName {
				logPanic(step.Name, r)
			}
		}
	}()
	if step.Stop == nil {
		return nil
	}
	if err = step.Stop(ctx); err != nil {
		if step.Name != logCleanupName {
			logger.L().Error("清理步骤失败", zap.String("component", step.Name), zap.Error(err))
		}
		return fmt.Errorf("bootstrap: 清理步骤 %q 失败: %w", step.Name, err)
	}
	return nil
}

// logPanic 以结构化字段记录组件 panic（做什么：崩溃留痕；为什么：
// 替代旧版字符串拼接，便于日志平台按 component 检索）。
func logPanic(component string, r any) {
	logger.L().Error("组件 panic",
		zap.String("component", component),
		zap.Any("panic", r),
		zap.Stack("stack"))
}

// shutdownTimeout 优雅关闭总时限，读配置 shutdown_timeout，缺省 30s；
// 非正值回退缺省（规范第 8 节：等待必须有显式期限）。
func shutdownTimeout() time.Duration {
	sec := global.AppConf.GetInt("shutdown_timeout")
	if sec <= 0 {
		sec = 30
	}
	return time.Duration(sec) * time.Second
}
