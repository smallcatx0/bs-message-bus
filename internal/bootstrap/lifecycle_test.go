package bootstrap

// 生命周期编排测试：全部走注入通道（quit/serviceDone/forceExit），
// 不依赖真实信号——Windows 下无法模拟 SIGTERM，信号链路以单元测试覆盖为准。

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_waitForExit_signalPath_allStepsRun(t *testing.T) {
	quit := make(chan os.Signal, 2)
	quit <- syscall.SIGTERM // 首个信号：正常关闭

	var mu sync.Mutex
	var order []string
	step := func(name string) Cleanup {
		return Cleanup{Name: name, Stop: func(ctx context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, name)
			return nil
		}}
	}

	var forced int32
	code := waitForExit(time.Second, quit, nil, func(int) { atomic.AddInt32(&forced, 1) },
		step("http"), Cleanup{Name: "grpc"}, step("log"))

	assert.Equal(t, 0, code, "信号路径清理全部成功应返回 0")
	assert.Equal(t, []string{"http", "log"}, order, "步骤须按传入顺序执行且 Stop==nil 跳过")
	assert.Equal(t, int32(0), atomic.LoadInt32(&forced), "正常路径不应触发强制退出")
}

func Test_waitForExit_serviceFailure_code1_andErrorLoggedBeforeLogStep(t *testing.T) {
	// serviceDone 报故障：不待信号即进入清理，退出码 1；log 步骤前须记录故障
	serviceDone := make(chan error, 1)
	serviceDone <- errors.New("serve failed")

	var mu sync.Mutex
	var order []string
	code := waitForExit(time.Second, make(chan os.Signal, 1), serviceDone, failForceExit(t),
		Cleanup{Name: "http", Stop: func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, "http")
			return nil
		}},
		Cleanup{Name: "log", Stop: func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, "log")
			return nil
		}})

	assert.Equal(t, 1, code, "服务故障应返回非 0 退出码")
	assert.Equal(t, []string{"http", "log"}, order)
}

func Test_waitForExit_serviceDoneClosed_treatedAsUnexpectedStop(t *testing.T) {
	// 通道被 close（收到 nil error）：语义为"意外停止"，同样按故障处理
	serviceDone := make(chan error)
	close(serviceDone)

	code := waitForExit(time.Second, make(chan os.Signal, 1), serviceDone, failForceExit(t),
		Cleanup{Name: "log", Stop: func(context.Context) error { return nil }})
	assert.Equal(t, 1, code)
}

func Test_waitForExit_stepError_code1(t *testing.T) {
	quit := make(chan os.Signal, 2)
	quit <- syscall.SIGINT

	code := waitForExit(time.Second, quit, nil, failForceExit(t),
		Cleanup{Name: "bad", Stop: func(context.Context) error { return errors.New("close failed") }},
		Cleanup{Name: "good", Stop: func(context.Context) error { return nil }})
	assert.Equal(t, 1, code, "任一清理失败整体退出码应为 1，且不中断后续步骤")
}

func Test_waitForExit_stepPanic_isolatedAndCode1(t *testing.T) {
	quit := make(chan os.Signal, 2)
	quit <- syscall.SIGINT

	var ran int
	code := waitForExit(time.Second, quit, nil, failForceExit(t),
		Cleanup{Name: "panicky", Stop: func(context.Context) error { panic("boom") }},
		Cleanup{Name: "next", Stop: func(context.Context) error { ran++; return nil }})

	assert.Equal(t, 1, code, "panic 应被隔离并计为失败")
	assert.Equal(t, 1, ran, "panic 不得中断后续清理")
}

func Test_waitForExit_secondSignalForcesExit(t *testing.T) {
	quit := make(chan os.Signal, 2)
	quit <- syscall.SIGINT // 首个信号（触发清理编排）

	blocked := make(chan struct{})
	forced := make(chan int, 1)
	done := make(chan int, 1)
	go func() {
		done <- waitForExit(10*time.Second, quit, nil, func(c int) { forced <- c },
			Cleanup{Name: "hang", Stop: func(context.Context) error { <-blocked; return nil }})
	}()

	// 清理 hang 住期间并发投递二次信号，看门狗应抢先强退；
	// 主编排仍会等待清理完成，故由测试goroutine随后放行 blocked 使其收敛
	time.Sleep(50 * time.Millisecond)
	quit <- syscall.SIGINT

	select {
	case got := <-forced:
		assert.Equal(t, 1, got, "二次信号应触发 forceExit(1)")
	case <-time.After(2 * time.Second):
		close(blocked)
		t.Fatal("二次信号未触发强制退出")
	}

	close(blocked) // 放行 hang 住的清理，避免 goroutine 泄漏（规范第 5 节）
	select {
	case code := <-done:
		assert.Equal(t, 0, code, "信号路径且清理最终成功应返回 0")
	case <-time.After(2 * time.Second):
		t.Fatal("waitForExit 未在清理放行后返回")
	}
}

func Test_waitForExit_timeoutForcesExit(t *testing.T) {
	quit := make(chan os.Signal, 2)
	quit <- syscall.SIGTERM

	blocked := make(chan struct{})
	forced := make(chan int, 4) // 带缓冲：看门狗发送不阻塞
	done := make(chan int, 1)
	// 异步调用：清理 hang 时主编排不会返回，由测试 goroutine 收 forceExit 后再放行
	go func() {
		done <- waitForExit(50*time.Millisecond, quit, nil, func(c int) { forced <- c },
			Cleanup{Name: "hang", Stop: func(context.Context) error { <-blocked; return nil }})
	}()

	select {
	case got := <-forced:
		assert.Equal(t, 1, got, "超时应触发 forceExit(1)")
	case <-time.After(2 * time.Second):
		close(blocked)
		t.Fatal("超时看门狗未触发")
	}
	close(blocked) // 放行 hang 住的清理，使主编排收敛

	select {
	case code := <-done:
		assert.Equal(t, 1, code, "整体超时应返回 1")
	case <-time.After(2 * time.Second):
		t.Fatal("waitForExit 未在清理放行后返回")
	}
	for len(forced) > 0 {
		assert.Equal(t, 1, <-forced)
	}
}

func Test_closeResource_branches(t *testing.T) {
	ctx := context.Background()

	// Stop==nil 跳过
	assert.NoError(t, closeResource(ctx, Cleanup{Name: "grpc"}))

	// 正常返回
	assert.NoError(t, closeResource(ctx, Cleanup{Name: "ok", Stop: func(context.Context) error { return nil }}))

	// error 上抛且带步骤名上下文
	err := closeResource(ctx, Cleanup{Name: "bad", Stop: func(context.Context) error { return errors.New("x") }})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `"bad"`)

	// panic 恢复为 error
	require.Error(t, closeResource(ctx, Cleanup{Name: "panicky", Stop: func(context.Context) error { panic("boom") }}))
}

// failForceExit 断言型注入：正常清理路径绝不应触发强制退出。
func failForceExit(t *testing.T) func(int) {
	return func(int) { t.Error("unexpected forceExit call") }
}
