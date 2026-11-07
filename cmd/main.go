// Command message-bus 消息总线服务入口。
//
// 本包只做依赖装配与启动（规范第 9 节：cmd/ 不写业务实现），
// 负责 zap 日志初始化、SIGINT/SIGTERM 优雅关闭编排与 panic 保护的服务启动。
package main

import (
	"os"
	"time"

	"message-bus/internal/bootstrap"
	"message-bus/internal/global"
)

func main() {
	// 解析启动参数
	global.InitFlag()
	if !global.Flag() {
		return
	}
	// 初始化配置
	global.MustInitAppConf(global.Param.C)

	// 初始化全局日志（幂等清理函数作为 WaitingExit 的最后一步执行，
	// 因 os.Exit 会绕过 defer，不能用 defer 关闭）
	logClose := bootstrap.MustInitLog()

	// 心跳状态检测（开关与间隔在 cmd 层读配置，bootstrap 保持显式参数）
	bootstrap.Heartbeat(global.AppConf.GetBool("metrics"),
		time.Duration(global.AppConf.GetInt("metrics_dt"))*time.Second)

	// 等待退出：信号或服务故障触发，按序执行命名清理步骤（log 最后），
	// 带 panic 隔离、错误上报与超时兜底，再按退出码结束；
	// serviceDone 传 nil：尚无常驻服务，M1 生产链路接入后改为传服务 Done() 通道
	os.Exit(bootstrap.WaitingExit(nil, bootstrap.Cleanup{Name: "log", Stop: logClose}))
}
