#!/usr/bin/env bash
# 重新生成 pkg/publishpb（生产端契约，蓝本 §6.2/§12，D04-3）。
#
# 工具链版本锁定（可重现生成，蓝本 TODO 12）：
#   buf              v1.47.2   纯 Go proto 编译器（本机无 protoc/docker，故用 buf）
#   protoc-gen-go    v1.34.2   生成 *.pb.go（消息）
#   protoc-gen-go-grpc v1.4.0  生成 *_grpc.pb.go（gRPC stub）
# 生成物入库：PHP SDK 与 CI 不依赖工具链，仅在本机改动 proto 后重跑本脚本。
#
# 说明：scripts/ 为按需工具目录（项目规范 §9），本脚本是其一；*.pb.gw.go
#（grpc-gateway HTTP/JSON 反代）随 gateway 立项 D05 再引入，本脚本暂不生成。
#
# 用法（Windows 用 Git Bash / WSL）：bash scripts/gen-proto.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

GOBIN="$(go env GOPATH)/bin"
export PATH="$GOBIN:$PATH"

# 步骤1：确保工具链存在（缺失则按锁定版本安装）
command -v buf >/dev/null 2>&1               || go install github.com/bufbuild/buf/cmd/buf@v1.47.2
command -v protoc-gen-go >/dev/null 2>&1     || go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2
command -v protoc-gen-go-grpc >/dev/null 2>&1 || go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.4.0

# 步骤2：清理旧产物，避免残留字段
rm -f pkg/publishpb/*.pb.go pkg/publishpb/*_grpc.pb.go

# 步骤3：生成（buf.gen.yaml 的 opt.module 使产物平铺到 pkg/publishpb/）
buf generate proto

echo "generated:"
ls -1 pkg/publishpb
