# 🚀 Go 高并发秒杀系统

基于 gRPC + Redis + Kafka + MySQL 的高性能秒杀系统
其中mysql和redis并没有使用docker，而是直接部署在本地，但配置都是用etcd进行的配置

## 技术栈

- gRPC - RPC 通信
- Redis - 库存扣减（Lua 脚本）
- Kafka - 异步消息队列
- MySQL - 订单持久化
- etcd - 配置中心

## 快速开始

```bash
docker-compose up -d
go run ./cmd/server/main.go -init
go run ./cmd/server/main.go