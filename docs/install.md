# 安装
## 安装包安装
 [releases](https://github.com/ehang-io/nps/releases)

下载对应的系统版本即可，服务端和客户端是单独的

## 源码安装
本分支推荐使用 Go 1.27.5。请在本仓库的项目根目录编译，保留 `third_party/nps-mux`。上游安装包和镜像不一定包含本分支的改动。

```sh
go mod download
go mod verify
go build -mod=readonly ./cmd/nps
go build -mod=readonly ./cmd/npc/npc.go
```

服务端还需部署 `web` 静态资源和 `conf` 配置目录。升级前请备份自己的配置，新安装请先设置管理密码。

## docker安装
> [server](https://hub.docker.com/r/ffdfgdfg/nps)
> [client](https://hub.docker.com/r/ffdfgdfg/npc)
