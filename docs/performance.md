# 高并发转发验证

本文记录性能分支的测试。加固分支另有[七种负载同时转发的对照和升级说明](security-hardening.md)，其中包含 `-mixed` 参数的用法。运行下方命令会比较基线和当前工作区，复现本文所列版本时请先在独立工作区检出对应提交。

## 结果

基线为 `master` 的 `dc4dea5`，主表使用 `4262330`。在同一台 i9-14900K 的 WSL2 Ubuntu 上使用 Go 1.25.6、`CGO_ENABLED=0` 和 `GOMAXPROCS=8` 编译及运行，两个版本都使用 TCP 隧道。每轮都会重启独立的 NPS、NPC 和回显服务。两版交替先后顺序，各跑 5 轮，表格列出各轮吞吐、P95 与 P99 的中位数。吞吐单位为成功往返次数/秒，P95 和 P99 单位为毫秒，数值越小表示等待越短。

主表使用 64 个并发工作协程，每个协程完成一次请求再发送下一次。模拟 1,024 个虚拟主机，访问固定域名，不开 HTTP 缓存。日志级别为 3，按表格顺序逐个运行模式。短连接成本包括建连和代理握手。TCP、UDP 和 HTTP 长连接包括首个请求，未给失败的请求补发。

| 模式 | 基线往返/秒 | 优化后往返/秒 | 吞吐变化 | 基线 P95 | 优化后 P95 | 基线 P99 | 优化后 P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP 短连接 | 7380 | 7489 | +1.5% | 14.74 | 15.89 | 57.38 | 51.73 |
| TCP 长连接 | 35065 | 41330 | +17.9% | 2.44 | 2.13 | 2.86 | 2.51 |
| UDP | 36700 | 43841 | +19.5% | 2.32 | 1.98 | 2.70 | 2.32 |
| HTTP 反向代理 | 26015 | 34851 | +34.0% | 3.58 | 2.90 | 4.92 | 4.83 |
| SOCKS5 | 7434 | 8454 | +13.7% | 15.23 | 12.19 | 48.74 | 16.87 |
| HTTP CONNECT | 9092 | 9117 | +0.3% | 11.89 | 11.03 | 15.35 | 14.18 |
| HTTP 正向代理 | 37009 | 44195 | +19.4% | 2.50 | 2.32 | 3.11 | 2.88 |

两版各校验了 418,560 次往返，全数通过。短 TCP 的吞吐几乎没变，P95 上升 1.15 毫秒。CONNECT 吞吐也基本持平，不能据此承诺所有短连接都能提速。

### 单项对照

大块传输、域名规模和显式限速测试使用 `bf9afa0`，随后一个提交只改动正向 HTTP 代理的握手读取。

- 反向代理配置 8,192 个域名后，吞吐从 17,041 增至 29,652 次/秒，P95 从 5.12 降至 3.16 毫秒。
- 64 并发下做 16 KiB TCP 回显，`rate_limit=0` 时双向总吞吐从 16.0 增至 536.5 MiB/s。这里包含解除隐式限速的收益，不可用于推断同带宽下的提速倍数。
- 设为 `4096` KiB/s，8 并发跑 3 轮，双向总吞吐的中位数都是 4.0 MiB/s。新版持续分配额度，P95 从 901.83 降至 63.23 毫秒，P50 从 1.34 上升至 62.47 毫秒。速度更平稳，原来能抢到整秒额度的请求会等待更久。
- 正向代理的 CONNECT 请求解析在 Windows amd64 上做了 5 轮微基准。每次内存分配从 38,184 降至 1,697 字节，耗时中位数从 4,622 降至 864 纳秒。该测试只计解析开销。

### 调试日志和独立握手测试

把两端日志级别都设为默认的 7，64 个虚拟主机、64 并发，使用 `-scale=2` 另跑 7 轮。这组短连接 P95 波动明显，开启调试日志时不宜预期短 TCP 提速。无需逐连接跟踪时，可按运维要求调低两端的 `log_level`。

| 模式 | 基线往返/秒 | 优化后往返/秒 | 吞吐变化 | 基线 P95 | 优化后 P95 | 基线 P99 | 优化后 P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TCP 短连接 | 7267 | 6900 | -5.1% | 19.32 | 25.40 | 63.75 | 56.90 |
| TCP 长连接 | 33649 | 40470 | +20.3% | 2.46 | 2.14 | 2.95 | 2.49 |
| HTTP 反向代理 | 23728 | 31478 | +32.7% | 3.96 | 3.09 | 4.93 | 3.99 |
| SOCKS5 | 6914 | 8339 | +20.6% | 18.21 | 12.30 | 60.52 | 14.93 |

将正向代理放在测试开头，按主表同样的请求数另外跑 7 轮。CONNECT 吞吐从 7,010 增至 7,183 次/秒，P95 从 18.59 降至 14.30 毫秒。两组绝对数不同，说明启动阶段和负载顺序也会影响结果。

### 持续转发

优化版 128 并发，按 TCP、UDP、反向和正向 HTTP 的顺序运行约 60 秒。3,178,496 次往返全部通过。每 2 秒对 NPS 和 NPC 进程采样，常驻内存最高分别为 44,980 和 52,928 KiB，打开的文件描述符最多分别为 153 和 266 个。统计包含仍在等待空闲回收的 UDP 会话。这个时间窗口不足以判断数小时后的资源使用。

以上结果衡量的是本机转发开销。网络往返时间、丢包、后端处理速度、连接持续时间和日志输出方式都会影响真实收益。表里的请求按模式分组执行，无法直接预测线上混合流量的容量。保留了较慢和波动的项目。

## 行为变化

- `rate_limit=0` 在使用客户端限速器的连接上表示不限速。旧版在这里隐含了 16 MiB/s 的限制。依赖旧上限时，请设为 `16384` KiB/s。限速器由客户端所有受限流共用，按进出字节合计，最多积累两秒额度。UDP 模式延续原有行为，不经过此限速器。
- HTTP/1 长连接按下游连接、域名、路由配置和客户端凭据隔离，空闲超时为 90 秒。每次请求都会解析路由和检查凭据。域名匹配优先最长路径，同长时优先精确域名。通配域名仍逐条匹配。
- HTTP 缓存默认关闭。开启后仅缓存显式公开、未过期且长度已知、不超过 1 MiB 的静态响应，详情见[功能说明](feature.md)。大量站点建议使用有限的 `http_cache_length`。
- UDP 每个来源地址有独立队列，最多排队 64 个包。排满时丢弃该来源的新包，避免一个慢端阻塞其他来源。共享监听套接字请求 1 MiB 的接收缓冲，实际大小由系统决定。UDP 仍可能丢包或乱序。
- 编辑 TCP 隧道后，已接入的连接继续使用旧配置，新连接使用新配置。改变端口失败时尝试恢复原监听。管理面板首个网络速率采样为零，后续利用相邻采样计算速率，1 秒内的请求复用结果。
- 多路复用传输层使用 [本地维护的 nps-mux](../third_party/nps-mux/README.nps.md)。保留上游协议及许可。升级该依赖时应核对本地改动，并运行子模块测试和新旧端混合测试。

## 复测

需要无 NPS 系统安装的独立 Linux 环境和本仓库的 Git 历史。工具只向回环接口发请求，使用随机监听端口、一次性客户端和临时目录。它会拒绝检测到 `/etc/nps` 的环境，退出时只清理自己创建的进程及临时目录。请为构建输出选择有执行权限的临时目录。

下方各行 `paired` 是不同的测试组。请分组运行，等临时端口和连接跟踪记录回收后再继续。若系统的连接跟踪表容量很小，可按文末示例为每次测试创建独立网络命名空间。

```bash
set -eu
export GOMAXPROCS=8 CGO_ENABLED=0 GOWORK=off
out="$(mktemp -d)"
mkdir "$out/base"
git archive dc4dea5 | tar -x -C "$out/base"
(cd "$out/base" && go build -o "$out/base-nps" ./cmd/nps && go build -o "$out/base-npc" ./cmd/npc/npc.go)
go build -o "$out/curr-nps" ./cmd/nps
go build -o "$out/curr-npc" ./cmd/npc/npc.go
go build -o "$out/bench" ./testdata/loopback

paired() {
  rounds=$1
  shift
  for i in $(seq 1 "$rounds"); do
    if [ "$((i % 2))" = 0 ]; then order="curr base"; else order="base curr"; fi
    for v in $order; do
      echo "$v $i"
      "$out/bench" -nps="$out/$v-nps" -npc="$out/$v-npc" "$@"
    done
  done
}
paired 5 -parallel=64 -hosts=1024 -scale=3 -test=short,tcp,udp,http,socks,connect,forward
paired 5 -parallel=64 -hosts=1024 -test=large
paired 5 -parallel=64 -hosts=8192 -scale=3 -test=http
paired 3 -parallel=8 -hosts=64 -scale=2 -test=large -rate=4096
paired 7 -parallel=64 -hosts=64 -scale=2 -test=short,tcp,http,socks -log=7
paired 7 -parallel=64 -hosts=1024 -scale=3 -test=connect,forward
"$out/bench" -nps="$out/curr-nps" -npc="$out/curr-npc" -parallel=128 -scale=64 -test=tcp,udp,http,forward
```

`-scale=1` 时，每个并发协程的短 TCP、SOCKS5、CONNECT 各做 16 次 64 字节回显，持久 TCP 做 128 次 128 字节回显，UDP 做 100 次 128 字节回显，两类 HTTP 各读 80 次 512 字节正文，大块传输做 64 次 16 KiB 回显。回显带宽包含发送与接收，HTTP 带宽只统计正文。每个请求都检查返回数据。出现错误会中止该组，剩余未完成的同连接请求也计入失败，避免只统计成功延迟。

## 稳定性与兼容性

- 使用 `bf9afa0` 在独立网络命名空间中进行 192 并发的 5 轮七模式校验，两版各通过 418,560 次往返。独立命名空间的吞吐与常规环境差别很大，此处只验证稳定性。
- 使用 `4262330` 进行新 NPS 与旧 NPC、旧 NPS 与新 NPC、两端新版三组测试，48 并发，每组通过 24,000 次往返。调整监听缓冲后，在 256 并发下单独运行 UDP 32 轮，共校验 819,200 次往返。
- Linux 上启用 Go 竞态检测后，真实 NPS 和 NPC 完成重启重连、TLS、Snappy 和 KCP 四组测试，合计 92,000 次往返。重启后约 5.1 秒恢复回显。还单独跑了多路复用模块、隧道编辑、鉴权、缓存与流量统计测试。
- Go 1.25.6 的 Windows amd64 和 Linux amd64 通过无界面测试和 `go vet`。Linux 386 运行了核心测试，Linux ARM64 完成交叉编译，Linux amd64 构建了 C SDK。Go 1.15.15 的兼容性测试仅用于性能分支。

大量短连接会消耗本机临时端口和连接跟踪表空间。初次连续压测遇到过临时端口耗尽、UDP 接收缓冲区丢包、UDP 监听仍在启动和高负载下拨号超时。工具为各模式分开回显端口，在计时前确认监听就绪。遇到此类错误应先检查 `/proc/net/sockstat` 和 `/proc/net/snmp`，可在 Linux 独立网络命名空间中复测。下例需要系统已允许非特权用户命名空间，不修改宿主机网络设置。

```bash
isolated() {
  unshare --user --map-root-user --net -- bash -eu -c 'ip link set lo up; exec "$@"' local "$@"
}
modes=short,tcp,udp,http,socks,connect,forward
isolated "$out/bench" -nps="$out/curr-nps" -npc="$out/curr-npc" -parallel=192 -test="$modes"
isolated "$out/bench" -nps="$out/base-nps" -npc="$out/curr-npc" -parallel=48 -test="$modes,large"
isolated "$out/bench" -nps="$out/curr-nps" -npc="$out/base-npc" -parallel=48 -test="$modes,large"
for flag in -crypt -compress -type=kcp -restart; do
  isolated "$out/bench" -nps="$out/curr-nps" -npc="$out/curr-npc" -parallel=24 -test="$modes,large" "$flag"
done
```

常规回归可以在安装了 C 编译器的 Linux 上运行。图形客户端使用 Fyne 的 `ci` 构建标签。C SDK 与命令行客户端有各自的入口，应分别构建。

```bash
CGO_ENABLED=0 go test -tags ci ./...
CGO_ENABLED=0 go vet -tags ci ./...
CGO_ENABLED=1 go test -race ./lib/... ./client ./server/... ./bridge ./cmd/nps ./web/...
(cd third_party/nps-mux && CGO_ENABLED=1 go test -race ./... && go vet ./...)
CGO_ENABLED=1 go build -buildmode=c-shared -o "$out/npc_sdk.so" ./cmd/npc/sdk.go
go test -run '^$' -bench 'Benchmark(HostLookup|ClientTotals|LinkFrame|ProxyHandshake)$' -benchmem ./lib/file ./lib/conn ./server
```
