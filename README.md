# Movgoo

架在 QUIC DATAGRAM（RFC 9221）之上的自适应冗余传输层，用来把 UDP 报文搬过 HTTP/3 连接。

小报文发三副本并按序号去重；大报文切成 400 字节块，用重叠窗口覆盖，丢了只补缺的块；发送端根据接收端的缺块反馈调整冗余度和在途包数，路径变窄时自动缩小窗口，实在装不下就回退到可靠流。

本库只负责“UDP 载荷 ↔ HTTP/3 流”这一段，不包含账号、鉴权、路由或系统接管。

## 四种模式

| 模式 | 协商头 | 做法 |
| --- | --- | --- |
| 小包冗余 | `Movgoo-Datagram-Delivery: redundant-v1` | 不超过 992 字节的报文发 3 份，间隔 6 ms，接收端按序号去重 |
| 固定滑窗 | `Movgoo-UDP-Window: sliding-v1` | 大报文切 400 字节块，每帧最多 3 块，重叠覆盖加缺块补发 |
| 自适应 | `Movgoo-UDP-Adaptive: v2` | 同上，但步长按反馈在 400 / 800 / 1200 字节间调整，在途包数 4–64 自适应 |
| 可靠流 | `Movgoo-UDP-Stream: capsule-v1` | RFC 9297 Capsule，整包走 HTTP/3 可靠流 |

对端同时支持多种时，按 自适应 > 固定滑窗 > 可靠流 的顺序选择；都没协商上时只发小包冗余，大报文直接超限。

## 安装

```bash
go get github.com/mty194911-cm/movgoo
```

需要 Go 1.26 或更高（用到 `errors.AsType` 与 `testing/synctest`）。只依赖 quic-go。

## 用法

客户端：建立 HTTP/3 连接，打开一条 CONNECT 流，在请求头里给出本库支持的全部能力，再按对端选中的模式启动端点。请求本身（方法、路径、其他头）由你的应用决定，本库只读写自己的协商头。

```go
conn, _, err := h3.Dial(ctx, "192.0.2.10:18443", tlsConfig)

stream, err := conn.OpenRequestStream(ctx)
request, _ := http.NewRequestWithContext(ctx, http.MethodConnect, "https://gateway.example/flow", nil)
delivery.Offer(request.Header, delivery.MaxPayload)
delivery.OfferLarge(request.Header)
delivery.OfferSliding(request.Header)
delivery.OfferAdaptive(request.Header)
err = stream.SendRequestHeader(request)
response, err := stream.ReadResponse()

limit, err := delivery.Limit(response.Header)
var endpoint *delivery.Endpoint
switch {
case delivery.AdaptiveOffered(response.Header):
    endpoint = h3.AdaptiveDatagrams(ctx, stream, limit)
case delivery.SlidingOffered(response.Header):
    endpoint = h3.SlidingDatagrams(ctx, stream, limit)
default:
    endpoint = h3.Datagrams(ctx, stream, limit, delivery.LargeOffered(response.Header))
}
defer endpoint.Close()

err = endpoint.Send(payload)          // 队满返回 delivery.ErrQueueFull
payload, err = endpoint.Receive(ctx)   // 收齐后交付一次
```

服务端：在处理 CONNECT 的 handler 里从 `http3.HTTPStreamer` 取出流，先用 `delivery.Limit(r.Header)` 校验请求，再用 `delivery.Offer*` 回写选中的模式，最后启动同一个端点。下面省略了等待对端 SETTINGS、确认 `EnableDatagrams` 和并发限流。

```go
carrier, ok := w.(interface {
    http3.HTTPStreamer
    ReceivedSettings() <-chan struct{}
    Settings() *http3.Settings
})
limit, err := delivery.Limit(r.Header)
if !ok || err != nil {
    w.WriteHeader(http.StatusNotImplemented)
    return
}
delivery.Offer(w.Header(), limit)
var endpoint *delivery.Endpoint
switch {
case delivery.AdaptiveOffered(r.Header):
    delivery.OfferAdaptive(w.Header())
    endpoint = h3.AdaptiveDatagrams(r.Context(), carrier.HTTPStream(), limit)
case delivery.SlidingOffered(r.Header):
    delivery.OfferSliding(w.Header())
    endpoint = h3.SlidingDatagrams(r.Context(), carrier.HTTPStream(), limit)
default:
    large := delivery.LargeOffered(r.Header)
    if large {
        delivery.OfferLarge(w.Header())
    }
    endpoint = h3.Datagrams(r.Context(), carrier.HTTPStream(), limit, large)
}
w.WriteHeader(http.StatusOK)
http.NewResponseController(w).Flush()
```

`Endpoint.Stats()` 返回已发、已交付、重复帧数，以及自适应模式下的在途上限、在途字节数和当前步长。

## 文档

- [线协议规范](docs/PROTOCOL.md)：协商头、每种模式的帧格式、重组与反馈规则、全部参数表
- [quic-go 补丁](patches/README.md)：补丁加了什么、不打补丁的降级行为、如何应用

## 测试

```bash
go test ./...
go test -race ./...
```

`delivery` 的测试用 `testing/synctest` 在虚拟时钟下跑，覆盖丢包恢复、去重、路径变窄、反馈调步长、在途上限和各类畸形帧。`capsule` 的测试覆盖边界长度与畸形胶囊。

## 目录

| 路径 | 内容 |
| --- | --- |
| `delivery/` | 协议核心：四种模式的发送、重组、反馈与在途控制 |
| `capsule/` | RFC 9297 DATAGRAM 胶囊的读写 |
| `h3/` | HTTP/3 连接与流的胶水层 |
| `internal/protocol/` | 线协议常量与帧写入辅助 |
| `patches/` | quic-go 补丁与应用脚本 |
| `docs/` | 线协议规范 |

## 许可证

MIT，见 [LICENSE](LICENSE)。

## 来源

本库从 Movgoo 项目抽离。线协议头保留 `Movgoo-*` 前缀，以便与既有网关互通。
