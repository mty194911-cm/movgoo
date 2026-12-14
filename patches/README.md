# quic-go 补丁

自适应模式（`Movgoo-UDP-Adaptive: v2`）需要在**规划阶段**就知道此刻还能发多大的 DATAGRAM，并在发送队列满时立刻拿到“忙”的信号。上游 quic-go 的 `SendDatagram` 只在提交时才返回 `DatagramTooLargeError`，既不能提前查询，也不能非阻塞入队。

补丁给 quic-go 加了四个方法，本库通过接口断言使用它们：

| 方法 | 作用 |
| --- | --- |
| `(*quic.Conn).MovgooDatagramBudget() int` | 按对端 `max_datagram_frame_size` 与当前路径最大载荷，返回此刻可用的 DATAGRAM 字节数（含 HTTP/3 上下文前缀） |
| `(*quic.Conn).MovgooTryDatagram(prefix, payload []byte) error` | 超限返回 `DatagramTooLargeError`，发送队列满返回 `ErrWouldBlock`，不阻塞 |
| `(*http3.Stream / *http3.RequestStream).MovgooDatagramBudget()` | 扣除 HTTP/3 流编号前缀后的预算 |
| `(*http3.Stream / *http3.RequestStream).MovgooTryDatagram(payload []byte) error` | 自动补上流编号前缀后入队 |

## 不打补丁会怎样

本库对上游 quic-go 做了降级：预算按 65,507 字节估算，发送走 `SendDatagram`，超限错误同样映射成 `delivery.ErrOversize`。功能不受影响，但“路径变窄时缩小窗口”只能靠提交时的超限错误触发，比补丁版晚一轮。`go test ./...` 在两种情况下都通过。

## 用法

补丁只对固定版本 `github.com/quic-go/quic-go v0.66.0` 有效——它直接访问 `Conn` 的内部字段（`peerParams`、`maxPayloadSizeEstimate`、`datagramQueue`）。升级 quic-go 时需要重新核对这两个文件。

脚本会把 quic-go 源码复制一份到指定目录、放入补丁，并生成一份带 `replace` 的备用 modfile，不会修改全局模块缓存。

Windows（PowerShell 7）：

```powershell
.\patches\prepare-quic.ps1 -Go (Get-Command go).Source -Directory .\.quicgo
go build -modfile=.\.quicgo\movgoo.mod ./...
go test  -modfile=.\.quicgo\movgoo.mod ./...
```

加 `-WindowsClock` 会额外把 quic-go 的单调时钟换成 `QueryPerformanceCounter`。该补丁只影响 Windows（新增文件后缀 `_windows`），但它会改写跨平台的 `internal/monotime/time.go`，所以不要在 Linux 或 macOS 上启用。

Linux / macOS：

```bash
GO=$(command -v go) patches/prepare-quic.sh .quicgo
go build -modfile=.quicgo/movgoo.mod ./...
go test  -modfile=.quicgo/movgoo.mod ./...
```

## 文件

| 文件 | 安装位置 | 内容 |
| --- | --- | --- |
| `quic_datagram.go.txt` | `quic-go/movgoo_datagram.go` | `quic` 包的两个方法 |
| `quic_h3_datagram.go.txt` | `quic-go/http3/movgoo_datagram.go` | `http3` 流的两个方法 |
| `quic_clock_windows.go.txt` | `quic-go/internal/monotime/movgoo_clock_windows.go` | 高精度时钟，仅 `-WindowsClock` |

## Dependency license

The optional integration is for [quic-go v0.66.0](https://github.com/quic-go/quic-go/tree/v0.66.0), distributed under its [MIT license](LICENSE.quic-go).
