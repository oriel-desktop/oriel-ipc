# oriel-ipc

oriel 桌面各个服务的 socket 通讯，两端都在这里。每个服务有自己的 socket，`$XDG_RUNTIME_DIR/oriel/<名字>.sock`，权限 0600，说法和合成器的 socket 相同：

- 每行一个 JSON。请求写 `{"id": …, "do": "…", …}`，回答一行，带 `ok` 或 `err`（含 `code` 和 `message`）。`code` 是 `bad-request`、`not-found`、`failed` 之一。`id` 可以是任何值，原样带回。
- 同一个连接上，一个请求答完才读下一个。
- `subscribe` 之后，服务先发一份现状，再发事件 `{"event": "…", …}`。
- 一行最长 1 MiB。

没有中间人：找一个服务就是连它的 socket。每个服务都回答 `hello`（`service`、`protocol`、`version`），由这个 crate 统一回答，服务自己看不到。服务在不在由 systemd 管。

## 服务端（`server` feature，tokio）

```rust
use oriel_ipc::server::{self, Asked, Limits, Listeners, Service};

let listener = server::listen(&path, "oriel-example").await?;
let (inputs, mut asked) = tokio::sync::mpsc::channel(16);
tokio::spawn(server::serve(listener, SERVICE, Limits::default(), inputs, |a: Asked<Request>| a));
while let Some(Asked { request, reply }) = asked.recv().await {
    // reply.answer(Ok(…)) / reply.answer(Err(Refusal::…)) / reply.subscribe([现状])
}
```

- `Request` 是服务自己的枚举，写 `#[serde(tag = "do", rename_all = "kebab-case", deny_unknown_fields)]`，不认识的字段算错误。
- 每个请求作为 `Asked` 交给服务，`serve` 的最后一个参数把它包成服务自己的输入类型，这样它可以和别的输入共用一个通道，由一个任务掌管全部状态。
- 服务回答时从不等待：一个连接落后 `Limits::backlog` 行就被断开。连接数最多 `Limits::connections`，多出来的要等。默认 16 个连接、256 行。
- `Reply` 没回答就被丢掉时，客户端收到 `failed`，不会一直等。
- `Listeners<T>` 是订阅的连接，每个连接带一个 `T`，记它要听什么；`tell_each` 按这个给每个连接各自的事件。
- 服务自己的测试不用 socket 也能听事件：`Subscriber::new(sender)` 把事件一行一行写进一个 `mpsc` 通道。

## 客户端（只用标准库）

```rust
use oriel_ipc::client::{Client, Incoming};

let mut client = Client::connect(&path)?;
client.send(json!({"do": "subscribe"}))?;          // 返回 id
// 把 client.as_fd() 放进自己的 poll；可读时：
for incoming in client.dispatch()? { /* Incoming::Answer { id, result } 或 Incoming::Event(…) */ }
```

- 连接不阻塞，能放进任何单线程循环（比如 wayland-client 的）。`wants_write()` 为真时还要等可写。
- `call(request, timeout)` 发请求并等它的回答，给命令行用；等的时候来的事件留给下一次 `dispatch`。`wait(timeout)` 给没有自己循环的程序用。
- 服务断开后，`dispatch` 先交出已经收到的，然后返回 `UnexpectedEof`。重连留给程序自己：按默认值照常工作，过一会儿再连，连上后重新订阅。服务不在不应该让程序不能用。

## 测试

```sh
cargo test --all-features
```

`tests/both_ends.rs` 在一个线程上跑一个假服务，用客户端和它通讯。

## 许可证

MIT，见 [LICENSE](LICENSE)。
