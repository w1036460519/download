# 轻取 Rust 下载核心

通过统一 JSON C ABI 提供 HTTP 与 BT 任务管理。Rust 调度器负责并发调度和 SQLite 持久化，BT 下载由 libtorrent 会话执行。

## 从哪里读代码

| 文件 | 职责 |
| --- | --- |
| [src/lib.rs](src/lib.rs) | crate 入口。用 `pub mod http` 对外开放 HTTP 引擎。 |
| [src/http/types.rs](src/http/types.rs) | 下载参数、探测结果、续传记录和错误类型。先看这里认识输入和输出。 |
| [src/http/mod.rs](src/http/mod.rs) | 引擎入口。管理请求名额、限速、分片调度与暂停收尾。 |
| [src/http/protocol.rs](src/http/protocol.rs) | 用 reqwest 发请求，解析和校验 Range 响应。 |
| [src/http/storage.rs](src/http/storage.rs) | 在阻塞线程里打开文件、按偏移写入和同步。 |
| [tests/http.rs](tests/http.rs) | 用本地 HTTP 服务验证顺序下载、暂停续传和文件内容。 |

`mod protocol` 声明内部子模块。`pub use types::Download` 把类型重新导出，因此调用方仍然用 `download::http::Download`。`pub(super)` 表示只允许父模块访问，用来控制引擎的内部接口。

## 一次下载怎么走

1. 调度器统一分配 HTTP 和 BT 任务名额。HTTP 首次下载沿用探测响应，恢复时重新探测。独立使用 `HttpEngine::new(max_requests)` 时，请调用方自行管理任务数量。
2. 支持 Range 且有强 ETag 时，由 `ranged` 调度分片。其他情况由 `sequential` 读取完整响应。
3. `copy_body` 每读到一块就调用 `storage::write_at`。写成功后更新偏移，再检查共享限速额度。
4. 暂停时调用 `CancellationToken::cancel()`，等待下载返回。分片会等正在进行的写入结束，再同步文件并返回 `Outcome::Paused`。如果带有 `checkpoint`，下次交回同一个 URL 和目标路径即可尝试续传。

阅读时可以留意两个 Rust 写法。`Result` 表示操作成功或失败，`?` 会在失败时提前把错误交给上层。`Option` 用于文件大小、续传记录等可能缺失的值，代码通过 `Some` 和 `None` 分别处理。

## 本地验证

```sh
cargo check --locked
cargo test --locked
```

测试会在本机临时端口启动 HTTP 服务。它会校验落盘内容，也会检查暂停后确实从缺失区间重新发起请求。仓库保留 `Cargo.lock`，方便本机与 CI 使用同一份已解析的依赖版本。
