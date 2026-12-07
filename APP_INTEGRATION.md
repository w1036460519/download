# Rust wrapper 试用

Rust wrapper 的 C ABI 入口在 `src/ffi.rs`。App 调用入口后，由 `src/manager.rs` 处理任务状态、排队和持久化，再调用 `src/http/` 内的 HTTP 引擎。

## macOS 本机试用

先构建与当前 Mac 架构匹配的动态库：

```sh
cargo build --release --locked
```

再到 Flutter 项目目录启动 App，将 `DW_LIB_PATH` 指向刚编译的库：

```sh
DW_LIB_PATH=/Users/wanglianjiang/Documents/code/rust/download/target/release/libdownload.dylib flutter run -d macos
```

HTTP 任务保存在 App 提供的工作目录下的 `rust-http-tasks.json`。它与 C++ wrapper 的数据库分开。测试时请使用单独的下载目录，或选择可丢弃的测试任务。下载完成、暂停续传、继续和删除可通过原有 App 界面操作。应用正常关闭时会等待活跃任务停止并写入续传记录，进程意外中止时，处于活跃状态的任务会重新排队并从头下载。

## GitHub Actions 产物

在 GitHub Actions 中手动运行 **Build Rust wrapper**。Release 版本由仓库根目录的 `VERSION` 文件指定。例如 `VERSION` 为 `0.1.0` 时，九个构建目标全部成功后会发布 `wrapper-v0.1.0`。发布包按 App 脚本约定命名，库文件位于归档根目录。下次发布前更新并提交 `VERSION`。

- macOS、Windows、Linux 和 Android 提供动态库。
- iOS 提供真机和模拟器静态库，供 Xcode 链接进 Runner。

在 Flutter 项目根目录拉取指定 Rust wrapper：

```sh
WRAPPER_REPO=w1036460519/download python3 scripts/fetch_native_libs.py --platform macos --tag wrapper-v0.1.0
```

把 `macos` 改成 `all` 可同步所有平台。

## 当前支持范围

试用版实现 HTTP/HTTPS 任务、进度回调和目录浏览。BT、磁力解析、BT 文件优先级、播放代理、本地文件登记和播放进度持久化暂未实现。HTTPS 使用随库发布的公共根证书。App 自定义代理和自定义证书尚未接入。
