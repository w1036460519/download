# Flutter 与 Rust 下载器接口

公共 C ABI 定义在 `include/download.h`。App 从 Rust Wrapper 的 Release 获取各平台产物。
加载后先调用 `download_abi_version()`，当前版本为 7。

## JSON 调用

业务入参和返回值均为 NUL 结尾的 UTF-8 JSON。响应统一包含 `code`、`msg` 和 `data`。非零 `code` 表示失败，此时 `data` 为 null。

- `init` 和 `set_config` 接收配置对象，字段为 `client_id`、`save_path_map`、`default_save_key`、`max_concurrent_downloads`、`dl_rate_limit`、`max_retries`、`network_type` 和 `allow_mobile_data`。
- `add_task`、`pause_task`、`resume_task`、`delete_task`、`get_task`、`parse_task` 接收任务参数对象。字段为 `app_id`、`protocol`、`task_id`、`magnet_url`、`torrent_path`、`file_selection` 和 `delete_files`。协议值为 `http` 或 `torrent`，也可缺省，由 Rust 根据参数推断。HTTP 的任务标识为原始 URL，BT 为 infohash。缺省或 null 的 `file_selection` 保留选择，空数组表示全选。
- 添加、暂停、继续和删除成功时 `data` 为 null。任务列表、变更事件和文件列表的 `data` 是数组。任务详情的 `data` 直接返回任务对象，文件放在任务的 `files` 字段中。解析结果返回包含 `task_id`、`name`、`total_size`、`supports_range` 和 `files` 的对象。
- `list_tasks` 返回所有 App 的任务，保留的参数可传 null。`get_files` 接收含 `directory` 的对象。
- Flutter 用 `NativeCallable.listener` 注册异步回调。Service 直接推送批次 ID 与 JSON 指针。Dart 调用 `claim_task_event` 确认批次仍有效，确认成功后用返回的同一地址复制 JSON，再通过 `release_task_result` 释放。退出时先取消订阅，Service 会释放未确认批次。

## 内存所有权

Flutter 用 Arena 分配输入字符串，Rust 在同步调用期间借用。Rust 为每次响应分配一个 JSON 字符串。Flutter 将其复制到 Dart 后，调用 `release_task_result` 一次性释放原生字符串。错误响应也使用同一释放方式。

## 下载路径和种子

目录映射中的 `document` 指向当前 Documents。默认下载目标为
`Documents/download`，自选目录使用其映射值。任务只保存路径键和相对路径。
预解析通过 `torrent_path` 接收原始文件路径。添加时验证种子，转存到
`Documents/torrent/<infohash>.torrent` 后再入库。SQLite 的 `torrent_path`
保存 `sandbox_torrent_path`、`wrapper_path` 和 `file_path`，启动时重新解析。

添加和继续将任务置为队列中。调度器统一分配 HTTP 与 BT 并发名额，两个引擎分别应用下载限速。BT 作业使用独立的任务目录，重新启动时由 libtorrent 校验已落盘的数据。

## 工作目录和原生依赖

映射键 `document` 指向 App Documents 目录。数据库位于 `document/application/db/tasks.sqlite3`，日志位于 `document/application/logs`。引擎内部固定 HTTP 单任务最多同时请求 10 个分片。

BT 解析依赖 libtorrent。Actions 使用 `vcpkg.json` 安装原生依赖。本地可使用已安装到 `vcpkg_installed` 的对应 triplet，或者用 `LIBTORRENT_DIR` 和 `LIBTORRENT_DEPS_DIR` 指定 libtorrent 与 Boost/OpenSSL 的预编译目录。
