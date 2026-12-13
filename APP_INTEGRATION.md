# Flutter 与 Rust 下载器接口

公共 C ABI 定义在 `include/download.h`。App 从 Rust Wrapper 的 Release 获取各平台产物。
加载后先调用 `download_abi_version()`，当前版本为 8。

## JSON 调用

业务入参和返回值均为 NUL 结尾的 UTF-8 JSON。响应统一包含 `code`、`msg` 和 `data`。非零 `code` 表示失败，此时 `data` 为 null。

- `init` 和 `set_config` 接收配置对象，字段为 `client_id`、`document_path`、`max_concurrent_downloads`、`dl_rate_limit`、`max_retries`、`network_type` 和 `allow_mobile_data`。
- `add_task`、`pause_task`、`resume_task`、`delete_task`、`get_task`、`parse_task` 接收任务参数对象。添加任务必须提供绝对目录 `save_path`。其余字段为 `app_id`、`protocol`、`task_id`、`magnet_url`、`torrent_path`、`file_selection` 和 `delete_files`。协议值为 `http` 或 `torrent`，也可缺省，由 Rust 根据参数推断。HTTP 的任务标识为原始 URL，BT 为 infohash。缺省或 null 的 `file_selection` 保留选择，空数组表示全选。
- 添加、暂停、继续和删除成功时 `data` 为 null。任务列表、变更事件和文件列表的 `data` 是数组。任务详情的 `data` 直接返回任务对象，文件放在任务的 `files` 字段中。解析结果返回包含 `task_id`、`name`、`total_size`、`supports_range` 和 `files` 的对象。磁力预览命中已验证的归档种子时，`torrent_path` 返回该文件的绝对路径，App 可以按种子文件添加。
- `list_tasks` 返回所有 App 的任务，保留的参数可传 null。`get_files` 接收含 `directory` 的对象。
- Flutter 用 `NativeCallable.listener` 注册异步回调。Service 直接推送批次 ID 与 JSON 指针。待推送批次按 App、协议和任务 ID 合并，只保留各任务的最新快照，包含删除标记。批次内任务无固定顺序。Dart 调用 `claim_task_event` 确认批次仍有效，确认成功后用返回的同一地址复制 JSON，再通过 `release_task_result` 释放。退出时先取消订阅，Service 会释放未确认批次。

## 内存所有权

Flutter 用 Arena 分配输入字符串，Rust 在同步调用期间借用。Rust 为每次响应分配一个 JSON 字符串。Flutter 将其复制到 Dart 后，调用 `release_task_result` 一次性释放原生字符串。错误响应也使用同一释放方式。

## 下载路径和种子

App 设置管理默认下载目录，桌面端可单次覆盖。任务保存绝对目录，文件及包装目录保存相对路径。
iOS 在加载任务前将保存目录更新为当前容器的 Documents/download。
预解析通过 `torrent_path` 接收原始文件路径。添加时验证种子，转存到
`Documents/torrent/<infohash>.torrent` 后再入库。SQLite 的 `torrent_path`
保存 `sandbox_torrent_path`、`wrapper_path` 和 `file_path`，启动时重新解析。

添加和继续将任务置为队列中。调度器统一分配 HTTP 与 BT 并发名额，两个引擎分别应用下载限速。磁力链接先解析元数据。调度器确认并保存实际目录后，原 libtorrent 句柄切换到该目录再下载正文。归档种子用于后续恢复，写入归档失败会记录日志，本次下载仍可继续。BT 文件无重名时直接写入下载目录，有冲突时创建包装目录。数据库中的 `wrapper_path` 为 null 时尚未分配，空字符串表示已经分配至下载目录，其他值是包装目录。恢复时复用该结果，由 libtorrent 校验已落盘的数据。

## 工作目录和原生依赖

`document_path` 指向 App Documents 目录。数据库位于 `document/application/db/tasks.sqlite3`，日志位于 `document/application/logs`。引擎内部固定 HTTP 单任务最多同时请求 10 个分片。

BT 解析和下载依赖 libtorrent。版本由 `vcpkg.json` 中的 libtorrent override 决定。手动运行 **build torrent**，按 Cargo 目标构建 libtorrent、Boost 和 OpenSSL，发布至 `torrent-v<版本>`。升级时更新 override；若当前 vcpkg baseline 尚未收录目标版本，再更新 baseline 和构建工作流中的 vcpkg checkout。

**build download** 从同仓库 Release 下载对应的预编译包，再编译 Rust 和 C++ 桥接层。本地也可运行 `python3 scripts/torrent-release.py fetch <Cargo 目标>` 同步依赖，Cargo 构建时将 `VCPKG_INSTALLED_DIR` 指向 `vcpkg_installed/<Cargo 目标>`。也可以通过 `LIBTORRENT_DIR` 和 `LIBTORRENT_DEPS_DIR` 指定其他预编译目录。
