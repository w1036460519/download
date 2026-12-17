# Flutter 与 Rust 下载器接口

公共 C ABI 定义在 `include/download.h`。App 从 Rust Wrapper 的 Release 获取各平台产物。
加载后先调用 `download_abi_version()`，当前版本为 8。

## JSON 调用

业务入参和返回值均为 NUL 结尾的 UTF-8 JSON。响应统一包含 `code`、`msg` 和 `data`。非零 `code` 表示失败，此时 `data` 为 null。

- `init` 和 `set_config` 接收配置对象，字段为 `client_id`、`document_path`、`max_concurrent_downloads`、`dl_rate_limit`、`seed_ratio_limit`、`max_retries`、`network_type` 和 `allow_mobile_data`。
- `add_task`、`pause_task`、`resume_task`、`delete_task`、`get_task`、`parse_task` 接收任务参数对象。添加任务必须提供绝对目录 `save_path`。其余字段为 `app_id`、`protocol`、`task_id`、`magnet_url`、`torrent_path`、`file_selection` 和 `delete_files`。协议值为 `http` 或 `torrent`，也可缺省，由 Rust 根据参数推断。HTTP 的任务标识为解析后的 URL（例如主机名转为小写、移除默认端口），不会替换成重定向后的地址。BT 使用 infohash。后续操作请使用任务列表或回调返回的原样 task_id。缺省或 null 的 `file_selection` 保留选择，空数组表示全选。
- 添加、暂停、继续和删除成功时 `data` 为 null。任务列表、变更事件和文件列表的 `data` 是数组。任务详情的 `data` 直接返回任务对象，文件放在任务的 `files` 字段中。解析结果返回包含 `task_id`、`name`、`total_size`、`supports_range` 和 `files` 的对象。磁力预览命中已验证的归档种子时，`torrent_path` 返回该文件的绝对路径，App 可以按种子文件添加。
- `list_tasks` 返回所有 App 的任务，保留的参数可传 null。`get_files` 接收含 `directory` 的对象。
- Flutter 用 `NativeCallable.listener` 注册异步回调。Service 直接推送批次 ID 与 JSON 指针。待推送批次按 App、协议和任务 ID 合并，只保留各任务的最新快照，包含删除标记。批次内任务无固定顺序。Dart 调用 `claim_task_event` 确认批次仍有效，确认成功后用返回的同一地址复制 JSON，再通过 `release_task_result` 释放。退出时先取消订阅，Service 会释放未确认批次。

## 内存所有权

Flutter 用 Arena 分配输入字符串，Rust 在同步调用期间借用。Rust 为每次响应分配一个 JSON 字符串。Flutter 将其复制到 Dart 后，调用 `release_task_result` 一次性释放原生字符串。错误响应也使用同一释放方式。

## 下载路径和种子

App 设置管理默认下载目录，桌面端可单次覆盖。任务保存绝对目录，文件及包装目录保存相对路径。
iOS 在加载任务前将本机任务的保存目录更新为当前容器的 Documents/download。
预解析通过 `torrent_path` 接收原始文件路径。添加时验证种子，转存到
`Documents/torrent/<infohash>.torrent` 后再入库。SQLite 的 `torrent_path`
保存 `sandbox_torrent_path`、`wrapper_path` 和 `file_path`，启动时重新解析。

添加和继续将任务置为队列中。调度器统一分配 HTTP 与 BT 并发名额，HTTP 下载、BT 下载和 BT 上传分别以 `dl_rate_limit` 为速率上限（字节/秒），0 表示不限速。磁力链接先解析元数据。调度器确认并保存实际目录后，原 libtorrent 句柄切换到该目录再下载正文。归档种子用于后续恢复，写入归档失败会记录日志，本次下载仍可继续。BT 文件无重名时直接写入下载目录，有冲突时创建包装目录。数据库中的 `wrapper_path` 为 null 时尚未分配，空字符串表示已经分配至下载目录，其他值是包装目录。恢复时复用该结果。

本机引擎只接受与配置中 `client_id` 一致的 `app_id`。其他客户端的任务可查询，不参与本机的调度和文件进度匹配。

同一客户端用磁力链接或种子文件重复添加相同 infohash 时，先校验来源和文件选择，再暂停并移除旧句柄。沿用保存目录、已有文件、历史速率和峰值，重置本轮进度、文件区间、即时速度、错误和完成时间后重新排队。普通暂停保留进度和跨文件分片，继续仅入队。调度时重新加载句柄并校验已落盘数据。

BT 删除以引擎接受请求为准，不等待磁盘事件。默认使用 `delete_partfile`，只清理该任务在 `.bt` 中的分片。启用 `delete_files` 时由 libtorrent 删除种子对应的文件和分片。暂停、重启或做种结束后无句柄时，按任务信息清理分片，勾选删除文件时同时清理已选文件。删除中忽略后续进度。引擎接受请求后直接删除任务记录，数据库删除失败只记日志。

BT 任务和原生事件共用一个 infohash。首次解析混合种子优先 v1（40 位），仅提供 v2（64 位）时沿用 v2，包括后续读取混合元数据和恢复归档。不同哈希不做跨版本去重。

BT 任务的状态流转由 Rust 管理。取得名额后进入解析中，调度器每轮检查元数据和保存目录，就绪后才下载正文。原生层只返回进度、完成和错误三种事件。BT 引擎每 500ms 向整个会话提交一次状态更新请求，并取走当前已到达的事件。迟到的事件留到下一轮。做种时通过状态更新判断累计上传量是否达到所需字节数乘以分享倍率。倍率为 0 时完成即停止，非零时达标后移除句柄，保留文件。修改分享倍率不会扫描会话，静止的种子等到下一次相关事件时才按新倍率判断是否回收。已校验进度与上次采集文件区间时的进度相差超过 0.1 个百分点时，按文件内偏移生成左闭右开的 segments，跳过填充文件，任务进度只统计所选文件。仅速率变化时更新曲线。调度器按任务合并变更，保存进度和发生变化的文件区间后推送 App。添加成功和收到磁力元数据时，原生层主动请求一次状态更新。有元数据即可上报进度，包括校验期间。Rust 收到进度时按需补齐空文件列表，由调度器保存。根据 libtorrent 完成状态和所需字节数判定完成，Rust 按已选文件大小填充完成区间。同批次优先处理错误。暂停和删除保持同步，用户手动重试后重新加载异常句柄。

`seed_ratio_limit` 为正整数时，完成的任务在当前会话中继续做种，不占下载名额。累计上传量达到所选文件大小的指定倍数后移除句柄。设为 0 或省略则完成后停止。当前使用移动网络且禁止流量下载时，暂停并移除本机会话内的全部 BT 句柄，包括做种任务。只有解析中和下载中的任务重新排队。受限期间停止 BT 状态轮询和 HTTP 进度采样，保留排队、暂停、删除等状态通知。允许使用移动网络时正常传输并推送进度。恢复网络或重启后都不会自动重启已完成任务的做种。

## 工作目录和原生依赖

`document_path` 指向 App Documents 目录。数据库位于 `document/application/db/tasks.sqlite3`，日志位于 `document/application/logs`。引擎内部固定 HTTP 单任务最多同时请求 10 个分片。

BT 解析和下载依赖 libtorrent。版本由 `vcpkg.json` 中的 libtorrent override 决定。手动运行 **build torrent**，按 Cargo 目标构建 libtorrent、Boost 和 OpenSSL，发布至 `torrent-v<版本>`。升级时更新 override；若当前 vcpkg baseline 尚未收录目标版本，再更新 baseline 和构建工作流中的 vcpkg checkout。

**build download** 从同仓库 Release 下载对应的预编译包，再编译 Rust 和 C++ 桥接层。本地也可运行 `python3 scripts/torrent-release.py fetch <Cargo 目标>` 同步依赖，Cargo 构建时将 `VCPKG_INSTALLED_DIR` 指向 `vcpkg_installed/<Cargo 目标>`。也可以通过 `LIBTORRENT_DIR` 和 `LIBTORRENT_DEPS_DIR` 指定其他预编译目录。
