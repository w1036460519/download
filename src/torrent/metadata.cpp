#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <algorithm>
#include <chrono>
#include <mutex>
#include <map>
#include <cstring>
#include <exception>
#include <limits>
#include <string>
#include <stdexcept>
#include <vector>

#include <libtorrent/error_code.hpp>
#include <libtorrent/load_torrent.hpp>
#include <libtorrent/magnet_uri.hpp>
#include <libtorrent/torrent_info.hpp>
#include <libtorrent/version.hpp>
#include <libtorrent/session.hpp>
#include <libtorrent/write_resume_data.hpp>
#include <libtorrent/announce_entry.hpp>
#include <libtorrent/alert_types.hpp>

namespace lt = libtorrent;

namespace {
struct File {
    std::string path;
    std::uint64_t size;
    std::uint32_t index;
};

struct Metadata {
    std::string id;
    std::string v1;
    std::string name;
    std::vector<File> files;
    std::vector<char> torrent;
};

lt::settings_pack session_settings() {
    lt::settings_pack settings;
    settings.set_int(lt::settings_pack::alert_mask, static_cast<std::uint32_t>(lt::alert_category::status | lt::alert_category::tracker | lt::alert_category::storage));
    return settings;
}

struct DownloadSession {
    lt::session session{session_settings()};
    // 删除时串行等待通知，避免一个线程取走另一个线程的删除结果。
    std::mutex alerts_mutex;
    struct TrackerFailure {
        std::string code;
        int consecutive;
    };
    std::map<lt::torrent_handle, TrackerFailure> tracker_failures;
    struct StorageMove {
        int state = 0;
        std::string error;
    };
    std::map<lt::torrent_handle, StorageMove> moves;

    bool collect_alerts(const lt::torrent_handle* stopping = nullptr) {
        bool paused = false;
        std::vector<lt::alert*> alerts;
        session.pop_alerts(&alerts);
        for (const auto* alert : alerts) {
            if (const auto* event = lt::alert_cast<lt::tracker_error_alert>(alert)) {
                // Tracker URL 可能包含私有凭据，只保留错误码，不记录地址。
                const auto& error = event->error;
                // 单个 Tracker 跳过通告或超时很常见，避免覆盖待上报的其他错误。
                if (error == lt::errors::announce_skipped || error == lt::errors::timed_out) {
                    continue;
                }
                tracker_failures[event->handle] = {
                    std::string(error.category().name()) + "/" + std::to_string(error.value()),
                    event->times_in_row,
                };
            }
            if (const auto* event = lt::alert_cast<lt::storage_moved_alert>(alert)) {
                if (const auto found = moves.find(event->handle); found != moves.end())
                    found->second.state = 1;
            }
            if (const auto* event = lt::alert_cast<lt::storage_moved_failed_alert>(alert)) {
                if (const auto found = moves.find(event->handle); found != moves.end()) {
                    found->second.error = event->error.message();
                    found->second.state = -1;
                }
            }
            if (const auto* event = lt::alert_cast<lt::torrent_paused_alert>(alert);
                stopping && event && event->handle == *stopping)
                paused = true;
        }
        return paused;
    }
};

void collect_files(Metadata& result, const lt::torrent_info& info) {
#if LIBTORRENT_VERSION_NUM >= 20100
    const auto& files = info.layout();
#else
    const auto& files = info.files();
#endif
    result.name = info.name();
    result.files.reserve(files.num_files());
    for (int i = 0; i < files.num_files(); ++i) {
        const auto index = lt::file_index_t{i};
        if (files.pad_file_at(index)) continue;
        result.files.push_back({files.file_path(index), static_cast<std::uint64_t>(files.file_size(index)),
                                static_cast<std::uint32_t>(i)});
    }
}

void copy_error(char* buffer, std::size_t capacity, const char* error) noexcept {
    if (capacity == 0) return;
    const auto count = std::min(capacity - 1, std::strlen(error));
    std::memcpy(buffer, error, count);
    buffer[count] = '\0';
}

std::string hex(const char* data, std::size_t size) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result;
    result.reserve(size * 2);
    for (std::size_t i = 0; i < size; ++i) {
        const auto byte = static_cast<unsigned char>(data[i]);
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 15]);
    }
    return result;
}
} // namespace

extern "C" {
struct TorrentFileView {
    const char* path;
    std::uint64_t size;
    std::uint32_t index;
};

/// 只解析元数据，不创建 libtorrent session。
void* dw_torrent_parse(const char* data, std::size_t size, bool magnet,
                      char* error, std::size_t error_capacity) noexcept {
    try {
        if (size > static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max())) {
            copy_error(error, error_capacity, "种子内容过大");
            return nullptr;
        }

        lt::error_code ec;
        lt::add_torrent_params params;
        if (magnet) {
            lt::parse_magnet_uri(lt::string_view(data, size), params, ec);
        } else {
            params = lt::load_torrent_buffer(lt::span<char const>(data, static_cast<std::ptrdiff_t>(size)),
                                             ec, lt::load_torrent_limits{});
        }

        if (ec) {
            const auto message = ec.message();
            copy_error(error, error_capacity, message.c_str());
            return nullptr;
        }

        const auto hashes = params.ti ? params.ti->info_hashes() : params.info_hashes;
        auto result = std::make_unique<Metadata>();
        if (hashes.has_v2()) result->id = hex(hashes.v2.data(), 32);
        if (hashes.has_v1()) {
            auto v1 = hex(hashes.v1.data(), 20);
            if (result->id.empty()) result->id = std::move(v1);
            else result->v1 = std::move(v1);
        }
        if (result->id.empty() || (!magnet && !params.ti)) {
            copy_error(error, error_capacity, "缺少有效的种子元数据");
            return nullptr;
        }

        result->name = params.ti ? params.ti->name() : params.name;
        if (params.ti) collect_files(*result, *params.ti);
        return result.release();
    } catch (const std::exception& exception) {
        copy_error(error, error_capacity, exception.what());
    } catch (...) {
        copy_error(error, error_capacity, "libtorrent 解析失败");
    }
    return nullptr;
}

const char* dw_torrent_id(const void* ptr) noexcept { return static_cast<const Metadata*>(ptr)->id.c_str(); }
const char* dw_torrent_v1(const void* ptr) noexcept { return static_cast<const Metadata*>(ptr)->v1.c_str(); }
const char* dw_torrent_name(const void* ptr) noexcept { return static_cast<const Metadata*>(ptr)->name.c_str(); }
std::size_t dw_torrent_file_count(const void* ptr) noexcept { return static_cast<const Metadata*>(ptr)->files.size(); }

TorrentFileView dw_torrent_file(const void* ptr, std::size_t index) noexcept {
    const auto& file = static_cast<const Metadata*>(ptr)->files[index];
    return {file.path.c_str(), file.size, file.index};
}

void dw_torrent_free(void* ptr) noexcept { delete static_cast<Metadata*>(ptr); }
void* dw_bt_open(char* error, std::size_t capacity) noexcept {
    try {
        return new DownloadSession{};
    } catch (const std::exception& exception) {
        copy_error(error, capacity, exception.what());
    } catch (...) {
        copy_error(error, capacity, "无法启动 libtorrent 会话");
    }
    return nullptr;
}

void dw_bt_close(void* session) noexcept { delete static_cast<DownloadSession*>(session); }

void dw_bt_rate(void* session, int rate) noexcept {
    try {
        lt::settings_pack settings;
        settings.set_int(lt::settings_pack::download_rate_limit, rate);
        static_cast<DownloadSession*>(session)->session.apply_settings(std::move(settings));
    } catch (...) {
        // 会话关闭时不再接受配置。
    }
}

void* dw_bt_add(void* session, const char* source, bool magnet, const char* magnet_hint, const char* directory,
                const std::uint32_t* selected, std::size_t count,
                char* error, std::size_t capacity) noexcept {
    try {
        auto& engine = static_cast<DownloadSession*>(session)->session;
        lt::error_code ec;
        auto params = magnet
            ? lt::parse_magnet_uri(source, ec)
            : lt::load_torrent_file(source, ec, lt::load_torrent_limits{});
        if (ec) {
            copy_error(error, capacity, ec.message().c_str());
            return nullptr;
        }
        if (!magnet && magnet_hint) {
            // 归档种子不包含磁力链接指定的 x.pe。
            auto hints = lt::parse_magnet_uri(magnet_hint, ec);
            if (!ec) params.peers = std::move(hints.peers);
            ec.clear();
        }
        params.save_path = directory;
        // 相对任务保存目录，跨文件分片由 libtorrent 按需写入 .bt。
        params.part_file_dir = ".bt";
        params.flags &= ~(lt::torrent_flags::auto_managed | lt::torrent_flags::paused);
        params.flags |= lt::torrent_flags::duplicate_is_error;
        if (magnet)
            params.flags |= lt::torrent_flags::upload_mode;
        if (params.ti && count != 0) {
#if LIBTORRENT_VERSION_NUM >= 20100
            const auto& files = params.ti->layout();
#else
            const auto& files = params.ti->files();
#endif
            params.file_priorities.assign(files.num_files(), lt::dont_download);
            for (std::size_t i = 0; i < count; ++i) {
                if (selected[i] < params.file_priorities.size())
                    params.file_priorities[selected[i]] = lt::default_priority;
            }
        }
        auto handle = std::make_unique<lt::torrent_handle>();
        // 显式接收错误码，兼容未启用异常重载的 libtorrent 构建。
        *handle = engine.add_torrent(std::move(params), ec);
        if (ec) {
            copy_error(error, capacity, ec.message().c_str());
            return nullptr;
        }
        return handle.release();
    } catch (const std::exception& exception) {
        copy_error(error, capacity, exception.what());
    } catch (...) {
        copy_error(error, capacity, "无法加入 BT 下载");
    }
    return nullptr;
}

struct TorrentStatusView {
    std::uint64_t done;
    std::uint64_t wanted;
    int stage;
    int peers;
    int seeds;
    int download_rate;
    int upload_rate;
};

int dw_bt_file_progress(void* torrent, std::uint64_t* bytes, std::size_t count) noexcept {
    try {
        const auto& handle = *static_cast<lt::torrent_handle*>(torrent);
        const auto progress = handle.file_progress(lt::torrent_handle::piece_granularity);
        const auto length = std::min(count, progress.size());
        for (std::size_t i = 0; i < length; ++i)
            bytes[i] = static_cast<std::uint64_t>(progress[i]);
        return 0;
    } catch (...) {
        return -1;
    }
}

int dw_bt_poll(void* torrent, TorrentStatusView* result, void** metadata,
               char* error, std::size_t capacity) noexcept {
    try {
        const auto& handle = *static_cast<lt::torrent_handle*>(torrent);
        const auto status = handle.status();
        if (status.errc) {
            const auto message = std::string(status.errc.category().name()) + "/" +
                std::to_string(status.errc.value()) + ": " + status.errc.message();
            copy_error(error, capacity, message.c_str());
            return -1;
        }
        if (metadata && status.has_metadata) {
            if (const auto info = handle.torrent_file()) {
                auto files = std::make_unique<Metadata>();
                collect_files(*files, *info);
                try {
                    lt::add_torrent_params params;
                    params.ti = std::make_shared<lt::torrent_info>(*info);
                    for (const auto& tracker : handle.trackers()) {
                        params.trackers.push_back(tracker.url);
                        params.tracker_tiers.push_back(tracker.tier);
                    }
                    const auto seeds = handle.url_seeds();
                    params.url_seeds.assign(seeds.begin(), seeds.end());
                    files->torrent = lt::write_torrent_file_buf(params, lt::write_flags::allow_missing_piece_layer);
                } catch (...) {
                    // 归档失败不影响当前句柄继续下载。
                }
                *metadata = files.release();
            }
        }
        int stage = 0;
        switch (status.state) {
            case lt::torrent_status::checking_files:
            case lt::torrent_status::checking_resume_data: stage = 1; break;
            case lt::torrent_status::downloading_metadata: stage = 2; break;
            case lt::torrent_status::downloading: stage = 3; break;
            case lt::torrent_status::finished:
            case lt::torrent_status::seeding: stage = 4; break;
            default: break;
        }
        *result = {static_cast<std::uint64_t>(status.total_wanted_done),
                   static_cast<std::uint64_t>(status.total_wanted), stage,
                   status.num_peers, status.num_seeds, status.download_payload_rate, status.upload_payload_rate};
        return status.is_finished ? 2 : status.has_metadata ? 1 : 0;
    } catch (const std::exception& exception) {
        copy_error(error, capacity, exception.what());
    } catch (...) {
        copy_error(error, capacity, "无法读取 BT 下载状态");
    }
    return -1;
}

const char* dw_bt_metadata_bytes(const void* metadata, std::size_t* size) noexcept {
    const auto& torrent = static_cast<const Metadata*>(metadata)->torrent;
    *size = torrent.size();
    return torrent.data();
}

int dw_bt_tracker_error(void* session, void* torrent, char* code, std::size_t capacity) noexcept {
    try {
        auto& owner = *static_cast<DownloadSession*>(session);
        const auto& handle = *static_cast<lt::torrent_handle*>(torrent);
        const std::unique_lock<std::mutex> lock(owner.alerts_mutex, std::try_to_lock);
        if (!lock.owns_lock()) return 0;
        owner.collect_alerts();
        const auto error = owner.tracker_failures.extract(handle);
        if (error.empty()) return 0;
        copy_error(code, capacity, error.mapped().code.c_str());
        return std::max(1, error.mapped().consecutive);
    } catch (...) {
        return 0;
    }
}

int dw_bt_move(void* session, void* torrent, const char* path,
               char* error, std::size_t capacity) noexcept {
    try {
        auto& owner = *static_cast<DownloadSession*>(session);
        const auto& handle = *static_cast<lt::torrent_handle*>(torrent);
        const std::lock_guard<std::mutex> guard(owner.alerts_mutex);
        owner.moves.emplace(handle, DownloadSession::StorageMove{});
        // 原目录可能已有用户文件，只重设保存路径并检查新目录，不能移动原文件。
        handle.move_storage(path, lt::move_flags_t::reset_save_path);
        return 0;
    } catch (const std::exception& exception) {
        copy_error(error, capacity, exception.what());
    } catch (...) {
        copy_error(error, capacity, "无法请求切换 BT 下载路径");
    }
    return -1;
}

int dw_bt_move_result(void* session, void* torrent, char* error, std::size_t capacity) noexcept {
    try {
        auto& owner = *static_cast<DownloadSession*>(session);
        const auto& handle = *static_cast<lt::torrent_handle*>(torrent);
        const std::unique_lock<std::mutex> lock(owner.alerts_mutex, std::try_to_lock);
        if (!lock.owns_lock()) return 0;
        owner.collect_alerts();
        const auto found = owner.moves.find(handle);
        if (found == owner.moves.end()) throw std::runtime_error("缺少 BT 存储切换记录");
        const auto state = found->second.state;
        if (state < 0) copy_error(error, capacity, found->second.error.c_str());
        if (state != 0) owner.moves.erase(found);
        return state;
    } catch (const std::exception& exception) {
        copy_error(error, capacity, exception.what());
    } catch (...) {
        copy_error(error, capacity, "无法读取 BT 下载路径切换结果");
    }
    return -1;
}

int dw_bt_enable_download(void* torrent, const std::uint32_t* selected, std::size_t count,
                          char* error, std::size_t capacity) noexcept {
    try {
        const auto& handle = *static_cast<lt::torrent_handle*>(torrent);
        const auto info = handle.torrent_file();
        if (!info) throw std::runtime_error("缺少 BT 文件元数据");
#if LIBTORRENT_VERSION_NUM >= 20100
        const auto& files = info->layout();
#else
        const auto& files = info->files();
#endif
        std::vector<lt::download_priority_t> priorities(files.num_files(), lt::dont_download);
        for (std::size_t i = 0; i < count; ++i) {
            if (selected[i] < priorities.size())
                priorities[selected[i]] = lt::default_priority;
        }
        handle.prioritize_files(priorities);
        handle.unset_flags(lt::torrent_flags::upload_mode);
        return 0;
    } catch (const std::exception& exception) {
        copy_error(error, capacity, exception.what());
    } catch (...) {
        copy_error(error, capacity, "无法启用 BT 正文下载");
    }
    return -1;
}

int dw_bt_remove(void* session, void* torrent) noexcept {
    const std::unique_ptr<lt::torrent_handle> handle(static_cast<lt::torrent_handle*>(torrent));
    auto& owner = *static_cast<DownloadSession*>(session);
    try {
        const std::lock_guard<std::mutex> guard(owner.alerts_mutex);
        if (!handle->is_valid()) return 0;
        // 暂停通知发出时，libtorrent 已关闭该任务的文件句柄。
        handle->pause();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        bool paused = false;
        while (!paused && std::chrono::steady_clock::now() < deadline) {
            owner.session.wait_for_alert(std::chrono::milliseconds(100));
            paused = owner.collect_alerts(handle.get());
        }
        owner.session.remove_torrent(*handle);
        owner.tracker_failures.erase(*handle);
        owner.moves.erase(*handle);
        return paused ? 0 : 1;
    } catch (...) {
        return -1;
    }
}
}
