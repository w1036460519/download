#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <algorithm>
#include <cstring>
#include <exception>
#include <limits>
#include <string>
#include <vector>

#include <libtorrent/load_torrent.hpp>
#include <libtorrent/magnet_uri.hpp>
#include <libtorrent/torrent_info.hpp>
#include <libtorrent/version.hpp>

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
};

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
        if (params.ti) {
#if LIBTORRENT_VERSION_NUM >= 20100
            const auto& files = params.ti->layout();
#else
            const auto& files = params.ti->files();
#endif
            result->files.reserve(files.num_files());
            for (int i = 0; i < files.num_files(); ++i) {
                const auto index = lt::file_index_t{i};
                if (files.pad_file_at(index)) continue;
                result->files.push_back({files.file_path(index), static_cast<std::uint64_t>(files.file_size(index)),
                                         static_cast<std::uint32_t>(i)});
            }
        }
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
}
