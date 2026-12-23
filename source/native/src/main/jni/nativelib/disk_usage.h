#ifndef NATIVELIB_DISK_USAGE_H
#define NATIVELIB_DISK_USAGE_H

#include <cstdint>
#include <cstdlib>
#include <ftw.h>
#include <limits.h>
#include <sys/stat.h>
#include <unordered_set>

namespace NativeNS {
    struct InodeKey {
        uint64_t dev;
        uint64_t ino;

        bool operator==(const InodeKey &other) const noexcept {
            return dev == other.dev && ino == other.ino;
        }
    };

    struct InodeKeyHash {
        size_t operator()(const InodeKey &key) const noexcept {
            uint64_t h1 = key.dev;
            uint64_t h2 = key.ino;
            return static_cast<size_t>(h1 ^ (h2 * 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2)));
        }
    };

    inline thread_local uint64_t total_size{0};
    inline thread_local std::unordered_set<InodeKey, InodeKeyHash> seen_inodes;

    inline int on_walking(const char * /*path*/, const struct stat *p_stat, int flag, struct FTW * /*ftwbuf*/) {
        // stat 失败（如权限不足、FTW_NS）时 p_stat 不可用，避免解引用空指针或未初始化数据。
        if (flag == FTW_NS || p_stat == nullptr) {
            return 0;
        }
        // 非目录且存在多个硬链接时按 (st_dev, st_ino) 去重，避免重复统计。
        if (!S_ISDIR(p_stat->st_mode) && p_stat->st_nlink > 1) {
            if (!seen_inodes.emplace(InodeKey{
                    static_cast<uint64_t>(p_stat->st_dev),
                    static_cast<uint64_t>(p_stat->st_ino),
            }).second) {
                return 0;
            }
        }
        // 按实际磁盘占用（512 字节块数）统计，避免稀疏文件 st_size 虚高；
        // 目录本身及软链接按其实际占用块数计入（与 du 一致），内部软链接由 FTW_PHYS 阻止跟随。
        if (p_stat->st_blocks > 0) {
            total_size += static_cast<uint64_t>(p_stat->st_blocks) * 512ULL;
        }
        return 0;
    }

    inline uint64_t calculate_disk_usage(const char *path) {
        if (path == nullptr || path[0] == '\0') {
            return 0;
        }
        total_size = 0;
        seen_inodes.clear();

        // 若根路径本身是指向目录的软链接（如 /sdcard），解引用根路径进入目标目录，
        // 同时保持 FTW_PHYS 不跟随目录树内部的软链接，避免循环或重复统计。
        const char *walk_path = path;
        char resolved[PATH_MAX];
        struct stat root_st{};
        if (lstat(path, &root_st) == 0 && S_ISLNK(root_st.st_mode)) {
            struct stat target_st{};
            if (stat(path, &target_st) == 0 && S_ISDIR(target_st.st_mode)) {
                if (realpath(path, resolved) != nullptr) {
                    walk_path = resolved;
                }
            }
        }

        nftw(walk_path, &on_walking, 64, FTW_PHYS);
        uint64_t result = total_size;
        seen_inodes.clear();
        return result;
    }
}

#endif // NATIVELIB_DISK_USAGE_H
