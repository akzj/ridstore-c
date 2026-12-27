#ifdef __linux__
#define _GNU_SOURCE
#endif
#include "engine/internal.h"
#include "engine/runtime.h"
#include "mapping/backend.h"
#include "storage/segment.h"
#include "base/codec.h"
#include "base/io.h"
#if defined(RSI_RADIX) || defined(RSI_LSM)
#include "mapping/runs.h"
#endif
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>

/* A backup contains only files reachable from the locked, audited root.
 * The marker binds the exact ordered byte stream, including active log length. */
typedef struct {
    uint64_t bytes, files;
    uint64_t hash;
} image;

/* FNV-1a avoids the fixed CRC32C residue of checksummed headers and
 * application pages. This detects accidental mixups, not forgery. */
static void digest(image *info, const void *data, size_t n) {
    const uint8_t *p = data;
    while (n--)
        info->hash = (info->hash ^ *p++) * UINT64_C(1099511628211);
}

static rs_result one(int src, int dest, const char *name, image *info) {
    if (!info) {
        unlinkat(dest, name, 0);
        return RS_OK;
    }
    int in = openat(src, name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
    if (in < 0)
        return RS_IO;
    struct stat st;
    rs_result e = fstat(in, &st) || !S_ISREG(st.st_mode) ? RS_IO : RS_OK;
    int out = -1;
    if (!e && dest >= 0) {
        out = openat(dest, name, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
        if (out < 0)
            e = RS_IO;
    }
    uint8_t buf[65536];
    if (!e) {
        digest(info, name, strlen(name) + 1);
        rsi_set64(buf, (uint64_t)st.st_size);
        digest(info, buf, 8);
    }
    for (off_t off = 0; !e && off < st.st_size;) {
        size_t n = st.st_size - off > (off_t)sizeof buf ? sizeof buf : (size_t)(st.st_size - off);
        e = rsi_transfer(in, buf, n, off, false);
        if (!e && out >= 0)
            e = rsi_transfer(out, buf, n, off, true);
        if (e)
            break;
        digest(info, buf, n);
        info->bytes += n;
        off += n;
    }
    if (out >= 0) {
        if (!e)
            e = rsi_flush(out);
        if (close(out) && !e)
            e = RS_IO;
    }
    close(in);
    info->files++;
    return e;
}
static rs_result files(rs_store *s, int dest, image *info) {
    if (info)
        *info = (image){.hash = UINT64_C(14695981039346656037)};
    rs_result e = one(s->dir, dest, "CURRENT", info);
    char name[32];
    for (uint32_t i = 0; !e && i < s->segments.count; i++) {
        rsi_segment_name(name, s->segments.entries[i].id);
        e = one(s->dir, dest, name, info);
    }
#if defined(RSI_RADIX) || defined(RSI_LSM)
    for (unsigned i = 0; !e && s->index.base.set && i < s->index.base.set->n; i++) {
        rsi_backend_name(name, s->index.base.set->files[i].gen);
        e = one(s->dir, dest, name, info);
    }
#else
    if (!e && s->index.base.generation) {
        rsi_backend_name(name, s->index.base.generation);
        e = one(s->dir, dest, name, info);
    }
#endif
    return e;
}
static rs_result marker(int dir, const uint8_t uuid[16], const image *info, bool write_mode) {
    uint8_t want[48] = "RIDBAK02", got[48];
    rsi_set64(want + 8, info->files);
    rsi_set64(want + 16, info->bytes);
    rsi_set64(want + 24, info->hash);
    memcpy(want + 32, uuid, 16);
    int mode = write_mode ? O_WRONLY | O_CREAT | O_EXCL : O_RDONLY;
    int fd = openat(dir, "BACKUP", O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | mode, 0600);
    if (fd < 0)
        return RS_IO;
    struct stat st;
    rs_result e = RS_OK;
    if (!write_mode) {
        if (fstat(fd, &st))
            e = RS_IO;
        else if (!S_ISREG(st.st_mode))
            e = RS_CORRUPT;
        else if (st.st_size == 32) {
            e = rsi_transfer(fd, got, 8, 0, false);
            if (!e)
                e = !memcmp(got, "RIDBAK01", 8) ? RS_INCOMPATIBLE : RS_CORRUPT;
        } else if (st.st_size != sizeof want)
            e = RS_CORRUPT;
    }
    if (!e)
        e = rsi_transfer(fd, write_mode ? want : got, sizeof want, 0, write_mode);
    if (!e && write_mode)
        e = rsi_flush(fd);
    if (!e && !write_mode && memcmp(want, got, sizeof want))
        e = RS_CORRUPT;
    if (close(fd) && !e)
        e = RS_IO;
    return e;
}
static int publish(const char *tmp, const char *dst) {
#ifdef __APPLE__
    return renamex_np(tmp, dst, RENAME_EXCL);
#elif defined(__linux__)
    return renameat2(AT_FDCWD, tmp, AT_FDCWD, dst, RENAME_NOREPLACE);
#else
    errno = ENOTSUP;
    return -1;
#endif
}
static rs_result copy_db(rs_store *s, const char *src, const char *dest, bool restore,
                         image *info) {
    char tmp[PATH_MAX], parent[PATH_MAX], base[PATH_MAX], root[PATH_MAX];
    if (!*dest || strlen(dest) >= sizeof parent ||
        snprintf(tmp, sizeof tmp, "%s.tmp.XXXXXX", dest) >= (int)sizeof tmp)
        return RS_INVALID;
    strcpy(parent, dest);
    char *slash = strrchr(parent, '/');
    if (!slash)
        strcpy(parent, ".");
    else if (!slash[1])
        return RS_INVALID;
    else
        slash[slash == parent] = 0;
    if (!realpath(parent, base) || !realpath(src, root))
        return RS_IO;
    size_t len = strlen(root);
    if (!strncmp(root, base, len) && (!base[len] || base[len] == '/'))
        return RS_INVALID;
    struct stat st;
    if (!lstat(dest, &st))
        return RS_BUSY;
    if (errno != ENOENT)
        return RS_IO;
    if (!mkdtemp(tmp))
        return RS_IO;
    int dir = open(tmp, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (dir < 0) {
        rmdir(tmp);
        return RS_IO;
    }
    rs_result e = files(s, dir, info);
    if (!e && restore)
        e = marker(s->dir, s->format.uuid, info, false);
    if (!e && !restore)
        e = marker(dir, s->format.uuid, info, true);
    if (!e)
        e = rsi_flush(dir);
    rs_store *check = NULL;
    if (!e)
        e = rsi_audit_open(tmp, &check);
    image actual = {0};
    if (!e)
        e = files(check, -1, &actual);
    if (!e &&
        (actual.bytes != info->bytes || actual.files != info->files || actual.hash != info->hash))
        e = RS_CORRUPT;
    if (!e && !restore)
        e = marker(dir, check->format.uuid, &actual, false);
    int up = openat(dir, "..", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (up < 0 && !e)
        e = RS_IO;
    if (!e && publish(tmp, dest))
        e = errno == EEXIST ? RS_BUSY : RS_IO;
    if (e) {
        files(s, dir, NULL);
        unlinkat(dir, "BACKUP", 0);
        rmdir(tmp);
    } else if (rsi_flush(up)) {
        fprintf(stderr, "Published, parent sync failed. Verify destination before retrying.\n");
        e = RS_UNKNOWN;
    }
    if (check)
        rsi_audit_close(check);
    if (up >= 0)
        close(up);
    close(dir);
    return e;
}
int main(int argc, char **argv) {
    bool restore = argc == 4 && !strcmp(argv[1], "restore");
    bool backup = argc == 4 && !strcmp(argv[1], "backup");
    if (!restore && !backup &&
        !(argc == 3 && (!strcmp(argv[1], "inspect") || !strcmp(argv[1], "verify")))) {
        fprintf(stderr,
                "usage: ridstore-tool verify|inspect DIR  or  backup|restore SOURCE DEST\n");
        return 2;
    }
    rs_store *s = NULL;
    rs_result e = rsi_audit_open(argv[2], &s);
    image info = {0};
    if (!e) {
        struct stat st;
        bool artifact = !fstatat(s->dir, "BACKUP", &st, AT_SYMLINK_NOFOLLOW);
        if (!artifact && errno != ENOENT)
            e = RS_IO;
        else if (artifact && !S_ISREG(st.st_mode))
            e = RS_CORRUPT;
        else if (backup || restore)
            e = restore == artifact ? copy_db(s, argv[2], argv[3], restore, &info)
                                    : RS_INCOMPATIBLE;
        else {
            e = files(s, -1, &info);
            if (!e && artifact)
                e = marker(s->dir, s->format.uuid, &info, false);
        }
        if (!e)
            printf("backend=%s generation=%" PRIu64 " commit_seq=%" PRIu64 " covered_seq=%" PRIu64
                   " segments=%u pages=%u files=%" PRIu64 " bytes=%" PRIu64 " fnv1a64=%016" PRIx64 "\n",
                   RSI_FORMAT_TAG, s->index.base.generation, s->index.seq, s->index.base.covered,
                   s->segments.count, s->index.base.pages, info.files, info.bytes, info.hash);
        rsi_audit_close(s);
    }
    if (e)
        fprintf(stderr, "%s failed (rs_result=%d)\n", argv[1], e);
    return e ? 1 : 0;
}
