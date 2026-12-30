#include "thumbs.h"
#include "thumbdb.h"
#include "directory.h"
#include "logging.h"
#include "utils.h"
#include "platform.h"
#include "crypto.h"
#include "thread_pool.h"
#include "api_handlers.h"
#include "config.h"
#include "common.h"
#include "websocket.h"
#include "memcache.h"
atomic_int ffmpeg_active = ATOMIC_VAR_INIT(0);
#define THUMB_COMMAND_THREADS 1
#define WAL_DIR_NAME "wal"
#define WAL_CHUNK_FMT "chunk-%lld-%u-%u.wal"
static atomic_uint wal_chunk_seq = ATOMIC_VAR_INIT(0);
typedef struct {
    char input[PATH_MAX];
    char output[PATH_MAX];
    int scale;
    int q;
    int index;
    int total;
} thumb_job_t;
static void record_thumb_job_completion(const thumb_job_t* job);
static void run_thumb_job(thumb_job_t* job);
static void generate_thumb_inline_and_record(const char* input, const char* output, int scale, int q, int index, int total);
static int wal_read_entry(const char* chunk_path, char* key, size_t key_len, char* value, size_t value_len);
static void sleep_ms(int ms) { platform_sleep_ms(ms); }
static atomic_int thumb_workers_active = ATOMIC_VAR_INIT(0);

static void wait_for_thumb_workers(void) {
    while (atomic_load(&thumb_workers_active) > 0)
        sleep_ms(50);
}

static void build_wal_dir_path(const char* per_thumbs_root, char* wal_dir, size_t wal_dir_len) {
    if (!per_thumbs_root || !wal_dir || wal_dir_len == 0) return;
    snprintf(wal_dir, wal_dir_len, "%s" DIR_SEP_STR WAL_DIR_NAME, per_thumbs_root);
}

static int wal_write_entry(const char* per_thumbs_root, const char* key, const char* value) {
    if (!per_thumbs_root || !key) return -1;
    char wal_dir[PATH_MAX];
    wal_dir[0] = '\0';
    build_wal_dir_path(per_thumbs_root, wal_dir, sizeof(wal_dir));
    if (!is_dir(wal_dir)) platform_make_dir(wal_dir);
    diriter it2;
    if (dir_open(&it2, wal_dir)) {
        const char* we;
        char wpath[PATH_MAX];
        char wkey[PATH_MAX];
        char wval[PATH_MAX];
        while ((we = dir_next(&it2))) {
            if (!we || strcmp(we, ".") == 0 || strcmp(we, "..") == 0) continue;
            path_join(wpath, wal_dir, we);
            if (!is_file(wpath)) continue;
            if (wal_read_entry(wpath, wkey, sizeof(wkey), wval, sizeof(wval)) == 0) {
                if (strcmp(wkey, key) == 0) platform_file_delete(wpath);
            }
        }
        dir_close(&it2);
    }
    unsigned int seq = atomic_fetch_add(&wal_chunk_seq, 1);
    long long ts = (long long)time(NULL);
    char chunk_path[PATH_MAX];
    if (ts < 0) ts = 0;
    snprintf(chunk_path, sizeof(chunk_path), "%s" DIR_SEP_STR WAL_CHUNK_FMT, wal_dir, ts, seq, platform_get_pid());
    FILE* f = platform_fopen(chunk_path, "w");
    if (!f) return -1;
    const char* val_out = value ? value : "";
    fprintf(f, "%s\n%s\n", key, val_out);
    uint32_t crc;
    char crc_buf[512];
    snprintf(crc_buf, sizeof(crc_buf), "%s\n%s\n", key, val_out);
    crypto_crc32(crc_buf, strlen(crc_buf), &crc);
    fprintf(f, "CRC32:%08X\n", crc);
    fflush(f);
    platform_fsync(fileno(f));
    fclose(f);
    return 0;
}

static int wal_read_entry(const char* chunk_path, char* key, size_t key_len, char* value, size_t value_len) {
    if (!chunk_path || !key || key_len == 0 || !value || value_len == 0) return -1;
    FILE* f = platform_fopen(chunk_path, "r");
    if (!f) return -1;
    if (!fgets(key, key_len, f)) { fclose(f); return -1; }
    size_t key_end = strcspn(key, "\r\n");
    key[key_end] = '\0';
    if (!fgets(value, value_len, f)) {
        value[0] = '\0';
        fclose(f);
        return 0;
    }
    size_t val_end = strcspn(value, "\r\n");
    value[val_end] = '\0';
    fclose(f);
    return 0;
}

static thread_mutex_t wal_process_mutex;
static atomic_flag wal_process_mutex_once = ATOMIC_FLAG_INIT;

static void process_wal_chunks_impl(const char* per_thumbs_root) {
    if (!per_thumbs_root) return;
    char wal_dir[PATH_MAX];
    wal_dir[0] = '\0';
    build_wal_dir_path(per_thumbs_root, wal_dir, sizeof(wal_dir));
    if (!is_dir(wal_dir)) return;
    char per_db[PATH_MAX];
    snprintf(per_db, sizeof(per_db), "%s" DIR_SEP_STR "thumbs.tdb", per_thumbs_root);
    thumbdb_instance_t* tdb = thumbdb_open_for_dir(per_db);
    if (!tdb) return;
    diriter it;
    if (!dir_open(&it, wal_dir)) return;
    const char* entry;
    char chunk_path[PATH_MAX];
    char key[PATH_MAX];
    char value[PATH_MAX];
    size_t map_cap = 64; size_t map_count = 0;
    char** map_keys = calloc(map_cap, sizeof(char*));
    char** map_paths = calloc(map_cap, sizeof(char*));
    long* map_mtimes = calloc(map_cap, sizeof(long));
    if (!map_keys || !map_paths || !map_mtimes) {
        if (map_keys) free(map_keys);
        if (map_paths) free(map_paths);
        if (map_mtimes) free(map_mtimes);
        dir_close(&it);
        return;
    }
    while ((entry = dir_next(&it))) {
        if (!entry || strcmp(entry, "") == 0) continue;
        if (strcmp(entry, ".") == 0 || strcmp(entry, "..") == 0) continue;
        path_join(chunk_path, wal_dir, entry);
        if (!is_file(chunk_path)) continue;
        if (wal_read_entry(chunk_path, key, sizeof(key), value, sizeof(value)) != 0) continue;
        struct stat st; if (platform_stat(chunk_path, &st) != 0) continue;
        long mtime = (long)st.st_mtime;
        size_t mi = 0; for (; mi < map_count; ++mi) { if (strcmp(map_keys[mi], key) == 0) break; }
        if (mi < map_count) {
            if (mtime > map_mtimes[mi]) {
                free(map_paths[mi]); map_paths[mi] = strdup(chunk_path); map_mtimes[mi] = mtime;
            }
        } else {
            if (map_count + 1 > map_cap) {
                size_t nc = map_cap * 2;
                char** nk = realloc(map_keys, nc * sizeof(char*));
                char** np = realloc(map_paths, nc * sizeof(char*));
                long* nm = realloc(map_mtimes, nc * sizeof(long));
                if (!nk || !np || !nm) break;
                map_keys = nk; map_paths = np; map_mtimes = nm; map_cap = nc;
            }
            map_keys[map_count] = strdup(key);
            map_paths[map_count] = strdup(chunk_path);
            map_mtimes[map_count] = mtime;
            map_count++;
        }
    }
    dir_close(&it);

    for (size_t ik = 0; ik < map_count; ++ik) {
        if (!map_paths[ik]) continue;
        const char* chosen_chunk = map_paths[ik];
        if (!is_file(chosen_chunk)) continue;
        if (wal_read_entry(chosen_chunk, key, sizeof(key), value, sizeof(value)) != 0) continue;
        int crc_ok = 0;
        {
            FILE* cf = platform_fopen(chosen_chunk, "r");
            if (cf) {
                char cline[PATH_MAX];
                while (fgets(cline, sizeof(cline), cf)) {
                    if (strncmp(cline, "CRC32:", 6) == 0) {
                        char payload[PATH_MAX * 2];
                        snprintf(payload, sizeof(payload), "%s\n%s\n", key, value);
                        uint32_t calc_crc, stored_crc;
                        crypto_crc32(payload, strlen(payload), &calc_crc);
                        stored_crc = (uint32_t)strtoul(cline + 6, NULL, 16);
                        crc_ok = (calc_crc == stored_crc);
                        break;
                    }
                }
                fclose(cf);
            }
        }
        if (!crc_ok) {
            LOG_WARN("process_wal_chunks: WAL chunk %s failed CRC32 validation, deleting", chosen_chunk);
            platform_file_delete(chosen_chunk);
            continue;
        }
        int committed = 0;
        int is_delete = (strcmp(value, "__DELETE__") == 0);
        for (int attempt = 0; attempt < 20; ++attempt) {
            if (thumbdb_tx_begin(tdb) != 0) { sleep_ms(5); continue; }
            if (is_delete) {
                if (thumbdb_delete(tdb, key) == 0) {
                    if (thumbdb_tx_commit(tdb) == 0) {
                        if (is_file(chosen_chunk)) platform_file_delete(chosen_chunk);
                        LOG_INFO("process_wal_chunks: committed WAL delete chunk %s for key=%s", chosen_chunk, key);
                        committed = 1;
                    } else { thumbdb_tx_abort(tdb); }
                    break;
                }
            } else {
                if (thumbdb_set(tdb, key, value) == 0) {
                    if (thumbdb_tx_commit(tdb) == 0) {
                        if (is_file(chosen_chunk)) platform_file_delete(chosen_chunk);
                        LOG_INFO("process_wal_chunks: committed WAL chunk %s for key=%s", chosen_chunk, key);
                        thumbdb_request_compaction(tdb);
                        committed = 1;
                    } else { thumbdb_tx_abort(tdb); }
                    break;
                }
            }
            thumbdb_tx_abort(tdb);
            sleep_ms(5);
        }
        if (!committed) LOG_WARN("process_wal_chunks: failed to commit WAL chunk %s", chosen_chunk);
    }

    for (size_t ik = 0; ik < map_count; ++ik) { free(map_keys[ik]); free(map_paths[ik]); }
    free(map_keys); free(map_paths); free(map_mtimes);
}

static void process_wal_chunks(const char* per_thumbs_root) {
    if (!per_thumbs_root) return;
    if (!atomic_flag_test_and_set(&wal_process_mutex_once))
        thread_mutex_init(&wal_process_mutex);
    thread_mutex_lock(&wal_process_mutex);
    process_wal_chunks_impl(per_thumbs_root);
    thread_mutex_unlock(&wal_process_mutex);
}

static int execute_command_with_limits(const char* cmd, const char* out_log, int timeout, int uses_ffmpeg) {
    int ret;
    if (!cmd) return -1;

    size_t cmdlen = strlen(cmd);
    if (cmdlen == 0 || cmdlen > 4096) {
        LOG_ERROR("execute_command_with_limits: refusing to execute invalid or overly long command (len=%zu)", cmdlen);
        return -1;
    }

    for (size_t i = 0; i < cmdlen; ++i) {
        unsigned char c = (unsigned char)cmd[i];
        if (c < 32 || c > 126) {
            LOG_ERROR("execute_command_with_limits: rejecting command with non-printable char at index %zu", i);
            return -1;
        }
        switch (c) {
        case ';': case '&': case '|': case '`':
        case '$': case '>': case '<': case '!':
        case '{': case '}':
        case '\'':
            LOG_ERROR("execute_command_with_limits: rejecting potentially unsafe command character '%c'", c);
            return -1;
        }
    }

    if (uses_ffmpeg) {
        while (atomic_load(&ffmpeg_active) >= MAX_FFMPEG)
            sleep_ms(50);
        atomic_fetch_add(&ffmpeg_active, 1);
        const char* final_out = out_log ? out_log : platform_devnull();
        platform_record_command(cmd);
        LOG_DEBUG("execute_command_with_limits: executing: %s", cmd);
        ret = platform_run_command_redirect(cmd, final_out, timeout);
        LOG_DEBUG("execute_command_with_limits: command rc=%d cmd=%s", ret, cmd);
        atomic_fetch_sub(&ffmpeg_active, 1);
    }
    else {
        platform_record_command(cmd);
        ret = platform_run_command_redirect(cmd, out_log ? out_log : platform_devnull(), timeout);
        LOG_DEBUG("execute_command_with_limits: command rc=%d cmd=%s", ret, cmd);
    }

    return ret;
}

static int generate_thumb_c(const char* input, const char* output, int scale, int q, int index, int total);

static void build_ffmpeg_extract_jpg_cmd(char* dst, size_t dstlen, const char* in_esc, const char* tmp_esc, int scale) {
    if (!dst || dstlen == 0)return;
    snprintf(dst, dstlen, "ffmpeg -y -threads %d -i %s -vf \"scale=%d:-1\" -vframes 1 -f image2 -c:v mjpeg %s", THUMB_COMMAND_THREADS, in_esc, scale, tmp_esc);
    LOG_DEBUG("FFmpeg Extract CMD: %s", dst);
}

static void build_ffmpeg_thumb_cmd(char* dst, size_t dstlen, const char* in_esc, int scale, int q, int to_webp, int add_format_rgb, const char* out_esc) {
    if (!dst || dstlen == 0)return;
    if (to_webp) {
        if (add_format_rgb)
            snprintf(dst, dstlen, "ffmpeg -y -threads %d -i %s -vf \"scale=%d:-1,format=rgb24\" -vframes 1 -q:v %d -c:v libwebp %s", THUMB_COMMAND_THREADS, in_esc, scale, q, out_esc);
        else
            snprintf(dst, dstlen, "ffmpeg -y -threads %d -i %s -vf \"scale=%d:-1\" -vframes 1 -q:v %d -c:v libwebp %s", THUMB_COMMAND_THREADS, in_esc, scale, q, out_esc);
    }
    else
        snprintf(dst, dstlen, "ffmpeg -y -threads %d -i %s -vf \"scale=%d:-1,format=rgb24\" -vframes 1 -q:v %d %s", THUMB_COMMAND_THREADS, in_esc, scale, q, out_esc);
    LOG_DEBUG("FFmpeg Thumb CMD: %s", dst);
}

static int is_path_safe(const char* path) {
    if (!path) return 0;
    for (size_t i = 0; path[i]; ++i) {
        unsigned char c = (unsigned char)path[i];
        if (c == '\n' || c == '\r') return 0;
        if (c < 32) return 0;
    }
    return 1;
}

static void strip_trailing_sep(char* p) {
    if (!p) return;
    size_t len = strlen(p);
    while (len > 0 && (p[len - 1] == '/' || p[len - 1] == '\\')) {
        p[--len] = '\0';
    }
}
void thumbname_to_base_local(const char* name, char* base, size_t base_len) {
    base[0] = '\0';
    if (!name || !base || base_len == 0) return;
    const char* p = strstr(name, "-small.");
    if (p) {
        size_t bl = (size_t)(p - name);
        if (bl >= base_len) bl = base_len - 1;
        memcpy(base, name, bl);
        base[bl] = '\0';
        return;
    }
    p = strstr(name, "-large.");
    if (p) {
        size_t bl = (size_t)(p - name);
        if (bl >= base_len) bl = base_len - 1;
        memcpy(base, name, bl);
        base[bl] = '\0';
        return;
    }
    strncpy(base, name, base_len - 1);
    base[base_len - 1] = '\0';
}
static void get_parent_dir(const char* path, char* out, size_t outlen) {
    if (!path || !out || outlen == 0) return;
    char tmp[PATH_MAX];
    strncpy(tmp, path, sizeof(tmp) - 1);
    tmp[sizeof(tmp) - 1] = '\0';
    normalize_path(tmp);
    strip_trailing_sep(tmp);
    char* s1 = strrchr(tmp, '/');
    char* s2 = strrchr(tmp, '\\');
    char* last = NULL;
    if (s1 && s2) last = (s1 > s2) ? s1 : s2;
    else if (s1) last = s1;
    else if (s2) last = s2;
    if (last) {
        size_t blen = (size_t)(last - tmp);
        if (blen >= outlen) blen = outlen - 1;
        memcpy(out, tmp, blen);
        out[blen] = '\0';
    }
    else {
        if (outlen > 1) {
            out[0] = '.'; out[1] = '\0';
        } else if (outlen > 0) {
            out[0] = '\0';
        }
    }
}
static int is_animated_webp(const char* path) {
    if (!path) return 0;

    FILE* f = platform_fopen(path, "rb");
    if (!f) return 0;

    unsigned char hdr[30];
    if (fread(hdr, 1, sizeof(hdr), f) < 30) { fclose(f); return 0; }

    if (memcmp(hdr, "RIFF", 4) || memcmp(hdr + 8, "WEBP", 4)) { fclose(f); return 0; }

    unsigned char* chunk = hdr + 12;
    char t[5];
    memcpy(t, chunk, 4);
    t[4] = 0;
    if (!memcmp(t, "VP8X", 4)) {
        unsigned char flags = 0;
        if (fseek(f, 20, SEEK_SET) != 0) { fclose(f); return 0; }
        if (fread(&flags, 1, 1, f) != 1) { fclose(f); return 0; }
        fclose(f);
        return (flags & 0x02) ? 1 : 0;
    }

    fclose(f);
    return 0;
}
static int output_is_webp(const char* path) {
    if (!path) return 0;
    const char* dot = strrchr(path, '.');
    if (!dot) return 0;
    return (ascii_stricmp(dot, ".webp") == 0) ? 1 : 0;
}
void make_safe_dir_name_from(const char* dir, char* out, size_t outlen) {
    if (!dir || !out || outlen == 0) return;

    char tmp[PATH_MAX];
    strncpy(tmp, dir, sizeof(tmp) - 1);
    tmp[sizeof(tmp) - 1] = '\0';
    normalize_path(tmp);
    strip_trailing_sep(tmp);

    int to_lower = 1;

    size_t si = 0;
    bool last_was_dash = false;

    for (size_t ii = 0; tmp[ii] && si < outlen - 1; ++ii) {
        unsigned char uc = (unsigned char)tmp[ii];
        char ch = (char)uc;
        if (ch == '/' || ch == '\\' || !isalnum(uc)) {
            if (!last_was_dash && si < outlen - 1) {
                out[si++] = '-';
                last_was_dash = true;
            }
        }
        else {
            if (to_lower) ch = (char)tolower(uc);
            out[si++] = ch;
            last_was_dash = false;
        }
    }
    while (si > 0 && out[si - 1] == '-') si--;
    out[si] = '\0';
}
static void record_thumb_job_completion(const thumb_job_t* job) {
    if (!job) return;
    const char* bn = strrchr(job->output, DIR_SEP);
    if (bn) bn = bn + 1;
    else bn = job->output;
    char base_key[PATH_MAX];
    thumbname_to_base_local(bn, base_key, sizeof(base_key));
    char normalized_input[PATH_MAX];
    strncpy(normalized_input, job->input, sizeof(normalized_input) - 1);
    normalized_input[sizeof(normalized_input) - 1] = '\0';
    normalize_path(normalized_input);
    char per_thumbs_root[PATH_MAX];
    per_thumbs_root[0] = '\0';
    get_parent_dir(job->output, per_thumbs_root, sizeof(per_thumbs_root));
    if (wal_write_entry(per_thumbs_root, base_key, normalized_input) == 0) {
        LOG_DEBUG("record_thumb_job_completion: queued WAL %s -> %s", base_key, normalized_input);
    } else {
        LOG_WARN("record_thumb_job_completion: failed to write WAL entry for %s", job->input);
    }

    process_wal_chunks(per_thumbs_root);
    char per_db[PATH_MAX];
    snprintf(per_db, sizeof(per_db), "%s" DIR_SEP_STR "thumbs.tdb", per_thumbs_root);
    thumbdb_instance_t* tdb = thumbdb_find_instance(per_db);
    if (!tdb) {
        LOG_WARN("record_thumb_job_completion: thumbdb instance unavailable for %s", per_db);
    }
    else {
        char committed_key[PATH_MAX];
        if (thumbdb_find_for_media(tdb, normalized_input, committed_key, sizeof(committed_key)) != 0)
            LOG_WARN("record_thumb_job_completion: WAL entry was not committed for %s", normalized_input);
        thumbdb_request_compaction(tdb);
        if (thumbdb_perform_requested_compaction(tdb) < 0)
            LOG_WARN("record_thumb_job_completion: compaction failed for %s", per_db);
    }
    char parent[PATH_MAX];
    parent[0] = '\0';
    get_parent_dir(job->input, parent, sizeof(parent));

    char relurl[PATH_MAX];
    relurl[0] = '\0';
    size_t gf_count = 0;
    char** gfolders = get_gallery_folders(&gf_count);
    for (size_t gi = 0; gi < gf_count && !relurl[0]; ++gi) {
        char folder_real[PATH_MAX];
        if (!real_path(gfolders[gi], folder_real)) continue;
        normalize_path(folder_real);
        size_t flen = strlen(folder_real);
        char folder_prefix[PATH_MAX];
        strncpy(folder_prefix, normalized_input, flen);
        folder_prefix[flen] = '\0';
        if (ascii_stricmp(folder_prefix, folder_real) == 0 &&
            (normalized_input[flen] == '\0' || normalized_input[flen] == '/' || normalized_input[flen] == '\\')) {
            const char* rel = normalized_input + flen;
            if (*rel == '/' || *rel == '\\') rel++;
            strncpy(relurl, rel, sizeof(relurl) - 1);
            relurl[sizeof(relurl) - 1] = '\0';
            for (char* p = relurl; *p; p++) {
                if (*p == '\\') *p = '/';
            }
        }
    }

    char media_url[PATH_MAX];
    if (relurl[0]) {
        snprintf(media_url, sizeof(media_url), "/images/%s", relurl);
    } else {
        strncpy(media_url, job->input, sizeof(media_url) - 1);
        media_url[sizeof(media_url) - 1] = '\0';
    }

    char thumb_url[PATH_MAX];
    thumb_url[0] = '\0';
    {
        char safe_dir_name[PATH_MAX];
        make_safe_dir_name_from(parent[0] ? parent : ".", safe_dir_name, sizeof(safe_dir_name));
        snprintf(thumb_url, sizeof(thumb_url), "/images/thumbs/%s/%s", safe_dir_name, bn);
    }

    char safe_topic[PATH_MAX];
    safe_topic[0] = '\0';
    if (relurl[0]) {
        const char* last_slash = strrchr(relurl, '/');
        if (last_slash && last_slash > relurl) {
            size_t parent_len = (size_t)(last_slash - relurl);
            if (parent_len >= sizeof(safe_topic)) parent_len = sizeof(safe_topic) - 1;
            memcpy(safe_topic, relurl, parent_len);
            safe_topic[parent_len] = '\0';
        }
    }

    LOG_DEBUG("record_thumb_job_completion: input=%s relurl=%s topic=%s parent=%s", normalized_input,
        relurl, safe_topic, parent);

    uint8_t digest[MD5_DIGEST_LENGTH];
    char md5hex[MD5_DIGEST_LENGTH * 2 + 1];
    md5hex[0] = '\0';
    if (crypto_md5_file(job->input, digest) == 0) {
        for (size_t di = 0; di < MD5_DIGEST_LENGTH; ++di)
            snprintf(md5hex + (di * 2), 3, "%02x", digest[di]);
    }

    char msg[1024];
    int r = snprintf(msg, sizeof(msg), "{\"type\":\"thumb_ready\",\"media\":\"%s\",\"thumb\":\"%s\",\"thumbUrl\":\"%s\",\"gallery\":\"%s\",\"hash\":\"%s\"}", media_url, bn, thumb_url, safe_topic, md5hex);
    if (r > 0) websocket_broadcast_topic(safe_topic[0] ? safe_topic : NULL, msg);
}
static void run_thumb_job(thumb_job_t* job) {
    if (!job) return;
    if (generate_thumb_c(job->input, job->output, job->scale, job->q, job->index, job->total) == 0)
        record_thumb_job_completion(job);
    else
        LOG_WARN("[%d/%d] Thumbnail generation failed; skipping WAL and thumb_ready for %s",
            job->index, job->total, job->input);
    {
        char inflight_key[PATH_MAX + 16];
        snprintf(inflight_key, sizeof(inflight_key), "thumbjob:%s", job->output);
        mc_del(inflight_key);
    }
}
static void generate_thumb_inline_and_record(const char* input, const char* output, int scale, int q, int index, int total) {
    thumb_job_t temp;
    memset(&temp, 0, sizeof(temp));
    strncpy(temp.input, input, PATH_MAX - 1);
    temp.input[PATH_MAX - 1] = '\0';
    strncpy(temp.output, output, PATH_MAX - 1);
    temp.output[PATH_MAX - 1] = '\0';
    temp.scale = scale;
    temp.q = q;
    temp.index = index;
    temp.total = total;
    run_thumb_job(&temp);
}
void get_thumb_rel_names(const char* full_path, const char* filename, char* small_rel, size_t small_len, char* large_rel, size_t large_len) {
    char key[64];
    key[0] = '\0';

    uint8_t digest[MD5_DIGEST_LENGTH];
    char md5hex[MD5_DIGEST_LENGTH * 2 + 1];
    md5hex[0] = '\0';

    if (crypto_md5_file(full_path, digest) == 0) {
        for (size_t di = 0; di < MD5_DIGEST_LENGTH; ++di)
            snprintf(md5hex + (di * 2), 3, "%02x", digest[di]);
    }

    if (md5hex[0] != '\0') {
        snprintf(small_rel, small_len, "%s-small.jpg", md5hex);
        snprintf(large_rel, large_len, "%s-large.jpg", md5hex);
        return;
    }

    const char* fname = filename ? filename : full_path;
    const char* dot = strrchr(fname, '.');
    char base_name[PATH_MAX];
    char ext_in[64];
    char ext_out[64];

    if (dot) {
        size_t blen = (size_t)(dot - fname);
        if (blen >= sizeof(base_name)) blen = sizeof(base_name) - 1;
        memcpy(base_name, fname, blen);
        base_name[blen] = '\0';

        size_t elen = strlen(dot + 1);
        if (elen >= sizeof(ext_in)) elen = sizeof(ext_in) - 1;
        memcpy(ext_in, dot + 1, elen);
        ext_in[elen] = '\0';
    }
    else {
        strncpy(base_name, fname, sizeof(base_name) - 1);
        base_name[sizeof(base_name) - 1] = '\0';
        strncpy(ext_in, "jpg", sizeof(ext_in) - 1);
        ext_in[sizeof(ext_in) - 1] = '\0';
    }

    if (ascii_stricmp(ext_in, "webp") == 0) {
        strncpy(ext_out, "webp", sizeof(ext_out) - 1);
        ext_out[sizeof(ext_out) - 1] = '\0';
    }
    else {
        strncpy(ext_out, "jpg", sizeof(ext_out) - 1);
        ext_out[sizeof(ext_out) - 1] = '\0';
    }

    snprintf(small_rel, small_len, "%s-small.%s", base_name, ext_out);
    snprintf(large_rel, large_len, "%s-large.%s", base_name, ext_out);
}
void get_thumb_rel_names_quick(const char* full_path, const char* filename, char* small_rel, size_t small_len, char* large_rel, size_t large_len) {
    const char* fname = filename ? filename : full_path;
    const char* dot = strrchr(fname, '.');
    char base_name[PATH_MAX];
    char ext_in[64];
    char ext_out[64];
    if (dot) {
        size_t blen = (size_t)(dot - fname);
        if (blen >= sizeof(base_name)) blen = sizeof(base_name) - 1;
        memcpy(base_name, fname, blen);
        base_name[blen] = '\0';
        size_t elen = strlen(dot + 1);
        if (elen >= sizeof(ext_in)) elen = sizeof(ext_in) - 1;
        memcpy(ext_in, dot + 1, elen);
        ext_in[elen] = '\0';
    }
    else {
        strncpy(base_name, fname, sizeof(base_name) - 1);
        base_name[sizeof(base_name) - 1] = '\0';
        strncpy(ext_in, "jpg", sizeof(ext_in) - 1);
        ext_in[sizeof(ext_in) - 1] = '\0';
    }
    if (ascii_stricmp(ext_in, "webp") == 0) strncpy(ext_out, "webp", sizeof(ext_out) - 1);
    else strncpy(ext_out, "jpg", sizeof(ext_out) - 1);
    ext_out[sizeof(ext_out) - 1] = '\0';
    snprintf(small_rel, small_len, "%s-small.%s", base_name, ext_out);
    snprintf(large_rel, large_len, "%s-large.%s", base_name, ext_out);
}
void make_thumb_fs_paths(const char* media_full, const char* filename, char* small_fs_out, size_t small_fs_out_len, char* large_fs_out, size_t large_fs_out_len) {
    char small_rel[PATH_MAX];
    char large_rel[PATH_MAX];

    get_thumb_rel_names(media_full, filename, small_rel, sizeof(small_rel), large_rel, sizeof(large_rel));

    char thumbs_root[PATH_MAX];
    get_thumbs_root(thumbs_root, sizeof(thumbs_root));

    char parent[PATH_MAX];
    get_parent_dir(media_full, parent, sizeof(parent));

    char safe_dir_name[PATH_MAX];
    make_safe_dir_name_from(parent, safe_dir_name, sizeof(safe_dir_name));

    char per_thumbs_root[PATH_MAX];
    snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);

    if (!is_dir(per_thumbs_root))
        platform_make_dir(per_thumbs_root);

    if (small_fs_out && small_fs_out_len > 0)
        snprintf(small_fs_out, small_fs_out_len, "%s" DIR_SEP_STR "%s", per_thumbs_root, small_rel);

    if (large_fs_out && large_fs_out_len > 0)
        snprintf(large_fs_out, large_fs_out_len, "%s" DIR_SEP_STR "%s", per_thumbs_root, large_rel);
}
const char* get_file_ext(const char* path) {
    const char* dot = strrchr(path, '.');
    return dot ? dot + 1 : "";
}
const char* get_ffprobe_cmd_for_ext(const char* ext) {
    if (!ext || ext[0] == '\0') return NULL;
    static const char* video_exts[] = {
        "mp4", "mov", "webm", "mkv", "avi", NULL
    };
    for (size_t i = 0; video_exts[i]; ++i) {
        if (ascii_stricmp(ext, video_exts[i]) == 0) {
            return "ffprobe -nostdin -hwaccel none -v error -select_streams v:0 -show_entries stream=codec_name -of default=noprint_wrappers=1:nokey=1 %s";
        }
    }
    return NULL;
}
int is_decodable(const char* path) {
    if (!is_path_safe(path)) return 0;
    const char* ext = get_file_ext(path);
    const char* format_cmd = get_ffprobe_cmd_for_ext(ext);
    if (!format_cmd) {
        static const char* image_exts[] = {
            "jpg", "jpeg", "png", "gif", "webp", NULL
        };
        for (size_t i = 0; image_exts[i]; ++i) {
            if (ascii_stricmp(ext, image_exts[i]) == 0) return 1;
        }
        return 0;
    }
    char esc_path[PATH_MAX * 2];
    platform_escape_path_for_cmd(path, esc_path, sizeof(esc_path));
    char cmd[PATH_MAX * 3];
    snprintf(cmd, sizeof(cmd), format_cmd, esc_path);
    FILE* f = platform_popen_direct(cmd, "r");
    if (!f) return 0;
    char buf[64];
    int ok = 0;
    if (fgets(buf, sizeof(buf), f)) ok = 1;
    int status = platform_pclose_direct(f);
    return ok && status == 0;
}

int is_valid_media(const char* path) {
    struct stat st;
    if (platform_stat(path, &st) != 0) return 0;
    if (!is_path_safe(path)) return 0;
    const char* name = path;
    const char* dot = strrchr(name, '.');
    if (!dot) return 0;
    if (has_ext(name, IMAGE_EXTS) || has_ext(name, VIDEO_EXTS)) return 1;
    return 0;
}
int is_newer(const char* src, const char* dst) {
    struct stat s, d;
    if (platform_stat(src, &s) != 0) return 0;
    if (platform_stat(dst, &d) != 0) return 1;
    return s.st_mtime > d.st_mtime;
}

static int run_thumb_command(const char* media_path, int index, int total, const char* label, const char* cmd, int timeout_seconds, int uses_ffmpeg, const char* log_path) {
    if (!cmd) return -1;
    int rc = execute_command_with_limits(cmd, log_path, timeout_seconds, uses_ffmpeg);
    if (rc == 0) {
        if (log_path) platform_file_delete(log_path);
        LOG_INFO("[%d/%d] %s succeeded for %s", index, total, label, media_path ? media_path : "(unknown)");
        return 0;
    }
    if (log_path) {
        LOG_WARN("[%d/%d] %s failed rc=%d log=%s", index, total, label, rc, log_path);
    }
    else {
        LOG_WARN("[%d/%d] %s failed rc=%d", index, total, label, rc);
    }
    return rc;
}

static int generate_thumb_c(const char* input, const char* output, int scale, int q, int index, int total) {
    LOG_DEBUG("generate_thumb_c: enter input=%s output=%s scale=%d q=%d index=%d total=%d", input ? input : "(null)", output ? output : "(null)", scale, q, index, total);

    if (!is_path_safe(input)) {
        LOG_WARN("[%d/%d] Invalid path (unsafe): %s", index, total, input);
        return -1;
    }
    if (!is_valid_media(input)) {
        LOG_WARN("[%d/%d] Invalid media (stat/size) or not present: %s", index, total, input);
        return -1;
    }

    LOG_DEBUG("[%d/%d] Processing: %s", index, total, input);

    char in_path[PATH_MAX], out_path[PATH_MAX];
    strncpy(in_path, input, PATH_MAX - 1); in_path[PATH_MAX - 1] = '\0';
    strncpy(out_path, output, PATH_MAX - 1); out_path[PATH_MAX - 1] = '\0';
    normalize_path(in_path); normalize_path(out_path);

    const char* ext = strrchr(in_path, '.');
    bool input_is_animated_webp = false;
    if (ext && ascii_stricmp(ext, ".webp") == 0) {
        input_is_animated_webp = is_animated_webp(in_path);
    }

    char in_path_with_frame[PATH_MAX];
    if (ext && ascii_stricmp(ext, ".gif") == 0) {
        snprintf(in_path_with_frame, sizeof(in_path_with_frame), "%s[0]", in_path);
    }
    else {
        strncpy(in_path_with_frame, in_path, sizeof(in_path_with_frame) - 1);
        in_path_with_frame[sizeof(in_path_with_frame) - 1] = '\0';
    }

    char esc_in[PATH_MAX * 2], esc_out[PATH_MAX * 2];
    esc_in[0] = '\0'; esc_out[0] = '\0';
    platform_escape_path_for_cmd(in_path, esc_in, sizeof(esc_in));
    platform_escape_path_for_cmd(out_path, esc_out, sizeof(esc_out));

    char esc_in_with_frame[PATH_MAX * 2];
    esc_in_with_frame[0] = '\0';
    platform_escape_path_for_cmd(in_path_with_frame, esc_in_with_frame, sizeof(esc_in_with_frame));

    bool is_video = false;
    if (ext) {
        static const char* video_exts[] = { "mp4", "mov", "webm", "mkv", "avi", "m4v", "mpg", "mpeg", NULL };
        for (size_t i = 0; video_exts[i]; ++i) {
            if (ascii_stricmp(ext + 1, video_exts[i]) == 0) {
                is_video = true;
                break;
            }
        }
    }

    if (is_video || input_is_animated_webp) {
        snprintf(in_path_with_frame, sizeof(in_path_with_frame), "%s[0]", in_path);
        platform_escape_path_for_cmd(in_path_with_frame, esc_in_with_frame, sizeof(esc_in_with_frame));
    }

    LOG_DEBUG("generate_thumb_c: ext=%s input_is_animated_webp=%d is_video=%d", ext ? ext : "(null)", input_is_animated_webp ? 1 : 0, is_video ? 1 : 0);

    if (ext && ascii_stricmp(ext, ".webp") == 0) {
        if (input_is_animated_webp) {
            char tmp_jpg[PATH_MAX];
            snprintf(tmp_jpg, sizeof(tmp_jpg), "%s.tmp.jpg", out_path);
            char esc_tmp[PATH_MAX * 2];
            esc_tmp[0] = '\0';
            platform_escape_path_for_cmd(tmp_jpg, esc_tmp, sizeof(esc_tmp));

            char extract_cmd[1024];
            build_ffmpeg_extract_jpg_cmd(extract_cmd, sizeof(extract_cmd), esc_in, esc_tmp, scale);
            LOG_DEBUG("generate_thumb_c: executing animated webp extraction cmd: %s", extract_cmd);
            if (run_thumb_command(in_path, index, total, "ffmpeg webp extraction", extract_cmd, 30, 1, NULL) == 0) {
                char convert_cmd[PATH_MAX * 3];
                build_ffmpeg_thumb_cmd(convert_cmd, sizeof(convert_cmd), esc_tmp, scale, q,
                    output_is_webp(out_path) ? 1 : 0, 1, esc_out);
                LOG_DEBUG("generate_thumb_c: executing animated webp conversion cmd: %s", convert_cmd);
                if (run_thumb_command(in_path, index, total, "animated webp conversion", convert_cmd, 20, 1, NULL) == 0) {
                    platform_file_delete(tmp_jpg);
                    return platform_stat(out_path, &(struct stat){0}) == 0 ? 0 : -1;
                }
                platform_file_delete(tmp_jpg);
            }
            else {
                platform_file_delete(tmp_jpg);
            }
        }

        char ffmpeg_cmd[1024];
        build_ffmpeg_thumb_cmd(ffmpeg_cmd, sizeof(ffmpeg_cmd), esc_in_with_frame, scale, q, 1, 1, esc_out);
        LOG_DEBUG("generate_thumb_c: executing final webp ffmpeg cmd: %s", ffmpeg_cmd);
        if (run_thumb_command(in_path, index, total, "webp ffmpeg", ffmpeg_cmd, 20, 1, NULL) == 0)
            return platform_stat(out_path, &(struct stat){0}) == 0 ? 0 : -1;

        char ffmpeg_log[PATH_MAX];
        snprintf(ffmpeg_log, sizeof(ffmpeg_log), "%s.ffmpeg.log", out_path);
        LOG_DEBUG("generate_thumb_c: retrying final webp ffmpeg cmd: %s", ffmpeg_cmd);
        if (run_thumb_command(in_path, index, total, "webp ffmpeg retry", ffmpeg_cmd, 20, 1, ffmpeg_log) == 0)
            return platform_stat(out_path, &(struct stat){0}) == 0 ? 0 : -1;
        return -1;
    }

    if (is_video) {
        char tmp_jpg[PATH_MAX];
        snprintf(tmp_jpg, sizeof(tmp_jpg), "%s.tmp.jpg", out_path);
        char esc_tmp[PATH_MAX * 2];
        esc_tmp[0] = '\0';
        platform_escape_path_for_cmd(tmp_jpg, esc_tmp, sizeof(esc_tmp));

        char extract_cmd[1024];
        build_ffmpeg_extract_jpg_cmd(extract_cmd, sizeof(extract_cmd), esc_in, esc_tmp, scale);
        LOG_DEBUG("generate_thumb_c: executing video extraction cmd: %s", extract_cmd);
        if (run_thumb_command(in_path, index, total, "video frame extraction", extract_cmd, 60, 1, NULL) == 0) {
            char convert_cmd[1024];
            build_ffmpeg_thumb_cmd(convert_cmd, sizeof(convert_cmd), esc_tmp, scale, q,
                output_is_webp(out_path) ? 1 : 0, 1, esc_out);
            LOG_DEBUG("generate_thumb_c: executing video conversion cmd: %s", convert_cmd);
            if (run_thumb_command(in_path, index, total, "video conversion", convert_cmd, 20, 1, NULL) == 0) {
                platform_file_delete(tmp_jpg);
                return platform_stat(out_path, &(struct stat){0}) == 0 ? 0 : -1;
            }
            platform_file_delete(tmp_jpg);
        }
        else {
            platform_file_delete(tmp_jpg);
        }
    }

    char final_cmd[2048];
    if (input_is_animated_webp) {
        int to_webp = output_is_webp(out_path) ? 1 : 0;
        int add_rgb = (ext && (ascii_stricmp(ext, ".gif") == 0 || ascii_stricmp(ext, ".png") == 0)) ? 1 : 0;
        build_ffmpeg_thumb_cmd(final_cmd, sizeof(final_cmd), esc_in, scale, q, to_webp, add_rgb, esc_out);
        LOG_DEBUG("generate_thumb_c: executing final ffmpeg cmd: %s", final_cmd);
        int ffmpeg_rc = run_thumb_command(in_path, index, total, "final ffmpeg", final_cmd, 30, 1, NULL);
        struct stat generated_stat;
        if (ffmpeg_rc != 0 || platform_stat(out_path, &generated_stat) != 0) {
            build_ffmpeg_thumb_cmd(final_cmd, sizeof(final_cmd), esc_in_with_frame, scale, q,
                output_is_webp(out_path) ? 1 : 0, 1, esc_out);
            LOG_DEBUG("generate_thumb_c: ffmpeg failed, executing ffmpeg fallback cmd: %s", final_cmd);
            run_thumb_command(in_path, index, total, "ffmpeg fallback", final_cmd, 30, 1, NULL);
        }
    }
    else {
        build_ffmpeg_thumb_cmd(final_cmd, sizeof(final_cmd), esc_in_with_frame, scale, q,
            output_is_webp(out_path) ? 1 : 0, 1, esc_out);
        LOG_DEBUG("generate_thumb_c: executing final ffmpeg cmd: %s", final_cmd);
        run_thumb_command(in_path, index, total, "final ffmpeg", final_cmd, 30, 1, NULL);
    }
    return platform_stat(out_path, &(struct stat){0}) == 0 ? 0 : -1;
}
int dir_has_missing_thumbs_common(const char* dir, int videos_only, int shallow) {
    LOG_DEBUG("dir_has_missing_thumbs%s: scanning %s (videos_only=%d)",
        shallow ? "_shallow" : "", dir, videos_only);

    diriter it;
    if (!dir_open(&it, dir)) {
        LOG_DEBUG("dir_has_missing_thumbs%s: failed to open %s",
            shallow ? "_shallow" : "", dir);
        return 0;
    }

    const char* name;
    int checked = 0;

    while ((name = dir_next(&it))) {
        if (!strcmp(name, ".") || !strcmp(name, "..") || !strcmp(name, "thumbs"))
            continue;

        char full[PATH_MAX];
        path_join(full, dir, name);

        if (!shallow && is_dir(full)) {
            if (strcmp(name, "thumbs") == 0) continue;
            if (dir_has_missing_thumbs_common(full, videos_only, shallow)) {
                dir_close(&it);
                return 1;
            }
            continue;
        }

        if (shallow && is_dir(full)) continue;

        if (!(has_ext(name, IMAGE_EXTS) || has_ext(name, VIDEO_EXTS))) continue;
        if (videos_only && !has_ext(name, VIDEO_EXTS)) continue;

        char small_rel[PATH_MAX];
        char large_rel[PATH_MAX];
        get_thumb_rel_names(full, name, small_rel, sizeof(small_rel), large_rel, sizeof(large_rel));

        char thumbs_root[PATH_MAX];
        get_thumbs_root(thumbs_root, sizeof(thumbs_root));

        char safe_dir_name[PATH_MAX];
        make_safe_dir_name_from(dir, safe_dir_name, sizeof(safe_dir_name));

        char per_thumbs_root[PATH_MAX];
        snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);

        char small_fs[PATH_MAX];
        char large_fs[PATH_MAX];
        snprintf(small_fs, sizeof(small_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, small_rel);
        snprintf(large_fs, sizeof(large_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, large_rel);

        LOG_DEBUG("dir_has_missing_thumbs%s: checking media=%s small=%s large=%s",
            shallow ? "_shallow" : "", full, small_fs, large_fs);

        int small_exists = is_file(small_fs);
        int large_exists = is_file(large_fs);

        struct stat st_media, st_small, st_large;
        int media_stat = platform_stat(full, &st_media);
        int small_stat = platform_stat(small_fs, &st_small);
        int large_stat = platform_stat(large_fs, &st_large);

        if (!small_exists) {
            dir_close(&it);
            return 1;
        }
        if (media_stat == 0 && small_stat == 0 && st_small.st_mtime < st_media.st_mtime) {
            dir_close(&it);
            return 1;
        }
        if (!large_exists) {
            dir_close(&it);
            return 1;
        }
        if (media_stat == 0 && large_stat == 0 && st_large.st_mtime < st_media.st_mtime) {
            dir_close(&it);
            return 1;
        }

        checked++;
        if (shallow && checked >= MAX_SHALLOW_CHECK) {
            LOG_DEBUG("dir_has_missing_thumbs_shallow: reached max checks (%d) for %s",
                MAX_SHALLOW_CHECK, dir);
            dir_close(&it);
            return 1;
        }
    }

    dir_close(&it);
    LOG_DEBUG("dir_has_missing_thumbs%s: no missing thumbs found in %s",
        shallow ? "_shallow" : "", dir);
    return 0;
}
int dir_has_missing_thumbs(const char* dir, int videos_only) {
    return dir_has_missing_thumbs_common(dir, videos_only, 0);
}
int dir_has_missing_thumbs_shallow(const char* dir, int videos_only) {
    return dir_has_missing_thumbs_common(dir, videos_only, 1);
}
typedef struct watcher_node {
    char dir[PATH_MAX];
    int scheduled;
    struct watcher_node* next;
} watcher_node_t;
static watcher_node_t* watcher_head = NULL;
static thread_mutex_t watcher_mutex;
static atomic_flag watcher_mutex_once = ATOMIC_FLAG_INIT;

typedef struct running_node {
    char dir[PATH_MAX];
    struct running_node* next;
} running_node_t;
static running_node_t* running_head = NULL;
static thread_mutex_t running_mutex;
static atomic_flag running_mutex_once = ATOMIC_FLAG_INIT;
typedef struct warn_node {
    char dir[PATH_MAX];
    time_t last_log;
    struct warn_node* next;
} warn_node_t;
static warn_node_t* warn_head = NULL;
static thread_mutex_t warn_mutex;
static atomic_flag warn_mutex_once = ATOMIC_FLAG_INIT;

#ifndef LOG_SUPPRESS_SECONDS
#define LOG_SUPPRESS_SECONDS 60
#endif

static void warn_maybe_log_already_running(const char* dir) {
    if (!dir) return;
    if (!atomic_flag_test_and_set(&warn_mutex_once))
        thread_mutex_init(&warn_mutex);
    time_t now = time(NULL);
    thread_mutex_lock(&warn_mutex);
        warn_node_t* cur = warn_head;
        while (cur) {
            if (strcmp(cur->dir, dir) == 0) break;
            cur = cur->next;
        }
        if (!cur) {
            cur = malloc(sizeof(warn_node_t));
            if (cur) {
                strncpy(cur->dir, dir, PATH_MAX - 1);
                cur->dir[PATH_MAX - 1] = '\0';
                cur->last_log = 0;
                cur->next = warn_head;
                warn_head = cur;
            }
        }
        if (cur) {
            if (now - cur->last_log >= LOG_SUPPRESS_SECONDS) {
                char tmpd[PATH_MAX]; strncpy(tmpd, dir, sizeof(tmpd) - 1); tmpd[sizeof(tmpd) - 1] = '\0'; strip_trailing_sep(tmpd);
                LOG_INFO("Thumbnail generation already running for: %s", tmpd);
                cur->last_log = now;
            }
        }
        thread_mutex_unlock(&warn_mutex);
}
static void remove_watcher_node(const char* dir) {
    thread_mutex_lock(&watcher_mutex);
    watcher_node_t* prev = NULL;
    watcher_node_t* cur = watcher_head;
    while (cur) {
        if (strcmp(cur->dir, dir) == 0) {
            if (prev) prev->next = cur->next;
            else watcher_head = cur->next;
            free(cur);
            break;
        }
        prev = cur;
        cur = cur->next;
    }
    thread_mutex_unlock(&watcher_mutex);
}
static int sweep_deleted_media_records(const char* dir) {
    if (!dir || !is_dir(dir)) return 0;
    char dir_real[PATH_MAX];
    const char* dir_used = dir;
    if (real_path(dir, dir_real)) dir_used = dir_real;
    char thumbs_root[PATH_MAX];
    get_thumbs_root(thumbs_root, sizeof(thumbs_root));
    char safe_dir_name[PATH_MAX];
    make_safe_dir_name_from(dir_used, safe_dir_name, sizeof(safe_dir_name));
    char thumbs_path[PATH_MAX];
    snprintf(thumbs_path, sizeof(thumbs_path), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
    if (!is_dir(thumbs_path)) return 0;
    char per_db[PATH_MAX];
    snprintf(per_db, sizeof(per_db), "%s" DIR_SEP_STR "thumbs.tdb", thumbs_path);
    thumbdb_instance_t* tdb = thumbdb_find_instance(per_db);
    if (!tdb) tdb = thumbdb_open_for_dir(per_db);
    if (!tdb) {
        LOG_WARN("sweep_deleted_media_records: could not open DB %s", per_db);
        return 0;
    }
    int removed = thumbdb_sweep_missing_media(tdb);
    if (removed > 0) {
        LOG_INFO("sweep_deleted_media_records: tombstoned %d stale record(s) for %s", removed, dir);
        thumbdb_sweep_orphans(tdb);
        thumbdb_compact(tdb);
    }
    return removed;
}

static void thumb_watcher_cb(const char* dir) {
    if (!dir) return;
    thread_mutex_lock(&watcher_mutex);
    watcher_node_t* cur = watcher_head;
    while (cur) {
        if (strcmp(cur->dir, dir) == 0) break;
        cur = cur->next;
    }

    if (!cur) {
        thread_mutex_unlock(&watcher_mutex);
        start_background_thumb_generation(dir);
        return;
    }

    if (cur->scheduled) {
        thread_mutex_unlock(&watcher_mutex);
        return;
    }

    cur->scheduled = 1;
    thread_mutex_unlock(&watcher_mutex);

    {
        progress_t quick_prog;
        memset(&quick_prog, 0, sizeof(quick_prog));

        char thumbs_root[PATH_MAX];
        get_thumbs_root(thumbs_root, sizeof(thumbs_root));
        if (!is_dir(thumbs_root)) platform_make_dir(thumbs_root);

        char safe_dir_name[PATH_MAX];
        make_safe_dir_name_from(dir, safe_dir_name, sizeof(safe_dir_name));
        char per_thumbs_root[PATH_MAX];
        snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
        if (!is_dir(per_thumbs_root)) platform_make_dir(per_thumbs_root);

        LOG_DEBUG("thumb_watcher_cb: checking for missing thumbnails in %s", dir);
        count_media_in_dir(dir, &quick_prog);

        diriter tit;
        if (dir_open(&tit, per_thumbs_root)) {
            const char* tname;
            while ((tname = dir_next(&tit))) {
                if (!tname || strcmp(tname, ".") == 0 || strcmp(tname, "..") == 0) continue;
                if (!strstr(tname, "-small.") && !strstr(tname, "-large.")) continue;
                char base_key[PATH_MAX];
                thumbname_to_base_local(tname, base_key, sizeof(base_key));
                if (!base_key[0]) continue;
                char thumb_full[PATH_MAX];
                path_join(thumb_full, per_thumbs_root, tname);
                char media_file[PATH_MAX];
                if (base_key[0] == DIR_SEP) {
                    strncpy(media_file, base_key, sizeof(media_file) - 1);
                } else {
                    path_join(media_file, dir, base_key);
                }
                media_file[sizeof(media_file) - 1] = '\0';
                if (!is_file(media_file)) {
                    if (is_file(thumb_full)) {
                        platform_file_delete(thumb_full);
                        LOG_INFO("thumb_watcher_cb: deleted orphan thumb %s (media missing: %s)", thumb_full, media_file);
                    }
                }
            }
            dir_close(&tit);
        }

        sweep_deleted_media_records(dir);

        diriter it;
        if (dir_open(&it, dir)) {
            const char* name;
            while ((name = dir_next(&it))) {
                if (!strcmp(name, ".") || !strcmp(name, "..") || !strcmp(name, "thumbs")) continue;
                char full[PATH_MAX];
                path_join(full, dir, name);
                if (!is_file(full)) continue;
                if (!(has_ext(name, IMAGE_EXTS) || has_ext(name, VIDEO_EXTS))) continue;

                char thumb_small_rel[PATH_MAX], thumb_large_rel[PATH_MAX];
                get_thumb_rel_names(full, name, thumb_small_rel, sizeof(thumb_small_rel), thumb_large_rel, sizeof(thumb_large_rel));
                char thumb_small[PATH_MAX], thumb_large[PATH_MAX];
                snprintf(thumb_small, sizeof(thumb_small), "%s" DIR_SEP_STR "%s", per_thumbs_root, thumb_small_rel);
                snprintf(thumb_large, sizeof(thumb_large), "%s" DIR_SEP_STR "%s", per_thumbs_root, thumb_large_rel);

                struct stat st_media, st_small, st_large;
                int need_small = 0, need_large = 0;
                if (platform_stat(full, &st_media) == 0) {
                    if (!is_file(thumb_small) || platform_stat(thumb_small, &st_small) != 0 || st_small.st_mtime < st_media.st_mtime)
                        need_small = 1;
                    if (!is_file(thumb_large) || platform_stat(thumb_large, &st_large) != 0 || st_large.st_mtime < st_media.st_mtime)
                        need_large = 1;
                } else {
                    need_small = !is_file(thumb_small);
                    need_large = !is_file(thumb_large);
                }

                if (need_small) {
                    schedule_or_generate_thumb(full, thumb_small, &quick_prog, THUMB_SMALL_SCALE, THUMB_SMALL_QUALITY);
                }

                if (need_large) {
                    schedule_or_generate_thumb(full, thumb_large, &quick_prog, THUMB_LARGE_SCALE, THUMB_LARGE_QUALITY);
                }
            }
            dir_close(&it);
        }

    }

    char* dcopy = strdup(dir);
    if (!dcopy) {
        thread_mutex_lock(&watcher_mutex);
        cur->scheduled = 0;
        thread_mutex_unlock(&watcher_mutex);
        return;
    }

    if (thread_create_detached((void* (*)(void*))debounce_generation_thread, (void*)dcopy) != 0) {
        LOG_ERROR("Failed to spawn debounced generation thread for %s", dir);
        free(dcopy);
        thread_mutex_lock(&watcher_mutex);
        cur->scheduled = 0;
        thread_mutex_unlock(&watcher_mutex);
        return;
    }
}

static void* debounce_generation_thread(void* args) {
    char* dcopy = (char*)args;
    if (!dcopy) {
        return NULL;
    }

    platform_sleep_ms(DEBOUNCE_MS);
    start_background_thumb_generation(dcopy);
    thread_mutex_lock(&watcher_mutex);
    watcher_node_t* cur = watcher_head;
    while (cur) {
        if (strcmp(cur->dir, dcopy) == 0) {
            cur->scheduled = 0;
            break;
        }
        cur = cur->next;
    }
    thread_mutex_unlock(&watcher_mutex);
    free(dcopy);

    return NULL;
}

static void* thumbnail_generation_thread(void* args) {
    thread_args_t* thread_args = (thread_args_t*)args;
    char dir_path[PATH_MAX];
    strncpy(dir_path, thread_args->dir_path, PATH_MAX - 1);
    dir_path[PATH_MAX - 1] = '\0';
    free(args);
    strip_trailing_sep(dir_path);
    LOG_INFO("Background thumbnail generation starting for: %s", dir_path);
    run_thumb_generation(dir_path);
    strip_trailing_sep(dir_path);
    LOG_INFO("Background thumbnail generation finished for: %s", dir_path);

    if (!atomic_flag_test_and_set(&running_mutex_once))
        thread_mutex_init(&running_mutex);
    thread_mutex_lock(&running_mutex);
        running_node_t* prev = NULL;
        running_node_t* cur = running_head;
        while (cur) {
            if (strcmp(cur->dir, dir_path) == 0) {
                if (prev) prev->next = cur->next; else running_head = cur->next;
                free(cur);
                break;
            }
            prev = cur;
            cur = cur->next;
        }
        thread_mutex_unlock(&running_mutex);
    return NULL;
}

static void* thumb_job_thread(void* args) {
    if (!args) return NULL;
    thumb_job_t* job = (thumb_job_t*)args;
    LOG_DEBUG("thumb_job_thread: starting generation for %s -> %s", job->input, job->output);
    run_thumb_job(job);
    LOG_DEBUG("thumb_job_thread: broadcasting and finishing for %s", job->input);
    free(job);
    atomic_fetch_sub(&thumb_workers_active, 1);
    return NULL;
}
static void* thumb_maintenance_thread(void* args) {
    int interval = args ? *((int*)args) : 300;
    int ival = interval;
    free(args);
    for (;;) {
        platform_sleep_ms(1000 * ival);
        LOG_INFO("Periodic thumb maintenance: running migration and orphan cleanup");

        size_t gf_count = 0;
        char** gfolders = get_gallery_folders(&gf_count);
        if (gf_count == 0) continue;

        for (size_t gi = 0; gi < gf_count; ++gi) {
            char* gallery = gfolders[gi];
            char thumbs_root[PATH_MAX];
            get_thumbs_root(thumbs_root, sizeof(thumbs_root));
            char safe_dir_name[PATH_MAX];
            make_safe_dir_name_from(gallery, safe_dir_name, sizeof(safe_dir_name));
            char per_thumbs_root[PATH_MAX];
            snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
            if (!is_dir(per_thumbs_root)) platform_make_dir(per_thumbs_root);

            sweep_deleted_media_records(gallery);
            clean_orphan_thumbs(gallery, NULL);
            start_background_thumb_generation(gallery);
        }

        {
            size_t gf_count2 = 0;
            char** gfolders2 = get_gallery_folders(&gf_count2);
            for (size_t gi2 = 0; gi2 < gf_count2; ++gi2) {
                char thumbs_root2[PATH_MAX]; get_thumbs_root(thumbs_root2, sizeof(thumbs_root2));
                char safe_dir_name2[PATH_MAX]; make_safe_dir_name_from(gfolders2[gi2], safe_dir_name2, sizeof(safe_dir_name2));
                char per_thumbs_root2[PATH_MAX]; snprintf(per_thumbs_root2, sizeof(per_thumbs_root2), "%s" DIR_SEP_STR "%s", thumbs_root2, safe_dir_name2);
                char per_db2[PATH_MAX]; snprintf(per_db2, sizeof(per_db2), "%s" DIR_SEP_STR "thumbs.tdb", per_thumbs_root2);
                thumbdb_instance_t* tdb2 = thumbdb_find_instance(per_db2);
                if (tdb2) {
                    if (thumbdb_perform_requested_compaction(tdb2) == 0)
                        thumbdb_compact(tdb2);
                }
            }
        }
    }
    return NULL;
}
void start_periodic_thumb_maintenance(int interval_seconds) {
    int* arg = malloc(sizeof(int));
    if (!arg) {
        LOG_ERROR("Failed to allocate interval argument for thumb maintenance thread");
        return;
    }
    *arg = interval_seconds > 0 ? interval_seconds : 300;
    thread_create_detached((void* (*)(void*))thumb_maintenance_thread, arg);
}

static thread_mutex_t wal_processor_mutex;
static atomic_flag wal_processor_mutex_once = ATOMIC_FLAG_INIT;
static int wal_processor_started = 0;

static void* wal_processor_thread(void* args) {
    int interval = args ? *((int*)args) : 10;
    free(args);
    for (;;) {
        platform_sleep_ms(1000 * ((interval > 0) ? interval : 10));
        size_t gf_count = 0;
        char** gfolders = get_gallery_folders(&gf_count);
        if (!gfolders || gf_count == 0) continue;
        for (size_t gi = 0; gi < gf_count; ++gi) {
            char* gallery = gfolders[gi];
            if (!gallery) continue;
            char thumbs_root[PATH_MAX]; get_thumbs_root(thumbs_root, sizeof(thumbs_root));
            char safe_dir_name[PATH_MAX]; make_safe_dir_name_from(gallery, safe_dir_name, sizeof(safe_dir_name));
            char per_thumbs_root[PATH_MAX]; snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
            if (!is_dir(per_thumbs_root)) continue;
            process_wal_chunks(per_thumbs_root);
            {
                char per_db2[PATH_MAX]; snprintf(per_db2, sizeof(per_db2), "%s" DIR_SEP_STR "thumbs.tdb", per_thumbs_root);
                thumbdb_instance_t* tdb2 = thumbdb_find_instance(per_db2);
                if (tdb2) thumbdb_perform_requested_compaction(tdb2);
            }
        }
    }
    return NULL;
}

void start_wal_processing_thread(int interval_seconds) {
    if (!atomic_flag_test_and_set(&wal_processor_mutex_once))
        thread_mutex_init(&wal_processor_mutex);
    thread_mutex_lock(&wal_processor_mutex);
    if (wal_processor_started) { thread_mutex_unlock(&wal_processor_mutex); return; }
    wal_processor_started = 1;
    thread_mutex_unlock(&wal_processor_mutex);
    int* arg = malloc(sizeof(int));
    if (!arg) return;
    *arg = interval_seconds > 0 ? interval_seconds : 10;
    thread_create_detached((void* (*)(void*))wal_processor_thread, arg);
}
void start_auto_thumb_watcher(const char* dir_path) {
    if (!dir_path) return;
    if (!atomic_flag_test_and_set(&watcher_mutex_once))
        thread_mutex_init(&watcher_mutex);
    
    thread_mutex_lock(&watcher_mutex);
    watcher_node_t* cur = watcher_head;
    while (cur) {
        if (strcmp(cur->dir, dir_path) == 0) {
            thread_mutex_unlock(&watcher_mutex);
            return;
        }
        cur = cur->next;
    }

    watcher_node_t* node = malloc(sizeof(watcher_node_t));
    if (!node) {
        thread_mutex_unlock(&watcher_mutex);
        LOG_ERROR("Failed to allocate watcher node for directory %s", dir_path);
        return;
    }

    strncpy(node->dir, dir_path, PATH_MAX - 1);
    node->dir[PATH_MAX - 1] = '\0';
    node->next = watcher_head;
    watcher_head = node;
    node->scheduled = 0;
    thread_mutex_unlock(&watcher_mutex);

    if (platform_start_dir_watcher(dir_path, thumb_watcher_cb) != 0) {
        LOG_ERROR("Failed to create watcher for %s", dir_path);
        remove_watcher_node(dir_path);
    }
}
void run_thumb_generation(const char* dir) {
    progress_t prog;
    memset(&prog, 0, sizeof(prog));

    char dir_real[PATH_MAX];
    const char* dir_used = dir;
    if (real_path(dir, dir_real))
        dir_used = dir_real;

    char thumbs_root[PATH_MAX];
    get_thumbs_root(thumbs_root, sizeof(thumbs_root));
    if (!is_dir(thumbs_root))
        platform_make_dir(thumbs_root);

    char safe_dir_name[PATH_MAX];
    make_safe_dir_name_from(dir_used, safe_dir_name, sizeof(safe_dir_name));

    char per_thumbs_root[PATH_MAX];
    snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
    if (!is_dir(per_thumbs_root))
        platform_make_dir(per_thumbs_root);

    strncpy(prog.thumbs_dir, per_thumbs_root, PATH_MAX - 1);
    prog.thumbs_dir[PATH_MAX - 1] = '\0';

    char lock_path[PATH_MAX];
    snprintf(lock_path, sizeof(lock_path), "%s" DIR_SEP_STR ".thumbs.lock", per_thumbs_root);
    
    if (is_file(lock_path)) {
        FILE* lf = platform_fopen(lock_path, "r");
        if (lf) {
            int owner_pid = 0;
            if (fscanf(lf, "%d", &owner_pid) == 1 && owner_pid == platform_get_pid()) {
                fclose(lf);
                LOG_DEBUG("run_thumb_generation: lock already acquired by us %s", lock_path);
                goto skip_lock_creation;
            }
            fclose(lf);
        }
    }
    
    int lock_ret = platform_create_lockfile_exclusive(lock_path);

    if (lock_ret == 1) {
        struct stat st;
        if (platform_stat(lock_path, &st) == 0) {
            time_t now = time(NULL);
            int owner_pid = 0;
            FILE* lf = platform_fopen(lock_path, "r");
            if (lf) {
                if (fscanf(lf, "%d", &owner_pid) != 1)
                    owner_pid = 0;
                fclose(lf);
            }

            int owner_alive = 0;
            if (owner_pid > 0)
                owner_alive = platform_pid_is_running(owner_pid);

            if (!owner_alive) {
                LOG_WARN("Lockfile %s owned by dead PID %d or unreadable; removing", lock_path, owner_pid);
                platform_file_delete(lock_path);
                lock_ret = platform_create_lockfile_exclusive(lock_path);
            }
            else if (now > st.st_mtime && (now - st.st_mtime) > STALE_LOCK_SECONDS) {
                LOG_WARN("Stale lock file detected %s age=%llds (owner pid %d still alive), removing",
                    lock_path, (long long)(now - st.st_mtime), owner_pid);
                platform_file_delete(lock_path);
                lock_ret = platform_create_lockfile_exclusive(lock_path);
            }
        }
    }

    if (lock_ret == 1) {
        LOG_DEBUG("Thumbnail generation already running for: %s", dir);
        return;
    }

    if (lock_ret != 0) {
        LOG_WARN("Failed to create lock file %s", lock_path);
        return;
    }

    LOG_DEBUG("run_thumb_generation: acquired lock %s", lock_path);
    
    skip_lock_creation:

    char per_db[PATH_MAX];
    snprintf(per_db, sizeof(per_db), "%s" DIR_SEP_STR "thumbs.tdb", per_thumbs_root);
    thumbdb_instance_t* tdb = thumbdb_open_for_dir(per_db);
    if (!tdb) {
        LOG_WARN("run_thumb_generation: thumbdb_open_for_dir failed for %s for dir=%s", per_db, dir);
    }
    else {
        LOG_DEBUG("run_thumb_generation: opened DB %s for dir=%s", per_db, dir);
        process_wal_chunks(per_thumbs_root);
    }

    count_media_in_dir(dir_used, &prog);
    {
        char dir_used_clean[PATH_MAX]; strncpy(dir_used_clean, dir_used, sizeof(dir_used_clean) - 1); dir_used_clean[sizeof(dir_used_clean) - 1] = '\0';
        strip_trailing_sep(dir_used_clean);
        LOG_INFO("Found %zu media files in %s", prog.total_files, dir_used_clean);
    }
    LOG_DEBUG("run_thumb_generation: calling ensure_thumbs_in_dir for %s (found %zu)", dir_used, prog.total_files);

    ensure_thumbs_in_dir(dir_used, &prog);
    wait_for_thumb_workers();
    process_wal_chunks(per_thumbs_root);
    LOG_DEBUG("run_thumb_generation: ensure_thumbs_in_dir completed, processed %zu files", prog.processed_files);

    clean_orphan_thumbs(dir_used, &prog);
    LOG_DEBUG("run_thumb_generation: clean_orphan_thumbs completed");

    sweep_deleted_media_records(dir_used);
    LOG_DEBUG("run_thumb_generation: sweep_deleted_media_records completed");

    print_skips(&prog);
    LOG_DEBUG("run_thumb_generation: print_skips completed");

    LOG_DEBUG("run_thumb_generation: starting final database processing");
    thumbdb_sweep_orphans(tdb);
    if (thumbdb_perform_requested_compaction(tdb) == 0)
        thumbdb_compact(tdb);
    LOG_DEBUG("run_thumb_generation: final database processing completed");

    platform_file_delete(lock_path);
    LOG_DEBUG("run_thumb_generation: released lock %s", lock_path);
}
bool check_thumb_exists(const char* media_path, char* thumb_path, size_t thumb_path_len) {
    char small_rel[PATH_MAX];
    char large_rel[PATH_MAX];
    char dirbuf[PATH_MAX];
    char filename[PATH_MAX];

    strncpy(dirbuf, media_path, PATH_MAX - 1);
    dirbuf[PATH_MAX - 1] = '\0';

    char* last_slash = strrchr(dirbuf, '/');
    char* last_bslash = strrchr(dirbuf, '\\');
    char* last = NULL;

    if (last_slash && last_bslash)
        last = (last_slash > last_bslash) ? last_slash : last_bslash;
    else if (last_slash)
        last = last_slash;
    else if (last_bslash)
        last = last_bslash;

    if (last) {
        strncpy(filename, last + 1, PATH_MAX - 1);
        filename[PATH_MAX - 1] = '\0';
        *last = '\0';
    }
    else {
        strncpy(filename, dirbuf, PATH_MAX - 1);
        filename[PATH_MAX - 1] = '\0';
        dirbuf[0] = '.';
        dirbuf[1] = '\0';
    }

    get_thumb_rel_names_quick(media_path, filename, small_rel, sizeof(small_rel), large_rel, sizeof(large_rel));

    char thumbs_root[PATH_MAX];
    get_thumbs_root(thumbs_root, sizeof(thumbs_root));

    char safe_dir_name[PATH_MAX];
    safe_dir_name[0] = '\0';
    make_safe_dir_name_from(dirbuf, safe_dir_name, sizeof(safe_dir_name));

    char per_thumbs_root[PATH_MAX];
    snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);

    char small_fs[PATH_MAX];
    char large_fs[PATH_MAX];
    snprintf(small_fs, sizeof(small_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, small_rel);
    snprintf(large_fs, sizeof(large_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, large_rel);

    if (is_file(small_fs)) {
        if (thumb_path_len > 0)
            snprintf(thumb_path, thumb_path_len, "%s", small_rel);
        return true;
    }

    if (is_file(large_fs)) {
        if (thumb_path_len > 0)
            snprintf(thumb_path, thumb_path_len, "%s", large_rel);
        return true;
    }

    char found_key[PATH_MAX]; found_key[0] = '\0';
    {
        char per_db[PATH_MAX]; snprintf(per_db, sizeof(per_db), "%s" DIR_SEP_STR "thumbs.tdb", per_thumbs_root);
        thumbdb_instance_t* tdb = thumbdb_find_instance(per_db);
        if (tdb && thumbdb_find_for_media(tdb, media_path, found_key, sizeof(found_key)) == 0 && found_key[0]) {
            char candidate[PATH_MAX];
            static const char* const small_suffixes[] = { "-small.jpg", "-small.webp" };
            static const char* const large_suffixes[] = { "-large.jpg", "-large.webp" };
            if (strstr(found_key, "-small.") || strstr(found_key, "-large.")) {
                if (thumb_path_len > 0)
                    snprintf(thumb_path, thumb_path_len, "%s", found_key);
                return true;
            }
            for (size_t si = 0; si < sizeof(small_suffixes) / sizeof(small_suffixes[0]); ++si) {
                snprintf(candidate, sizeof(candidate), "%s%s", found_key, small_suffixes[si]);
                char candidate_fs[PATH_MAX];
                snprintf(candidate_fs, sizeof(candidate_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, candidate);
                if (is_file(candidate_fs)) {
                    if (thumb_path_len > 0)
                        snprintf(thumb_path, thumb_path_len, "%s", candidate);
                    return true;
                }
            }
            for (size_t li = 0; li < sizeof(large_suffixes) / sizeof(large_suffixes[0]); ++li) {
                snprintf(candidate, sizeof(candidate), "%s%s", found_key, large_suffixes[li]);
                char candidate_fs[PATH_MAX];
                snprintf(candidate_fs, sizeof(candidate_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, candidate);
                if (is_file(candidate_fs)) {
                    if (thumb_path_len > 0)
                        snprintf(thumb_path, thumb_path_len, "%s", candidate);
                    return true;
                }
            }
        }
    }

    if (thumb_path_len > 0) {
        snprintf(thumb_path, thumb_path_len, "%s", small_rel);
    }

    return false;
}
static thread_mutex_t bg_generation_mutex;
static atomic_flag bg_generation_mutex_once = ATOMIC_FLAG_INIT;

void start_background_thumb_generation(const char* dir_path) {
    if (!dir_path) return;
    if (!atomic_flag_test_and_set(&bg_generation_mutex_once))
        thread_mutex_init(&bg_generation_mutex);
    thread_mutex_lock(&bg_generation_mutex);
    LOG_DEBUG("start_background_thumb_generation: checking for missing thumbs (shallow) in %s", dir_path);
    if (!dir_has_missing_thumbs_shallow(dir_path, 0)) {
        LOG_DEBUG("No missing thumbnails (shallow) for: %s", dir_path);
        thread_mutex_unlock(&bg_generation_mutex);
        start_auto_thumb_watcher(dir_path);
        return;
    }

    char thumbs_root[PATH_MAX];
    get_thumbs_root(thumbs_root, sizeof(thumbs_root));
    if (!is_dir(thumbs_root)) platform_make_dir(thumbs_root);

    char safe_dir_name[PATH_MAX];
    make_safe_dir_name_from(dir_path, safe_dir_name, sizeof(safe_dir_name));

    char per_thumbs_root[PATH_MAX];
    snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
    if (!is_dir(per_thumbs_root)) platform_make_dir(per_thumbs_root);

    char lock_path[PATH_MAX];
    snprintf(lock_path, sizeof(lock_path), "%s" DIR_SEP_STR ".thumbs.lock", per_thumbs_root);

    int lock_ret = platform_create_lockfile_exclusive(lock_path);
    if (lock_ret == 1) {
        struct stat st;
        if (platform_stat(lock_path, &st) == 0) {
            time_t now = time(NULL);
            int owner_pid = 0;
            FILE* lf = platform_fopen(lock_path, "r");
            if (lf) {
                if (fscanf(lf, "%d", &owner_pid) != 1)
                    owner_pid = 0;
                fclose(lf);
            }

            int owner_alive = 0;
            if (owner_pid > 0) owner_alive = platform_pid_is_running(owner_pid);

            if (owner_alive) {
                if (now > st.st_mtime && (now - st.st_mtime) > STALE_LOCK_SECONDS) {
                    LOG_WARN("Stale lock file detected %s age=%llds (owner pid %d still alive), removing", lock_path, (long long)(now - st.st_mtime), owner_pid);
                    platform_file_delete(lock_path);
                    lock_ret = platform_create_lockfile_exclusive(lock_path);
                }
                else {
                    warn_maybe_log_already_running(dir_path);
                    thread_mutex_unlock(&bg_generation_mutex);
                    start_auto_thumb_watcher(dir_path);
                    return;
                }
            }
            else {
                LOG_WARN("Lockfile %s owned by dead PID %d or unreadable; removing", lock_path, owner_pid);
                platform_file_delete(lock_path);
                lock_ret = platform_create_lockfile_exclusive(lock_path);
            }
        }
    }

    if (lock_ret != 0) {
        LOG_WARN("Failed to create lock file %s", lock_path);
        thread_mutex_unlock(&bg_generation_mutex);
        return;
    }

    LOG_DEBUG("start_background_thumb_generation: acquired lock %s", lock_path);

    thread_args_t* args = malloc(sizeof(thread_args_t));
    if (!args) {
        LOG_ERROR("Failed to allocate memory for thread arguments for directory %s", dir_path);
        thread_mutex_unlock(&bg_generation_mutex);
        return;
    }

    if (!atomic_flag_test_and_set(&running_mutex_once))
        thread_mutex_init(&running_mutex);
    thread_mutex_lock(&running_mutex);
    {
        running_node_t* cur = running_head;
        while (cur) {
            if (strcmp(cur->dir, dir_path) == 0) {
                thread_mutex_unlock(&running_mutex);
                thread_mutex_unlock(&bg_generation_mutex);
                start_auto_thumb_watcher(dir_path);
                free(args);
                return;
            }
            cur = cur->next;
        }
        running_node_t* rn = malloc(sizeof(running_node_t));
        if (!rn) {
            LOG_ERROR("Failed to allocate running node for directory %s", dir_path);
        } else if (rn) {
            strncpy(rn->dir, dir_path, PATH_MAX - 1);
            rn->dir[PATH_MAX - 1] = '\0';
            rn->next = running_head;
            running_head = rn;
        }
        thread_mutex_unlock(&running_mutex);
    }

    strncpy(args->dir_path, dir_path, PATH_MAX - 1);
    args->dir_path[PATH_MAX - 1] = '\0';

    if (thread_create_detached((void* (*)(void*))thumbnail_generation_thread, args) != 0) {
        LOG_ERROR("Failed to create thumbnail generation thread for %s", dir_path);
        free(args);
    }

    thread_mutex_unlock(&bg_generation_mutex);
    start_auto_thumb_watcher(dir_path);
}
void add_skip(progress_t * prog, const char* reason, const char* path) {
    if (!reason || !path) return;

    char log_path[PATH_MAX];
    if (prog && prog->thumbs_dir[0])
        path_join(log_path, prog->thumbs_dir, "skipped.log");
    else {
        char thumbs_root[PATH_MAX];
        get_thumbs_root(thumbs_root, sizeof(thumbs_root));
        path_join(log_path, thumbs_root, "skipped.log");
    }

    FILE* f = platform_fopen(log_path, "a");
    if (f) {
        fprintf(f, "[%s] %s\n", reason, path);
        fclose(f);
    }

    if (!prog) return;

    skip_counter_t* curr = prog->skip_head;
    while (curr) {
        if (strcmp(curr->dir, prog->thumbs_dir) == 0) break;
        curr = curr->next;
    }

    if (!curr) {
        curr = malloc(sizeof(skip_counter_t));
        if (!curr) {
            LOG_ERROR("Failed to allocate skip counter structure");
            return;
        }
        strncpy(curr->dir, prog->thumbs_dir, PATH_MAX - 1);
        curr->dir[PATH_MAX - 1] = '\0';
        curr->count = 0;
        curr->next = prog->skip_head;
        prog->skip_head = curr;
    }
    curr->count++;
}
void print_skips(progress_t * prog) {
    skip_counter_t* curr = prog->skip_head;
    while (curr) {
        if (curr->count > 0)
            LOG_DEBUG("[SKIPPED] %d files skipped in thumbs_dir: %s\n", curr->count, curr->dir);
        skip_counter_t* tmp = curr;
        curr = curr->next;
        free(tmp);
    }
    prog->skip_head = NULL;
}
int get_media_dimensions(const char* path, int* width, int* height) {
    (void)path; (void)width; (void)height;
    return 0;
}
void count_media_in_dir(const char* dir, progress_t * prog) {
    diriter it;
    if (!dir_open(&it, dir)) return;

    const char* name;
    while ((name = dir_next(&it))) {
        if (!strcmp(name, ".") || !strcmp(name, "..") || !strcmp(name, "thumbs")) continue;

        char full[PATH_MAX];
        path_join(full, dir, name);

        if (is_file(full) && (has_ext(name, IMAGE_EXTS) || has_ext(name, VIDEO_EXTS))) {
            prog->total_files += 2;
        }
    }
    dir_close(&it);
}
static thread_mutex_t ensure_thumbs_mutex;
static atomic_flag ensure_thumbs_mutex_once = ATOMIC_FLAG_INIT;

void ensure_thumbs_in_dir(const char* dir, progress_t* prog) {
    if (!dir || !*dir) {
        LOG_ERROR("ensure_thumbs_in_dir: invalid dir");
        return;
    }

    LOG_DEBUG("ensure_thumbs_in_dir: enter for %s", dir);
    if (!atomic_flag_test_and_set(&ensure_thumbs_mutex_once))
        thread_mutex_init(&ensure_thumbs_mutex);
    thread_mutex_lock(&ensure_thumbs_mutex);

    if (!prog) {
        int quick = dir_has_missing_thumbs_shallow(dir, 0);
        if (quick)
            start_background_thumb_generation(dir);
        else
            start_auto_thumb_watcher(dir);
        thread_mutex_unlock(&ensure_thumbs_mutex);
        return;
    }

    LOG_DEBUG("ensure_thumbs_in_dir: prog total_files=%zu processed=%zu", prog->total_files, prog->processed_files);

    diriter it;
    if (!dir_open(&it, dir)) {
        LOG_WARN("ensure_thumbs_in_dir: failed to open dir %s", dir);
        thread_mutex_unlock(&ensure_thumbs_mutex);
        return;
    }
    LOG_DEBUG("ensure_thumbs_in_dir: scanning directory %s", dir);
    const char* name;
    while ((name = dir_next(&it))) {
        if (!name || strcmp(name, ".") == 0 || strcmp(name, "..") == 0) continue;
        char full[PATH_MAX];
        path_join(full, dir, name);
        if (is_dir(full)) continue;
        const char* ext_check = strrchr(name, '.');
        if (ext_check && ascii_stricmp(ext_check, ".m4s") == 0) {
            char mp4path[PATH_MAX];
            strncpy(mp4path, full, sizeof(mp4path) - 1);
            mp4path[sizeof(mp4path) - 1] = '\0';
            char* dotp = strrchr(mp4path, '.');
            if (dotp)
                snprintf(dotp, sizeof(mp4path) - (dotp - mp4path), ".mp4");
            else
                strncat(mp4path, ".mp4", sizeof(mp4path) - strlen(mp4path) - 1);
            if (is_newer(full, mp4path)) {
                char esc_in[PATH_MAX * 2] = { 0 };
                char esc_out[PATH_MAX * 2] = { 0 };
                platform_escape_path_for_cmd(full, esc_in, sizeof(esc_in));
                platform_escape_path_for_cmd(mp4path, esc_out, sizeof(esc_out));
                int threads = platform_get_cpu_count();
                if (threads < 1) threads = 1;
                char cmd[PATH_MAX * 3];
                snprintf(cmd, sizeof(cmd), "ffmpeg -y -threads %d -i %s -c copy %s", threads, esc_in, esc_out);
                LOG_INFO("Converting .m4s -> .mp4: %s -> %s", full, mp4path);
                int rc = execute_command_with_limits(cmd, NULL, 120, 1);
                if (rc != 0) {
                    LOG_WARN("Failed to convert %s -> %s (rc=%d)", full, mp4path, rc);
                }
                else {
                    LOG_INFO("Conversion succeeded: %s -> %s", full, mp4path);
                    if (platform_file_delete(full) == 0)
                        LOG_INFO("Deleted original segment file: %s", full);
                    else
                        LOG_WARN("Failed to delete original segment file: %s", full);
                }
            }
            continue;
        }
        const char* ext = strrchr(name, '.');
        if (!ext) continue;
        bool is_media = has_ext(name, IMAGE_EXTS) || has_ext(name, VIDEO_EXTS);
        if (!is_media) continue;
        struct stat st;
        if (platform_stat(full, &st) != 0) {
            add_skip(prog, "STAT_FAIL", full);
            continue;
        }
        char thumb_small_rel[PATH_MAX];
        char thumb_large_rel[PATH_MAX];
        get_thumb_rel_names(full, name, thumb_small_rel, sizeof(thumb_small_rel), thumb_large_rel, sizeof(thumb_large_rel));
        char thumbs_root[PATH_MAX];
        get_thumbs_root(thumbs_root, sizeof(thumbs_root));
        char safe_dir_name[PATH_MAX];
        make_safe_dir_name_from(dir, safe_dir_name, sizeof(safe_dir_name));
        char per_thumbs_root[PATH_MAX];
        snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
        if (!is_dir(per_thumbs_root)) platform_make_dir(per_thumbs_root);
        char thumb_small[PATH_MAX];
        char thumb_large[PATH_MAX];
        snprintf(thumb_small, sizeof(thumb_small), "%s" DIR_SEP_STR "%s", per_thumbs_root, thumb_small_rel);
        snprintf(thumb_large, sizeof(thumb_large), "%s" DIR_SEP_STR "%s", per_thumbs_root, thumb_large_rel);
        struct stat st_media, st_small, st_large;
        int need_small = 0, need_large = 0;
        if (platform_stat(full, &st_media) == 0) {
            if (!is_file(thumb_small) || platform_stat(thumb_small, &st_small) != 0 || st_small.st_mtime < st_media.st_mtime)
                need_small = 1;
            if (!is_file(thumb_large) || platform_stat(thumb_large, &st_large) != 0 || st_large.st_mtime < st_media.st_mtime)
                need_large = 1;
        }
        else {
            need_small = !is_file(thumb_small);
            need_large = !is_file(thumb_large);
        }
        LOG_DEBUG("ensure_thumbs_in_dir: media=%s need_small=%d need_large=%d", full, need_small, need_large);
        if (need_small)
            schedule_or_generate_thumb(full, thumb_small, prog, THUMB_SMALL_SCALE, THUMB_SMALL_QUALITY);
        if (need_large)
            schedule_or_generate_thumb(full, thumb_large, prog, THUMB_LARGE_SCALE, THUMB_LARGE_QUALITY);
    }
    dir_close(&it);
    LOG_DEBUG("ensure_thumbs_in_dir: completed scanning %s", dir);

    thread_mutex_unlock(&ensure_thumbs_mutex);
}

static thread_mutex_t thumb_job_mutex;
static atomic_flag thumb_job_mutex_once = ATOMIC_FLAG_INIT;

void schedule_or_generate_thumb(const char* input, const char* output, progress_t* prog, int scale, int q) {
    if (!input || !output || !prog) return;
    if (!atomic_flag_test_and_set(&thumb_job_mutex_once))
        thread_mutex_init(&thumb_job_mutex);
    thread_mutex_lock(&thumb_job_mutex);
    prog->processed_files++;
    char small_rel[PATH_MAX];
    char large_rel[PATH_MAX];
    get_thumb_rel_names(input, strrchr(input, '/') ? strrchr(input, '/') + 1 : input,
                       small_rel, sizeof(small_rel), large_rel, sizeof(large_rel));
    
    char thumbs_root[PATH_MAX];
    get_thumbs_root(thumbs_root, sizeof(thumbs_root));
    
    char parent_dir[PATH_MAX];
    strncpy(parent_dir, input, sizeof(parent_dir) - 1);
    parent_dir[sizeof(parent_dir) - 1] = '\0';
    {
        char* s1 = strrchr(parent_dir, '/');
        char* s2 = strrchr(parent_dir, '\\');
        char* last = NULL;
        if (s1 && s2) last = (s1 > s2) ? s1 : s2;
        else if (s1) last = s1;
        else if (s2) last = s2;
        if (last) *last = '\0';
        else { parent_dir[0] = '.'; parent_dir[1] = '\0'; }
    }
    char safe_dir_name[PATH_MAX];
    make_safe_dir_name_from(parent_dir, safe_dir_name, sizeof(safe_dir_name));
    
    char per_thumbs_root[PATH_MAX];
    snprintf(per_thumbs_root, sizeof(per_thumbs_root), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
    
    char small_fs[PATH_MAX];
    snprintf(small_fs, sizeof(small_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, small_rel);
    
    char large_fs[PATH_MAX];
    snprintf(large_fs, sizeof(large_fs), "%s" DIR_SEP_STR "%s", per_thumbs_root, large_rel);
    
    if (is_file(small_fs) && is_file(large_fs)) {
        thread_mutex_unlock(&thumb_job_mutex);
        return;
    }
    {
        char inflight_key[PATH_MAX + 16];
        snprintf(inflight_key, sizeof(inflight_key), "thumbjob:%s", output);
        char* existing = mc_get(inflight_key);
        if (existing) {
            mc_free(existing);
            thread_mutex_unlock(&thumb_job_mutex);
            return;
        }
        mc_set_ex(inflight_key, "1", 600);
    }

    thumb_job_t* job = calloc(1, sizeof(thumb_job_t));
    if (!job) {
        LOG_ERROR("Failed to allocate thumb job structure for %s", input);
        generate_thumb_inline_and_record(input, output, scale, q, (int)prog->processed_files, (int)prog->total_files);
        thread_mutex_unlock(&thumb_job_mutex);
        return;
    }
    
    strncpy(job->input, input, PATH_MAX - 1);
    job->input[PATH_MAX - 1] = '\0';
    strncpy(job->output, output, PATH_MAX - 1);
    job->output[PATH_MAX - 1] = '\0';
    job->scale = scale;
    job->q = q;
    job->index = (int)prog->processed_files;
    job->total = (int)prog->total_files;
    
    int expected = atomic_load(&thumb_workers_active);
    int claimed = 0;
    while (expected < MAX_THUMB_WORKERS) {
        if (atomic_compare_exchange_strong(&thumb_workers_active, &expected, expected + 1)) {
            claimed = 1;
            break;
        }
    }
    if (claimed) {
        if (thread_create_detached((void* (*)(void*))thumb_job_thread, job) != 0) {
            LOG_ERROR("Failed to spawn thumb worker thread, generating inline");
            atomic_fetch_sub(&thumb_workers_active, 1);
            generate_thumb_inline_and_record(input, output, scale, q, job->index, job->total);
            free(job);
        }
    } else {
        generate_thumb_inline_and_record(input, output, scale, q, (int)prog->processed_files, (int)prog->total_files);
        free(job);
    }
    
    thread_mutex_unlock(&thumb_job_mutex);
}

void clean_orphan_thumbs(const char* dir, progress_t * prog) {
    if (!dir) return;
    char thumbs_root[PATH_MAX];
    get_thumbs_root(thumbs_root, sizeof(thumbs_root));
    char safe_dir_name[PATH_MAX];
    make_safe_dir_name_from(dir, safe_dir_name, sizeof(safe_dir_name));
    char thumbs_path[PATH_MAX];
    snprintf(thumbs_path, sizeof(thumbs_path), "%s" DIR_SEP_STR "%s", thumbs_root, safe_dir_name);
    if (!is_dir(thumbs_path)) return;
    diriter mit;
    if (!dir_open(&mit, dir)) return;
    size_t expect_cap = 256;
    size_t expect_count = 0;
    char** expects = malloc(expect_cap * sizeof(char*));
    if (!expects) {
        LOG_ERROR("Failed to allocate expects array for orphan cleanup");
        dir_close(&mit);
        return;
    }
    const char* mname;
    while ((mname = dir_next(&mit))) {
        if (!strcmp(mname, ".") || !strcmp(mname, "..") || !strcmp(mname, "thumbs")) continue;
        char media_full[PATH_MAX];
        path_join(media_full, dir, mname);
        if (!is_file(media_full)) continue;
        if (!(has_ext(mname, IMAGE_EXTS) || has_ext(mname, VIDEO_EXTS))) continue;
        char small_rel[PATH_MAX];
        char large_rel[PATH_MAX];
        get_thumb_rel_names(media_full, mname, small_rel, sizeof(small_rel), large_rel, sizeof(large_rel));
        if (expect_count + 2 > expect_cap) {
            size_t nc = expect_cap * 2;
            char** tmp = realloc(expects, nc * sizeof(char*));
            if (!tmp) {
                LOG_ERROR("Failed to realloc expects array, breaking early");
                break;
            }
            expects = tmp;
            expect_cap = nc;
        }
        expects[expect_count++] = strdup(small_rel);
        expects[expect_count++] = strdup(large_rel);
    }
    dir_close(&mit);
    diriter tit;
    if (!dir_open(&tit, thumbs_path)) {
        for (size_t i = 0; i < expect_count; ++i) free(expects[i]);
        free(expects);
        return;
    }
    char per_db[PATH_MAX];
    snprintf(per_db, sizeof(per_db), "%s" DIR_SEP_STR "thumbs.tdb", thumbs_path);
    LOG_DEBUG("clean_orphan_thumbs: opening DB %s for dir=%s", per_db, dir);
    thumbdb_instance_t* tdb = thumbdb_open_for_dir(per_db);
    if (!tdb) {
        dir_close(&tit);
        for (size_t i = 0; i < expect_count; ++i) free(expects[i]);
        free(expects);
        return;
    }
    const char* tname;
    char tname_copy[PATH_MAX];
    while ((tname = dir_next(&tit))) {
        if (!tname) continue;
        strncpy(tname_copy, tname, sizeof(tname_copy) - 1);
        tname_copy[sizeof(tname_copy) - 1] = '\0';
        if (ascii_stricmp(tname_copy, ".") == 0 || ascii_stricmp(tname_copy, "..") == 0 ||
            ascii_stricmp(tname_copy, "skipped.log") == 0 || ascii_stricmp(tname_copy, ".nogallery") == 0 ||
            ascii_stricmp(tname_copy, ".thumbs.lock") == 0) continue;
        if (strstr(tname_copy, "-small-") || strstr(tname_copy, "-large-")) {
            char thumb_full_m[PATH_MAX];
            path_join(thumb_full_m, thumbs_path, tname_copy);
            if (platform_file_delete(thumb_full_m) != 0) LOG_WARN("Failed to delete malformed thumb: %s", thumb_full_m);
            else {
                LOG_DEBUG("Removed malformed thumb: %s", thumb_full_m);
                add_skip(prog, "MALFORMED_REMOVED", thumb_full_m);
            }
            continue;
        }
        if (!strstr(tname_copy, "-small.") && !strstr(tname_copy, "-large.")) continue;
        bool found = false;
        for (size_t ei = 0; ei < expect_count; ++ei) if (ascii_stricmp(tname, expects[ei]) == 0) { found = true; break; }
        if (!found) {
            char thumb_full[PATH_MAX];
            path_join(thumb_full, thumbs_path, tname_copy);
            char bn_del[PATH_MAX];
            thumbname_to_base_local(tname_copy, bn_del, sizeof(bn_del));
            char mapped_media[PATH_MAX];
            int r = thumbdb_get(tdb, bn_del, mapped_media, sizeof(mapped_media));
            if (r != 0) {
                if (platform_file_delete(thumb_full) != 0) LOG_WARN("Failed to delete orphan thumb: %s", thumb_full);
                else LOG_INFO("Removed orphan thumb (no DB entry): %s", thumb_full);
                add_skip(prog, "ORPHAN_REMOVED", thumb_full);
            }
            else {
                size_t dlen = strlen(dir);
                if (strncmp(mapped_media, dir, dlen) == 0 &&
                    (mapped_media[dlen] == '\0' || mapped_media[dlen] == '/' || mapped_media[dlen] == '\\')) {
                    if (!is_file(mapped_media)) {
                        thumbdb_delete(tdb, bn_del);
                        if (platform_file_delete(thumb_full) != 0) LOG_WARN("Failed to delete orphan thumb: %s", thumb_full);
                        else LOG_INFO("Removed orphan thumb (media missing): %s", thumb_full);
                        add_skip(prog, "ORPHAN_REMOVED", thumb_full);
                    }
                    else {
                        LOG_DEBUG("Thumb %s maps to existing media in this gallery, keeping: %s", thumb_full, mapped_media);
                    }
                }
                else {
                    LOG_DEBUG("Skipping thumb %s mapped to other gallery media: %s", thumb_full, mapped_media);
                }
            }
        }
        size_t len = strlen(tname_copy);
        if (len > 10 && strcmp(tname_copy + len - 10, "-small.jpg") != 0 && strcmp(tname_copy + len - 10, "-large.jpg") != 0) {
            char thumb_full[PATH_MAX];
            path_join(thumb_full, thumbs_path, tname_copy);
            if (platform_file_delete(thumb_full) != 0) LOG_WARN("Failed to delete invalid thumb: %s", thumb_full);
            else LOG_INFO("Removed invalid thumb: %s", thumb_full);
            add_skip(prog, "INVALID_REMOVED", thumb_full);
        }
    }
    dir_close(&tit);
    for (size_t i = 0; i < expect_count; ++i) free(expects[i]);
    free(expects);
}
void scan_and_generate_missing_thumbs(void) {
    size_t count = 0;
    char** folders = get_gallery_folders(&count);
    if (!folders || count == 0) return;
    for (size_t i = 0; i < count; ++i) {
        diriter it;
        if (!dir_open(&it, folders[i])) continue;
        const char* name;
        bool has_media = false;
        while ((name = dir_next(&it))) {
            if (!strcmp(name, ".") || !strcmp(name, "..") || !strcmp(name, "thumbs")) continue;
            if (has_ext(name, IMAGE_EXTS) || has_ext(name, VIDEO_EXTS)) {
                has_media = true;
                break;
            }
        }
        dir_close(&it);
        if (!has_media) continue;
        {
            char tmpf[PATH_MAX]; strncpy(tmpf, folders[i], sizeof(tmpf) - 1); tmpf[sizeof(tmpf) - 1] = '\0'; strip_trailing_sep(tmpf);
            LOG_INFO("Scanning and generating missing thumbs for: %s", tmpf);
        }
        ensure_thumbs_in_dir(folders[i], NULL);
    }
}
static void save_wal_chunk(int chunk_id, const char* data) {
    char chunk_path[PATH_MAX];
    snprintf(chunk_path, sizeof(chunk_path), "%s" DIR_SEP_STR WAL_DIR_NAME DIR_SEP_STR WAL_CHUNK_FMT, BASE_DIR, (long long)time(NULL), chunk_id, platform_get_pid());
    FILE* f = platform_fopen(chunk_path, "w");
    if (f) {
        fprintf(f, "%s", data);
        fclose(f);
    }
}

static char* load_wal_chunk(const char* chunk_path) {
    FILE* f = platform_fopen(chunk_path, "r");
    if (!f) return NULL;
    fseek(f, 0, SEEK_END);
    long sz = ftell(f);
    fseek(f, 0, SEEK_SET);
    char* buf = malloc(sz + 1);
    if (!buf) { fclose(f); return NULL; }
    fread(buf, 1, sz, f);
    buf[sz] = '\0';
    fclose(f);
    return buf;
}
