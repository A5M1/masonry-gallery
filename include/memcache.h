#ifndef MEMCACHE_H
#define MEMCACHE_H
void mc_init(void);
void mc_set(const char* key, const char* val);
void mc_set_ex(const char* key, const char* val, unsigned long long ttl_secs);
char* mc_get(const char* key);
void mc_free(char* ptr);
void mc_del(const char* key);
void mc_clear(void);
char* dir_list_json(const char* path);
char* build_api_tree(const char* folders);
char* build_api_tree_from_array(const char* const* folders, unsigned long long count);
void invalidate_api_tree(void);
void memcache_set_galleria_dir(const char* dir);
#endif