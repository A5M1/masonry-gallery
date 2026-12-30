#include "config.h"
#include "common.h"
#include "logging.h"
#include "directory.h"
#include "utils.h"
#include "memcache.h"

#define CONFIG_FILE "galleria.conf"

static char config_file_path[PATH_MAX];

static void get_config_path(char* dest, size_t size) {
	snprintf(dest, size, "%s" DIR_SEP_STR "%s", BASE_DIR, CONFIG_FILE);
}

static char** gallery_folders = NULL;
static size_t gallery_folder_count = 0;
int server_port = 3000;
int log_threads_enabled = 0;
int db_repair_interval = 3600;
int db_compact_interval = 7200;
int db_sweep_interval = 1800;
int exif_extraction_enabled = 0;
char exif_tool_path[PATH_MAX] = {0};

void load_config(void) {
	memcache_set_galleria_dir(BASE_DIR);
	get_config_path(config_file_path, sizeof(config_file_path));
	FILE* f = fopen(config_file_path, "r");
	if (!f) {
		LOG_INFO("No config file found, using default folder");
		add_gallery_folder(BASE_DIR);
		return;
	}

	char line[PATH_MAX];
	while (fgets(line, sizeof(line), f)) {
		line[strcspn(line, "\n")] = '\0';
		char* s = line;
		while (*s && isspace((unsigned char)*s)) s++;
		if (*s == '#' || *s == '\0') continue;
		char* eq = strchr(s, '=');
		if (eq) {
			*eq = '\0';
			char* key = s; char* val = eq + 1;
			while (*key && isspace((unsigned char)*key)) key++;
			while (*val && isspace((unsigned char)*val)) val++;
			if (ascii_stricmp(key, "port") == 0) {
				int p = atoi(val);
				if (p > 0 && p < 65536) server_port = p;
				LOG_INFO("Loaded server port from config: %d", server_port);
			}
			else if (ascii_stricmp(key, "db_repair_interval") == 0) {
				int v = atoi(val);
				if (v > 0) db_repair_interval = v;
				LOG_INFO("Loaded db_repair_interval from config: %d", db_repair_interval);
			}
			else if (ascii_stricmp(key, "db_compact_interval") == 0) {
				int v = atoi(val);
				if (v > 0) db_compact_interval = v;
				LOG_INFO("Loaded db_compact_interval from config: %d", db_compact_interval);
			}
			else if (ascii_stricmp(key, "db_sweep_interval") == 0) {
				int v = atoi(val);
				if (v > 0) db_sweep_interval = v;
				LOG_INFO("Loaded db_sweep_interval from config: %d", db_sweep_interval);
			}
			else if (ascii_stricmp(key, "exif_extraction") == 0) {
				if (ascii_stricmp(val, "enabled") == 0 || ascii_stricmp(val, "true") == 0 || ascii_stricmp(val, "1") == 0) {
					exif_extraction_enabled = 1;
					LOG_INFO("EXIF extraction enabled");
				}
			}
			else if (ascii_stricmp(key, "exiftool_path") == 0) {
				strncpy(exif_tool_path, val, PATH_MAX - 1);
				exif_tool_path[PATH_MAX - 1] = '\0';
				LOG_INFO("EXIF tool path set to: %s", exif_tool_path);
			}
			else {
				LOG_WARN("Unknown config key: %s", key);
			}
			continue;
		}
		if (is_dir(s)) {
			add_gallery_folder(s);
			LOG_INFO("Loaded gallery folder: %s", s);
		}
		else {
			LOG_WARN("Config contains invalid directory: %s", s);
		}
	}

	fclose(f);
	if (gallery_folder_count == 0) {
		add_gallery_folder(BASE_DIR);
	}

	if (exif_tool_path[0] == '\0' && exif_extraction_enabled) {
		char default_path[PATH_MAX];
		snprintf(default_path, sizeof(default_path), "%s%cdata%coptionaltools%cexiftool.exe", BASE_DIR, DIR_SEP, DIR_SEP, DIR_SEP);
		if (is_file(default_path)) {
			strncpy(exif_tool_path, default_path, PATH_MAX - 1);
			exif_tool_path[PATH_MAX - 1] = '\0';
			LOG_INFO("Auto-detected EXIF tool at: %s", exif_tool_path);
		} else {
			snprintf(default_path, sizeof(default_path), "%s%cdata%coptionaltools%cexiftool", BASE_DIR, DIR_SEP, DIR_SEP, DIR_SEP);
			if (is_file(default_path)) {
				strncpy(exif_tool_path, default_path, PATH_MAX - 1);
				exif_tool_path[PATH_MAX - 1] = '\0';
				LOG_INFO("Auto-detected EXIF tool at: %s", exif_tool_path);
			} else {
				LOG_WARN("EXIF extraction enabled but exiftool not found at %s", default_path);
				exif_extraction_enabled = 0;
			}
		}
	}

	if (gallery_folder_count > 0 && gallery_folders[0] && gallery_folders[0][0]) {
		strncpy(BASE_DIR, gallery_folders[0], PATH_MAX);
		BASE_DIR[PATH_MAX-1] = '\0';
		normalize_path(BASE_DIR);
		size_t bl = strlen(BASE_DIR);
		while (bl > 1 && (BASE_DIR[bl - 1] == DIR_SEP || BASE_DIR[bl - 1] == '/' || BASE_DIR[bl - 1] == '\\')) {
			size_t min_len = (bl >= 3 && BASE_DIR[1] == ':') ? 3 : 1;
			if (bl - 1 < min_len) break;
			BASE_DIR[--bl] = '\0';
		}
	}

	if (gallery_folder_count > 0) {
		char* tree_json = build_api_tree_from_array((const char* const*)gallery_folders, gallery_folder_count);
		if (tree_json) {
			LOG_DEBUG("config: prebuilt /api/tree cache (%zu bytes)", strlen(tree_json));
			mc_free(tree_json);
		}
	}
}

void save_config(void) {
	get_config_path(config_file_path, sizeof(config_file_path));
	FILE* f = fopen(config_file_path, "w");
	if (!f) {
		LOG_ERROR("Failed to save config file: %s", config_file_path);
		return;
	}

	fprintf(f, "# Galleria configuration file\n");
	fprintf(f, "# Key=value entries supported (e.g. port=3000)\n");
	fprintf(f, "# Each other non-comment line should contain a path to a gallery folder\n\n");

	fprintf(f, "port=%d\n", server_port);
	fprintf(f, "db_repair_interval=%d\n", db_repair_interval);
	fprintf(f, "db_compact_interval=%d\n", db_compact_interval);
	fprintf(f, "db_sweep_interval=%d\n", db_sweep_interval);
	fprintf(f, "exif_extraction=%s\n", exif_extraction_enabled ? "enabled" : "disabled");
	if (exif_tool_path[0]) {
		fprintf(f, "exiftool_path=%s\n", exif_tool_path);
	}
	fprintf(f, "\n");

	for (size_t i = 0; i < gallery_folder_count; i++) {
		fprintf(f, "%s\n", gallery_folders[i]);
	}

	fclose(f);
	LOG_DEBUG("Config saved with %zu gallery folders", gallery_folder_count);
}

void add_gallery_folder(const char* path) {
	for (size_t i = 0; i < gallery_folder_count; i++) {
		if (strcmp(gallery_folders[i], path) == 0) {
			LOG_INFO("Folder already in config: %s", path);
			return;
		}
	}
	gallery_folder_count++;
	gallery_folders = realloc(gallery_folders, gallery_folder_count * sizeof(char*));
	if (!gallery_folders) {
		LOG_ERROR("Failed to realloc gallery folders array for %zu folders", gallery_folder_count);
		gallery_folder_count--;
		return;
	}
	gallery_folders[gallery_folder_count - 1] = strdup(path);
	if (!gallery_folders[gallery_folder_count - 1]) {
		LOG_ERROR("Failed to duplicate gallery folder path: %s", path);
		gallery_folder_count--;
		return;
	}
	LOG_DEBUG("Added gallery folder: %s", path);

	save_config();
}

bool is_gallery_folder(const char* path) {
	char path_real[PATH_MAX];
	if (!real_path(path, path_real)) {
		return false;
	}

	for (size_t i = 0; i < gallery_folder_count; i++) {
		char folder_real[PATH_MAX];
		if (real_path(gallery_folders[i], folder_real)) {
			if (safe_under(folder_real, path_real)) {
				return true;
			}
		}
	}

	return false;
}

char** get_gallery_folders(size_t* count) {
	*count = gallery_folder_count;
	return gallery_folders;
}

const char* get_exiftool_path(void) {
	return exif_tool_path[0] ? exif_tool_path : NULL;
}

int is_exif_extraction_enabled(void) {
	return exif_extraction_enabled;
}