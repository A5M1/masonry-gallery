# ======================================================
# Compilers
CC_X64=/clang64/bin/clang
CC_ARM=aarch64-w64-mingw32-clang
CC_LINUX_X64=clang
CC_LINUX_ARM=aarch64-linux-gnu-clang

# ======================================================
# Compiler flags
CFLAGS_COMMON=-std=c17 -Os -Iinclude -ffunction-sections -fdata-sections \
                -Wno-format-truncation -Wno-misleading-indentation -w

CFLAGS_X64_RELEASE=$(CFLAGS_COMMON) -m64 -msse4.2 -mavx2 -mpopcnt
CFLAGS_ARM_RELEASE=$(CFLAGS_COMMON) -march=armv8-a+simd
CFLAGS_LINUX_X64_RELEASE=$(CFLAGS_COMMON) -m64 -msse4.2 -mavx2 -mpopcnt
CFLAGS_LINUX_ARM_RELEASE=$(CFLAGS_COMMON) -march=armv8-a+simd

CFLAGS_X64_DEBUG=-std=c17 -g -O0 -Iinclude \
                    -ffunction-sections -fdata-sections \
                    -Wno-format-truncation -Wno-misleading-indentation \
                    -DDEBUG_DIAGNOSTIC -m64 -msse4.2 -mavx2 -mpopcnt
CFLAGS_ARM_DEBUG=-std=c17 -g -O0 -Iinclude \
                    -ffunction-sections -fdata-sections \
                    -Wno-format-truncation -Wno-misleading-indentation \
                    -DDEBUG_DIAGNOSTIC -march=armv8-a+simd

# ======================================================
# Linker flags

# Release (strip debug info)
LDFLAGS_WIN=-s -Wl,--gc-sections -Wl,--strip-all -Wl,-O1 \
                -lws2_32 -lmswsock -lDbgHelp -lpsapi
LDFLAGS_LINUX=-Wl,--gc-sections -Wl,-O1 -ldl -lpthread

# Debug (keep symbols)
LDFLAGS_WIN_DEBUG=-Wl,--gc-sections -Wl,-O1 \
                -lws2_32 -lmswsock -lDbgHelp -lpsapi
LDFLAGS_LINUX_DEBUG=-Wl,--gc-sections -Wl,-O1 -ldl -lpthread

# ======================================================
# Directories
SRC_DIR=src
BUILD_DIR=build
DIST_DIR=dist
RUST_DIR=rust
BUILDBN_DIR=buildbn

# ======================================================
# Executables
EXEC_X64=$(DIST_DIR)/galleria.exe
EXEC_ARM=$(DIST_DIR)/galleria_arm64.exe
EXEC_X64_DEBUG=$(DIST_DIR)/galleria_debug.exe
EXEC_ARM_DEBUG=$(DIST_DIR)/galleria_arm64_debug.exe
EXEC_LINUX_X64=$(DIST_DIR)/galleria_linux_x64
EXEC_LINUX_ARM=$(DIST_DIR)/galleria_linux_arm64
EXEC_RUST_RELEASE=$(DIST_DIR)/galleria_view
EXEC_RUST_DEBUG=$(DIST_DIR)/galleria_view_debug
EXEC_TDB_EDITOR=$(DIST_DIR)/tdb-editor$(EXE)
EXEC_TDB_EDITOR_DEBUG=$(DIST_DIR)/tdb-editor_debug$(EXE)

# ======================================================
# Executable extension for the current platform. When building
# Rust targets we need to know whether the binary has an .exe suffix.
# If OS is not already set, try to detect it. This avoids "Undefined
# variable 'OS'" errors when running make in environments that don't
# define OS. uname is used when available; otherwise default to
# Windows_NT so legacy Windows checks still work.
DETECTED_OS := $(shell uname -s 2>/dev/null || echo Windows_NT)
OS ?= $(DETECTED_OS)

# Consider various Windows-like environments (Windows_NT, MINGW*,
# CYGWIN*, MSYS*) as Windows for the purpose of choosing the
# executable suffix.
ifneq (,$(filter Windows_NT MINGW% CYGWIN% MSYS%,$(OS)))
EXE=.exe
else
EXE=
endif

# ======================================================
# File lists
define obj_dir
$(BUILD_DIR)/$1
endef

SRCS=$(shell find $(SRC_DIR) -name '*.c')
RUST_LIB_WIN=$(shell if [ -f "$(RUST_DIR)/target/release/libgalleria.dll.a" ]; then echo "$(RUST_DIR)/target/release/libgalleria.dll.a"; else echo "$(RUST_DIR)/target/release/galleria.dll.lib"; fi)
RUST_DLL_WIN=$(RUST_DIR)/target/release/galleria.dll
RUST_LIB_LINUX=$(RUST_DIR)/target/release/libgalleria.so

OBJS_X64=$(filter-out $(call obj_dir,x64)/thumbdb.o,$(patsubst $(SRC_DIR)/%.c,$(call obj_dir,x64)/%.o,$(SRCS)))
OBJS_ARM=$(patsubst $(SRC_DIR)/%.c,$(call obj_dir,arm)/%.o,$(SRCS))
OBJS_X64_DEBUG=$(filter-out $(call obj_dir,x64_debug)/thumbdb.o,$(patsubst $(SRC_DIR)/%.c,$(call obj_dir,x64_debug)/%.o,$(SRCS)))
OBJS_ARM_DEBUG=$(patsubst $(SRC_DIR)/%.c,$(call obj_dir,arm_debug)/%.o,$(SRCS))
OBJS_LINUX_X64=$(filter-out $(call obj_dir,linux_x64)/thumbdb.o,$(patsubst $(SRC_DIR)/%.c,$(call obj_dir,linux_x64)/%.o,$(SRCS)))
OBJS_LINUX_ARM=$(patsubst $(SRC_DIR)/%.c,$(call obj_dir,linux_arm)/%.o,$(SRCS))

# ======================================================
# Compilation rules

$(call obj_dir,x64)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(dir $@)
	@echo "[CC] (Windows x64) $< -> $@"
	@$(CC_X64) $(CFLAGS_X64_RELEASE) -c $< -o $@

$(call obj_dir,arm)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(dir $@)
	@echo "[CC] (Windows ARM64) $< -> $@"
	@$(CC_ARM) $(CFLAGS_ARM_RELEASE) -c $< -o $@

$(call obj_dir,x64_debug)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(dir $@)
	@echo "[CC] (Windows x64 Debug) $< -> $@"
	@$(CC_X64) $(CFLAGS_X64_DEBUG) -c $< -o $@

$(call obj_dir,arm_debug)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(dir $@)
	@echo "[CC] (Windows ARM64 Debug) $< -> $@"
	@$(CC_ARM) $(CFLAGS_ARM_DEBUG) -c $< -o $@

$(call obj_dir,linux_x64)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(dir $@)
	@echo "[CC] (Linux x64) $< -> $@"
	@$(CC_LINUX_X64) $(CFLAGS_LINUX_X64_RELEASE) -c $< -o $@

$(call obj_dir,linux_arm)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(dir $@)
	@echo "[CC] (Linux ARM64) $< -> $@"
	@$(CC_LINUX_ARM) $(CFLAGS_LINUX_ARM_RELEASE) -c $< -o $@

# ======================================================
# Linking rules
all: x64
x64: rust-lib buildbn $(OBJS_X64)
	@mkdir -p $(DIST_DIR)
	@echo "[LD] $(EXEC_X64)"
	@$(CC_X64) -o $(EXEC_X64) $(OBJS_X64) $(RUST_LIB_WIN) $(LDFLAGS_WIN)
	@$(MAKE) copy-assets

arm: buildbn $(OBJS_ARM)
	@mkdir -p $(DIST_DIR)
	@echo "[LD] $(EXEC_ARM)"
	@$(CC_ARM) -o $(EXEC_ARM) $(OBJS_ARM) $(LDFLAGS_WIN)
	@$(MAKE) copy-assets

debug: rust-lib buildbn $(OBJS_X64_DEBUG)
	@mkdir -p $(DIST_DIR)
	@echo "[LD] $(EXEC_X64_DEBUG)"
	@$(CC_X64) -o $(EXEC_X64_DEBUG) $(OBJS_X64_DEBUG) $(RUST_LIB_WIN) $(LDFLAGS_WIN_DEBUG)
	@$(MAKE) copy-assets

debug-arm: buildbn $(OBJS_ARM_DEBUG)
	@mkdir -p $(DIST_DIR)
	@echo "[LD] $(EXEC_ARM_DEBUG)"
	@$(CC_ARM) -o $(EXEC_ARM_DEBUG) $(OBJS_ARM_DEBUG) $(LDFLAGS_WIN_DEBUG)
	@$(MAKE) copy-assets

linux-x64: rust-lib buildbn $(OBJS_LINUX_X64)
	@mkdir -p $(DIST_DIR)
	@echo "[LD] $(EXEC_LINUX_X64)"
	@$(CC_LINUX_X64) -o $(EXEC_LINUX_X64) $(OBJS_LINUX_X64) -L$(RUST_DIR)/target/release -lgalleria -Wl,-rpath,'$$ORIGIN' $(LDFLAGS_LINUX)
	@$(MAKE) copy-assets

linux-arm: buildbn $(OBJS_LINUX_ARM)
	@mkdir -p $(DIST_DIR)
	@echo "[LD] $(EXEC_LINUX_ARM)"
	@$(CC_LINUX_ARM) -o $(EXEC_LINUX_ARM) $(OBJS_LINUX_ARM) $(LDFLAGS_LINUX)
	@$(MAKE) copy-assets

# ======================================================
# Rust targets
rust-lib:
	@echo "[Cargo] Building Rust database library..."
	@cd $(RUST_DIR) && cargo build --release --lib -p galleria
	@mkdir -p $(DIST_DIR)
	@if [ -f "$(RUST_DLL_WIN)" ]; then cp -f $(RUST_DLL_WIN) $(DIST_DIR)/ && echo "[COPY] $(RUST_DLL_WIN) -> $(DIST_DIR)/"; fi

rust-release: rust-lib
	@echo "[Cargo] Building Rust view release..."
	@cd $(RUST_DIR) && cargo build --release -p galleria-view
	@mkdir -p $(DIST_DIR)
	@cp $(RUST_DIR)/target/release/galleria-view$(EXE) $(EXEC_RUST_RELEASE) 2>/dev/null || true
	@$(MAKE) copy-assets

rust-debug: rust-lib
	@echo "[Cargo] Building Rust view debug..."
	@cd $(RUST_DIR) && cargo build -p galleria-view
	@mkdir -p $(DIST_DIR)
	@cp $(RUST_DIR)/target/debug/galleria-view$(EXE) $(EXEC_RUST_DEBUG) 2>/dev/null || true
	@$(MAKE) copy-assets

tdb-editor: rust-lib
	@echo "[Cargo] Building TDB editor release..."
	@cd $(RUST_DIR) && cargo build --release -p tdb-editor
	@mkdir -p $(DIST_DIR)
	@cp $(RUST_DIR)/target/release/tdb-editor$(EXE) $(EXEC_TDB_EDITOR) 2>/dev/null || true
	@if [ -f "$(RUST_DLL_WIN)" ]; then cp $(RUST_DLL_WIN) $(DIST_DIR)/; fi

tdb-editor-debug: rust-lib
	@echo "[Cargo] Building TDB editor debug..."
	@cd $(RUST_DIR) && cargo build -p tdb-editor
	@mkdir -p $(DIST_DIR)
	@cp $(RUST_DIR)/target/debug/tdb-editor$(EXE) $(EXEC_TDB_EDITOR_DEBUG) 2>/dev/null || true
	@if [ -f "$(RUST_DLL_WIN)" ]; then cp $(RUST_DLL_WIN) $(DIST_DIR)/; fi

# ======================================================
# Helpers and meta targets
.PHONY: buildbn
buildbn:
	@if [ -d "$(BUILDBN_DIR)" ]; then \
		echo "[BUILDBN] Building web bundle..."; \
		if [ ! -d "$(BUILDBN_DIR)/node_modules" ]; then \
			echo "[BUILDBN] Installing npm dependencies..."; \
			(cd $(BUILDBN_DIR) && npm install) || exit 1; \
		fi; \
		(cd $(BUILDBN_DIR) && node build.js) || exit 1; \
	fi
	@if [ -d "$(BUILDBN_DIR)/dist" ]; then \
		echo "[COPY] buildbn/dist -> public/bundle"; \
		mkdir -p public/bundle; \
		cp $(BUILDBN_DIR)/dist/*.js public/bundle/ || exit 1; \
		cp $(BUILDBN_DIR)/dist/*.map public/bundle/ 2>/dev/null || true; \
	fi

copy-assets:
	@echo "[COPY] Copying assets to $(DIST_DIR)..."
	@mkdir -p $(DIST_DIR)
	@if [ -d "views" ]; then cp -r views $(DIST_DIR)/; fi
	@if [ -d "public" ]; then cp -r public $(DIST_DIR)/; fi
	@if [ -f "$(RUST_DLL_WIN)" ]; then cp $(RUST_DLL_WIN) $(DIST_DIR)/; fi
	@if [ -f "$(RUST_LIB_LINUX)" ]; then cp $(RUST_LIB_LINUX) $(DIST_DIR)/; fi

all-platforms: x64 arm linux-x64 linux-arm rust-release
	@echo "[DONE] Built all platforms successfully."

view: rust-release
	@echo "[BUILD] Rust frontend built -> $(EXEC_RUST_RELEASE)"

clean:
	@echo "[CLEAN]"
	@if [ -d "$(DIST_DIR)" ]; then \
		echo "[CLEAN] cleaning $(DIST_DIR) but preserving *.conf files"; \
		find "$(DIST_DIR)" -type f ! -name '*.conf' -print0 | xargs -0 rm -f || true; \
		find "$(DIST_DIR)" -type d -empty -delete || true; \
	else \
		echo "[CLEAN] $(DIST_DIR) not present"; \
	fi
	@rm -rf $(BUILD_DIR)

rebuild: clean all

run:
ifeq ($(OS),Windows_NT)
	@$(EXEC_X64)
else
	@$(EXEC_LINUX_X64)
endif

# ======================================================
.PHONY: all clean rebuild run x64 arm debug debug-arm \
		linux-x64 linux-arm rust-lib rust-release rust-debug \
		tdb-editor tdb-editor-debug \
		copy-assets all-platforms view buildbn
