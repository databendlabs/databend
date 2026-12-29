// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Selective-ThinLTO & tiered Release compiler driver (`RUSTC_WRAPPER`) for Databend.
//!
//! Focuses strictly on the three highest-leverage Release build optimizations:
//! 1. Core execution Selective ThinLTO (`-C opt-level=3 -C linker-plugin-lto`) across the ~20
//!    per-row SQL execution crates (`query`, `pipeline`, `expression`, `functions`, `column`,
//!    `hashtable`, `blocks`, `index`, `formats`, `io`, `jsonb`, `bumpalo`, `hashbrown`, `ethnum`),
//!    parallelizing the four giant monomorphized crate families across 8 codegen units.
//! 2. Native ELF `.rlib` emission (`-C lto=off -C embed-bitcode=no`, 100% `sccache`-cacheable,
//!    zero link-time LTO overhead) for all other crates: `-C opt-level=3` on storage/codec/kernel
//!    libraries (`storages-fuse`, Arrow/Parquet/ORC, Tantivy/Roaring, codecs, regex/chrono/geo) and
//!    on every Databend crate that is not listed as control plane, and
//!    `-C opt-level=s -C codegen-units=16` on the ~700+ control-plane, SDK, RPC, and WASM crates.
//! 3. Parallel, cached `rust-lld` final linking (`--thinlto-jobs`, `--thinlto-cache-dir`) while
//!    preserving uncompressed `line-tables-only` DWARF on `databend_*` crates for Databend's
//!    in-process ELF symbolizer (`src/common/exception/src/elf/dwarf.rs`) and `origin/main`
//!    baseline ISA compatibility (`+sse4.2` on x86_64, ARMv8.0 on aarch64).

use std::env;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;

/// Core per-row execution closure participating in cross-crate ThinLTO (`-C opt-level=3`).
fn is_core_lto_crate(name: &str) -> bool {
    const CORE_EXACT_OR_PREFIX: &[&str] = &[
        "databend_query",
        "databend_common_base",
        "databend_common_column",
        "databend_common_hashtable",
        "databend_common_datavalues",
        "databend_common_vector",
        "databend_common_expression",
        "databend_common_functions",
        "databend_functions_",
        "databend_common_pipeline",
        "databend_common_pipeline_transforms",
        "databend_common_formats",
        "databend_common_io",
        "databend_storages_common_blocks",
        "databend_storages_common_index",
        "databend_storages_common_pruner",
        "jsonb",
        "bumpalo",
        "hashbrown",
        "ethnum",
    ];
    CORE_EXACT_OR_PREFIX
        .iter()
        .any(|prefix| name == *prefix || name.starts_with(prefix))
}

/// Databend crates that process no rows, compiled for size (`-C opt-level=s`). A Databend crate in
/// no list is compiled at `-C opt-level=3`, so that a new one is never slow unnoticed. A name ending
/// in `_` is a prefix, and so is `databend_meta`, for the crates of the `databend-meta` repository.
fn is_control_plane_crate(name: &str) -> bool {
    const CONTROL_PLANE: &[&str] = &[
        "databend_base",
        "databend_codegen",
        "databend_common_ast",
        "databend_common_building",
        "databend_common_cache",
        "databend_common_catalog",
        "databend_common_cloud_control",
        "databend_common_component",
        "databend_common_config",
        "databend_common_exception",
        "databend_common_grpc",
        "databend_common_http",
        "databend_common_license",
        "databend_common_management",
        "databend_common_meta_",
        "databend_common_metrics",
        "databend_common_proto_conv",
        "databend_common_protos",
        "databend_common_script",
        "databend_common_settings",
        "databend_common_sql",
        "databend_common_storage",
        "databend_common_storages_basic",
        "databend_common_storages_factory",
        "databend_common_storages_iceberg",
        "databend_common_storages_information_schema",
        "databend_common_storages_paimon",
        "databend_common_storages_stream",
        "databend_common_storages_system",
        "databend_common_tracing",
        "databend_common_users",
        "databend_common_version",
        "databend_enterprise_",
        "databend_meta",
        "databend_sqllogictests",
        "databend_storages_common_session",
    ];
    CONTROL_PLANE.iter().any(|entry| {
        let is_prefix = entry.ends_with('_') || *entry == "databend_meta";
        name == *entry || (is_prefix && name.starts_with(entry))
    })
}

/// CPU-intensive storage, codec, index, and scalar kernel libraries compiled at `-C opt-level=3`
/// directly to native ELF `.rlib`s (`embed-bitcode=no`, 100% `sccache`-cacheable).
/// `scripts/ci/ci-check-build-tiers.py` checks the lists against the dependency graph.
fn is_hot_native_crate(name: &str) -> bool {
    if name.starts_with("databend_") {
        return !is_control_plane_crate(name);
    }
    const HOT_NATIVE_EXACT_OR_PREFIX: &[&str] = &[
        "arrow",
        "parquet",
        "orc_rust",
        "csv_core",
        "tantivy",
        "lindera_tantivy",
        "bitpacking",
        "roaring",
        "xorfilter",
        "xorf",
        "zstd",
        "lz4_flex",
        "flate2",
        "zlib_rs",
        "miniz_oxide",
        "snap",
        "compression_codecs",
        "bytes",
        "smallvec",
        "foreign_vec",
        "tikv_jemalloc_sys",
        "argminmax",
        "rust_decimal",
        "fast_float2",
        "lexical_",
        "cbordata",
        "sonic_",
        "serde_json",
        "jaq_",
        "simdutf8",
        "memchr",
        "bstr",
        "aho_corasick",
        "regex",
        "base64",
        "vsimd",
        "ahash",
        "foldhash",
        "xxhash_rust",
        "twox_hash",
        "naive_cityhash",
        "simple_hll",
        "crc32",
        "blake3",
        "chrono",
        "jiff",
        "geo",
        "h3o",
        "bitvec",
        "borsh",
        "dtparse",
        "encoding_rs",
        "glob",
        "half",
        "hex",
        "libm",
        "md5",
        "ndarray",
        "num_bigint",
        "ordered_float",
        "proj4rs",
        "rand",
        "rayon",
        "sha1",
        "sha2",
        "siphasher",
        "strength_reduce",
        "stringslice",
        "unicase",
        "uuid",
        "wkt",
        "zmij",
    ];
    HOT_NATIVE_EXACT_OR_PREFIX
        .iter()
        .any(|prefix| name == *prefix || name.starts_with(prefix))
}

/// Binaries that link the execution crates but never run queries, so the ThinLTO backend only has
/// to lower their bitcode. Optimizing it again costs about as much as for `databend-query`.
fn is_auxiliary_bin(name: &str) -> bool {
    name == "databend_planner_replay"
}

struct WrapperEnv {
    disable_selective_lto: bool,
    thinlto_cache_dir: String,
    host_is_linux_gnu: bool,
    host_arch: &'static str,
    ncpus: usize,
}

#[derive(Debug, PartialEq, Eq)]
enum PlannedAction {
    PassThrough {
        allow_sccache: bool,
    },
    Rewrite {
        args: Vec<String>,
        allow_sccache: bool,
        ensure_cache_dir: Option<String>,
    },
    MissingRustLld,
}

fn find_gcc_ld_in_toolchain(toolchain_root: &Path) -> Option<String> {
    let rustlib = toolchain_root.join("lib").join("rustlib");
    let entries = fs::read_dir(rustlib).ok()?;
    for entry in entries.flatten() {
        let candidate = entry.path().join("bin").join("gcc-ld");
        if candidate.join("ld.lld").exists() {
            return Some(candidate.to_string_lossy().into_owned());
        }
    }
    None
}

fn find_gcc_ld_dir(real_rustc: &str) -> Option<String> {
    let rustc_path = PathBuf::from(real_rustc);
    if let Some(toolchain_root) = rustc_path.parent().and_then(Path::parent) {
        if let Some(found) = find_gcc_ld_in_toolchain(toolchain_root) {
            return Some(found);
        }
    }
    let out = Command::new(real_rustc)
        .args(["--print", "sysroot"])
        .output()
        .ok()?;
    if out.status.success() {
        let sysroot = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
        if let Some(found) = find_gcc_ld_in_toolchain(&sysroot) {
            return Some(found);
        }
    }
    None
}

fn emit_includes_codegen(emit_values: &[String]) -> bool {
    if emit_values.is_empty() {
        return true;
    }
    emit_values.iter().any(|item| {
        let kind = item.split('=').next().unwrap_or(item.as_str());
        matches!(kind, "link" | "obj" | "asm" | "llvm-bc" | "llvm-ir")
    })
}

fn plan_invocation<F>(
    real_rustc: &str,
    orig_args: &[String],
    env_cfg: &WrapperEnv,
    find_gcc_ld: F,
) -> PlannedAction
where
    F: FnOnce() -> Option<String>,
{
    let tool_name = Path::new(real_rustc)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    let is_driver_wrapper = tool_name.contains("clippy-driver")
        || tool_name.contains("rustdoc")
        || tool_name.contains("miri");

    let mut crate_name: Option<String> = None;
    let mut crate_types: Vec<String> = Vec::new();
    let mut emit_kinds: Vec<String> = Vec::new();
    let mut orig_opt_level: Option<String> = None;
    let mut target_triple: Option<String> = None;
    let mut has_lto_in_profile = false;
    let mut has_test_flag = false;
    let mut is_print_probe = false;

    let mut i = 0;
    while i < orig_args.len() {
        let arg = &orig_args[i];
        if arg == "--crate-name" && i + 1 < orig_args.len() {
            crate_name = Some(orig_args[i + 1].clone());
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--crate-name=") {
            crate_name = Some(val.to_string());
        } else if arg == "--crate-type" && i + 1 < orig_args.len() {
            for item in orig_args[i + 1].split(',') {
                crate_types.push(item.to_string());
            }
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--crate-type=") {
            for item in val.split(',') {
                crate_types.push(item.to_string());
            }
        } else if arg == "--emit" && i + 1 < orig_args.len() {
            for item in orig_args[i + 1].split(',') {
                emit_kinds.push(item.to_string());
            }
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--emit=") {
            for item in val.split(',') {
                emit_kinds.push(item.to_string());
            }
        } else if arg == "--target" && i + 1 < orig_args.len() {
            target_triple = Some(orig_args[i + 1].clone());
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("--target=") {
            target_triple = Some(val.to_string());
        } else if arg == "--test" {
            has_test_flag = true;
        } else if arg == "-C" && i + 1 < orig_args.len() {
            let val = &orig_args[i + 1];
            record_codegen_opt(val, &mut orig_opt_level, &mut has_lto_in_profile);
            i += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("-C") {
            if !val.is_empty() {
                record_codegen_opt(val, &mut orig_opt_level, &mut has_lto_in_profile);
            }
        } else if arg == "-vV" || arg == "--version" || arg.starts_with("--print") {
            is_print_probe = true;
        }
        i += 1;
    }

    let target_is_linux_gnu = match target_triple.as_deref() {
        Some(triple) => triple.ends_with("linux-gnu"),
        None => env_cfg.host_is_linux_gnu,
    };

    let is_release_lto_build = !env_cfg.disable_selective_lto
        && !is_print_probe
        && !is_driver_wrapper
        && emit_includes_codegen(&emit_kinds)
        && target_is_linux_gnu
        && crate_name.is_some()
        && orig_opt_level.as_deref() != Some("0")
        && has_lto_in_profile;

    if !is_release_lto_build {
        return PlannedAction::PassThrough {
            allow_sccache: !is_print_probe,
        };
    }

    let cname = crate_name.unwrap();
    let is_proc_macro = crate_types.iter().any(|t| t == "proc-macro");
    let is_build_script = cname == "build_script_build" || cname.starts_with("build_script_");
    if is_proc_macro || is_build_script {
        return PlannedAction::PassThrough {
            allow_sccache: true,
        };
    }

    let is_final_link = crate_types
        .iter()
        .any(|t| t == "bin" || t == "cdylib" || t == "dylib")
        || has_test_flag;

    let effective_arch = target_triple.as_deref().unwrap_or(env_cfg.host_arch);
    let is_x86_64 = effective_arch.starts_with("x86_64");

    let mut args: Vec<String> = Vec::with_capacity(orig_args.len() + 20);
    let mut j = 0;
    while j < orig_args.len() {
        let arg = &orig_args[j];
        if arg == "-C" && j + 1 < orig_args.len() {
            let val = &orig_args[j + 1];
            if should_strip_opt(val) {
                j += 2;
                continue;
            }
            args.push(arg.clone());
            args.push(val.clone());
            j += 2;
            continue;
        } else if let Some(val) = arg.strip_prefix("-C") {
            if !val.is_empty() && should_strip_opt(val) {
                j += 1;
                continue;
            }
        }
        args.push(arg.clone());
        j += 1;
    }

    // Keep uncompressed `line-tables-only` on all `databend_*` crates so Databend's ELF symbolizer
    // (`src/common/exception/src/elf/dwarf.rs`) resolves `file:line`; strip 3rd-party DWARF.
    let debug_opt = if cname.starts_with("databend_") {
        "debuginfo=line-tables-only"
    } else {
        "debuginfo=0"
    };
    args.extend(["-C".into(), debug_opt.into()]);

    // Preserve `origin/main` baseline ISA (`+sse4.2` on x86_64, ARMv8.0 on aarch64) unless the
    // caller explicitly passed `-C target-cpu=...` or `-C target-feature=...` via `RUSTFLAGS`.
    let user_set_isa = args
        .iter()
        .any(|x| x.contains("target-cpu=") || x.contains("target-feature="));
    if !user_set_isa && is_x86_64 {
        args.extend(["-C".into(), "target-feature=+sse4.2".into()]);
    }

    if !is_final_link {
        if is_core_lto_crate(&cname) {
            let is_large_monomorphized = cname == "databend_query"
                || cname == "databend_common_expression"
                || cname == "databend_common_functions"
                || cname.starts_with("databend_functions_");
            let cgu = if is_large_monomorphized { "8" } else { "1" };
            args.extend([
                "-C".into(),
                "opt-level=3".into(),
                "-C".into(),
                format!("codegen-units={cgu}"),
                "-C".into(),
                "linker-plugin-lto".into(),
            ]);
        } else if is_hot_native_crate(&cname) {
            args.extend([
                "-C".into(),
                "opt-level=3".into(),
                "-C".into(),
                "codegen-units=8".into(),
                "-C".into(),
                "lto=off".into(),
                "-C".into(),
                "embed-bitcode=no".into(),
            ]);
        } else {
            args.extend([
                "-C".into(),
                "opt-level=s".into(),
                "-C".into(),
                "codegen-units=16".into(),
                "-C".into(),
                "lto=off".into(),
                "-C".into(),
                "embed-bitcode=no".into(),
            ]);
        }
        return PlannedAction::Rewrite {
            args,
            allow_sccache: true,
            ensure_cache_dir: None,
        };
    }

    // Final executable / shared library link (`bin`, `cdylib`, `dylib`, or `--test`).
    let Some(gcc_ld_dir) = find_gcc_ld() else {
        return PlannedAction::MissingRustLld;
    };

    let ncpus = env_cfg.ncpus;
    let cache_dir = &env_cfg.thinlto_cache_dir;
    args.extend([
        "-C".into(),
        "opt-level=3".into(),
        "-C".into(),
        "codegen-units=16".into(),
        "-C".into(),
        "lto=off".into(),
        "-C".into(),
        "embed-bitcode=no".into(),
        "-C".into(),
        format!("link-arg=-B{gcc_ld_dir}"),
        "-C".into(),
        "link-arg=-fuse-ld=lld".into(),
        "-C".into(),
        format!("link-arg=-Wl,--thinlto-jobs={ncpus}"),
        "-C".into(),
        format!("link-arg=-Wl,--thinlto-cache-dir={cache_dir}"),
        "-C".into(),
        "link-arg=-Wl,--thinlto-cache-policy=cache_size_bytes=8g".into(),
    ]);
    if is_auxiliary_bin(&cname) {
        args.extend([
            "-C".into(),
            "link-arg=-Wl,--lto-O0".into(),
            "-C".into(),
            "link-arg=-Wl,--lto-CGO0".into(),
        ]);
    }

    PlannedAction::Rewrite {
        args,
        allow_sccache: false,
        ensure_cache_dir: Some(cache_dir.clone()),
    }
}

fn main() {
    let raw_args: Vec<String> = env::args().collect();
    if raw_args.len() < 2 {
        std::process::exit(1);
    }
    let real_rustc = &raw_args[1];
    let orig_args = &raw_args[2..];

    let env_cfg = WrapperEnv {
        disable_selective_lto: env::var("DATABEND_DISABLE_SELECTIVE_LTO").as_deref() == Ok("1"),
        thinlto_cache_dir: env::var("DATABEND_THINLTO_CACHE_DIR")
            .unwrap_or_else(|_| "/tmp/databend-thinlto-cache".to_string()),
        host_is_linux_gnu: cfg!(all(target_os = "linux", target_env = "gnu")),
        host_arch: env::consts::ARCH,
        ncpus: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(16),
    };

    match plan_invocation(real_rustc, orig_args, &env_cfg, || {
        find_gcc_ld_dir(real_rustc)
    }) {
        PlannedAction::PassThrough { allow_sccache } => {
            let code = invoke_maybe_sccache(real_rustc, orig_args, allow_sccache);
            std::process::exit(code);
        }
        PlannedAction::Rewrite {
            args,
            allow_sccache,
            ensure_cache_dir,
        } => {
            let cache_dir = ensure_cache_dir.map(PathBuf::from);
            if let Some(dir) = &cache_dir {
                let _ = fs::create_dir_all(dir);
            }
            #[cfg(target_os = "linux")]
            let reads = cache_dir
                .as_deref()
                .and_then(cache_reads::CacheReads::watch);
            let code = invoke_maybe_sccache(real_rustc, &args, allow_sccache);
            #[cfg(target_os = "linux")]
            if let Some(reads) = reads {
                reads.mark_accessed();
            }
            std::process::exit(code);
        }
        PlannedAction::MissingRustLld => {
            eprintln!(
                "databend-rustc-wrapper: failed to locate rust-lld (`gcc-ld/ld.lld`) in toolchain sysroot for {real_rustc}"
            );
            std::process::exit(1);
        }
    }
}

/// Sets the access time of the ThinLTO objects that a link reads from the cache.
///
/// lld evicts objects by access time, and CI saves the objects accessed during the build, but a
/// file system mounted with `noatime` does not record the reads.
#[cfg(target_os = "linux")]
mod cache_reads {
    use std::collections::BTreeSet;
    use std::ffi::c_char;
    use std::ffi::c_int;
    use std::ffi::CString;
    use std::ffi::OsStr;
    use std::ffi::OsString;
    use std::fs::File;
    use std::fs::FileTimes;
    use std::io::Read;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;
    use std::path::PathBuf;
    use std::time::SystemTime;

    const IN_NONBLOCK: c_int = 0o4000;
    const IN_CLOEXEC: c_int = 0o2000000;
    const IN_OPEN: u32 = 0x20;
    /// `struct inotify_event` without its name: `wd`, `mask`, `cookie` and `len`, 4 bytes each.
    const EVENT_HEADER_LEN: usize = 16;

    extern "C" {
        fn inotify_init1(flags: c_int) -> c_int;
        fn inotify_add_watch(fd: c_int, path: *const c_char, mask: u32) -> c_int;
    }

    pub struct CacheReads {
        dir: PathBuf,
        /// The kernel queues the events until they are read after the link.
        events: File,
    }

    impl CacheReads {
        /// Returns `None` if the directory cannot be watched: the link does not depend on it.
        pub fn watch(dir: &Path) -> Option<Self> {
            let path = CString::new(dir.as_os_str().as_bytes()).ok()?;
            // SAFETY: a new descriptor is owned by `events` only, and `path` outlives the call.
            unsafe {
                let fd = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
                if fd < 0 {
                    return None;
                }
                let events = File::from_raw_fd(fd);
                (inotify_add_watch(fd, path.as_ptr(), IN_OPEN) >= 0).then(|| Self {
                    dir: dir.to_path_buf(),
                    events,
                })
            }
        }

        pub fn mark_accessed(mut self) {
            let now = FileTimes::new().set_accessed(SystemTime::now());
            for name in self.opened_objects() {
                // Another link may have evicted the object.
                if let Ok(object) = File::open(self.dir.join(name)) {
                    let _ = object.set_times(now);
                }
            }
        }

        fn opened_objects(&mut self) -> BTreeSet<OsString> {
            let mut objects = BTreeSet::new();
            let mut buf = vec![0; 64 * 1024];
            while let Ok(len) = self.events.read(&mut buf) {
                if len == 0 {
                    break;
                }
                let mut rest = &buf[..len];
                while rest.len() >= EVENT_HEADER_LEN {
                    let (header, tail) = rest.split_at(EVENT_HEADER_LEN);
                    let name_len = u32::from_ne_bytes(header[12..].try_into().unwrap()) as usize;
                    let (name, tail) = tail.split_at(name_len);
                    let name = name.split(|byte| *byte == 0).next().unwrap_or_default();
                    if name.starts_with(b"llvmcache-") {
                        objects.insert(OsStr::from_bytes(name).to_os_string());
                    }
                    rest = tail;
                }
            }
            objects
        }
    }
}

fn record_codegen_opt(
    val: &str,
    orig_opt_level: &mut Option<String>,
    has_lto_in_profile: &mut bool,
) {
    if let Some(opt) = val.strip_prefix("opt-level=") {
        *orig_opt_level = Some(opt.to_string());
    }
    if val == "lto" || (val.starts_with("lto=") && val != "lto=off" && val != "lto=no") {
        *has_lto_in_profile = true;
    }
    if val.starts_with("linker-plugin-lto") {
        *has_lto_in_profile = true;
    }
}

fn should_strip_opt(val: &str) -> bool {
    val.starts_with("opt-level=")
        || val.starts_with("codegen-units=")
        || val == "lto"
        || val.starts_with("lto=")
        || val.starts_with("linker-plugin-lto")
        || val.starts_with("embed-bitcode=")
        || val.starts_with("debuginfo=")
        || val == "link-arg=-flto=thin"
        || val == "link-arg=-fuse-ld=mold"
}

fn invoke_maybe_sccache(real_rustc: &str, args: &[String], allow_sccache: bool) -> i32 {
    if allow_sccache {
        if let Ok(sccache_bin) = env::var("DATABEND_INNER_SCCACHE") {
            if !sccache_bin.is_empty() && sccache_bin != real_rustc {
                let status = Command::new(sccache_bin)
                    .arg(real_rustc)
                    .args(args)
                    .status()
                    .expect("failed to invoke DATABEND_INNER_SCCACHE");
                return status.code().unwrap_or(1);
            }
        }
    }
    let status = Command::new(real_rustc)
        .args(args)
        .status()
        .expect("failed to invoke rustc");
    status.code().unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_env() -> WrapperEnv {
        WrapperEnv {
            disable_selective_lto: false,
            thinlto_cache_dir: "/tmp/test-thinlto-cache".to_string(),
            host_is_linux_gnu: true,
            host_arch: "x86_64",
            ncpus: 16,
        }
    }

    fn to_vec(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn passes_through_dev_ci_and_print_probes() {
        let env_cfg = test_env();
        let probe = to_vec(&["-vV"]);
        assert_eq!(
            plan_invocation("rustc", &probe, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: false
            }
        );

        let ci_args = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "lib",
            "-C",
            "opt-level=s",
            "-C",
            "codegen-units=16",
        ]);
        assert_eq!(
            plan_invocation("rustc", &ci_args, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );
    }

    #[test]
    fn passes_through_check_clippy_non_linux_and_proc_macro() {
        let env_cfg = test_env();
        let check_args = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "lib",
            "--emit=dep-info,metadata",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        assert_eq!(
            plan_invocation("rustc", &check_args, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );

        let release_lib = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "lib",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        assert_eq!(
            plan_invocation(
                "/opt/rust/bin/clippy-driver",
                &release_lib,
                &env_cfg,
                || None
            ),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );

        for target in ["aarch64-apple-darwin", "x86_64-unknown-linux-musl"] {
            let cross = to_vec(&[
                "--crate-name",
                "databend_query",
                "--crate-type",
                "lib",
                "--target",
                target,
                "-C",
                "opt-level=s",
                "-C",
                "lto=thin",
            ]);
            assert_eq!(
                plan_invocation("rustc", &cross, &env_cfg, || None),
                PlannedAction::PassThrough {
                    allow_sccache: true
                }
            );
        }

        let pm = to_vec(&[
            "--crate-name",
            "serde_derive",
            "--crate-type",
            "proc-macro",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        assert_eq!(
            plan_invocation("rustc", &pm, &env_cfg, || None),
            PlannedAction::PassThrough {
                allow_sccache: true
            }
        );
    }

    #[test]
    fn rewrites_core_lto_hot_native_and_cold_crates() {
        let env_cfg = test_env();
        let col_in = to_vec(&[
            "--crate-name",
            "databend_common_column",
            "--crate-type",
            "lib",
            "--target",
            "aarch64-unknown-linux-gnu",
            "-C",
            "opt-level=s",
            "-C",
            "codegen-units=1",
            "-C",
            "lto=thin",
            "-C",
            "link-arg=-fuse-ld=mold",
        ]);
        let PlannedAction::Rewrite {
            args: col_out,
            allow_sccache,
            ensure_cache_dir,
        } = plan_invocation("rustc", &col_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for core column crate");
        };
        assert!(allow_sccache);
        assert!(ensure_cache_dir.is_none());
        assert!(col_out.contains(&"opt-level=3".to_string()));
        assert!(col_out.contains(&"codegen-units=1".to_string()));
        assert!(col_out.contains(&"linker-plugin-lto".to_string()));
        assert!(col_out.contains(&"debuginfo=line-tables-only".to_string()));
        assert!(!col_out.iter().any(|x| x.contains("+lse")));
        assert!(!col_out.contains(&"link-arg=-fuse-ld=mold".to_string()));

        // Large scalar arithmetic crate is parallelized across 8 CGUs in ThinLTO.
        let fn_in = to_vec(&[
            "--crate-name",
            "databend_functions_scalar_arithmetic",
            "--crate-type",
            "lib",
            "--target",
            "x86_64-unknown-linux-gnu",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        let PlannedAction::Rewrite { args: fn_out, .. } =
            plan_invocation("rustc", &fn_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for scalar arithmetic crate");
        };
        assert!(fn_out.contains(&"opt-level=3".to_string()));
        assert!(fn_out.contains(&"codegen-units=8".to_string()));
        assert!(fn_out.contains(&"linker-plugin-lto".to_string()));

        // Hot 3rd-party kernel (`arrow_cast`) emits native `-O3` ELF (`embed-bitcode=no`).
        let arrow_in = to_vec(&[
            "--crate-name",
            "arrow_cast",
            "--crate-type",
            "rlib",
            "--target",
            "x86_64-unknown-linux-gnu",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        let PlannedAction::Rewrite {
            args: arrow_out, ..
        } = plan_invocation("rustc", &arrow_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for arrow_cast");
        };
        assert!(arrow_out.contains(&"opt-level=3".to_string()));
        assert!(arrow_out.contains(&"codegen-units=8".to_string()));
        assert!(arrow_out.contains(&"embed-bitcode=no".to_string()));
        assert!(arrow_out.contains(&"debuginfo=0".to_string()));

        // Cold 3rd-party SDK crate emits native `-Os` ELF (`embed-bitcode=no`).
        let cold_in = to_vec(&[
            "--crate-name",
            "aws_sdk_s3",
            "--crate-type",
            "rlib",
            "--target",
            "x86_64-unknown-linux-gnu",
            "-C",
            "opt-level=3",
            "-C",
            "codegen-units=1",
            "-C",
            "lto=thin",
            "-C",
            "target-feature=+sse4.2",
        ]);
        let PlannedAction::Rewrite {
            args: cold_out,
            allow_sccache: cold_sccache,
            ..
        } = plan_invocation("rustc", &cold_in, &env_cfg, || None)
        else {
            panic!("expected Rewrite for cold crate");
        };
        assert!(cold_sccache);
        assert!(cold_out.contains(&"opt-level=s".to_string()));
        assert!(cold_out.contains(&"codegen-units=16".to_string()));
        assert!(cold_out.contains(&"lto=off".to_string()));
        assert!(cold_out.contains(&"embed-bitcode=no".to_string()));
        assert!(cold_out.contains(&"debuginfo=0".to_string()));
        assert_eq!(
            cold_out
                .iter()
                .filter(|x| x.as_str() == "target-feature=+sse4.2")
                .count(),
            1
        );
    }

    #[test]
    fn optimizes_unlisted_databend_crates() {
        for (name, opt_level) in [
            ("databend_storages_common_stage", "opt-level=3"),
            ("databend_common_storages_new", "opt-level=3"),
            ("databend_common_storage", "opt-level=s"),
            ("databend_common_meta_app", "opt-level=s"),
            ("databend_meta_client", "opt-level=s"),
            ("some_new_dependency", "opt-level=s"),
        ] {
            let lib = to_vec(&[
                "--crate-name",
                name,
                "--crate-type",
                "lib",
                "-C",
                "lto=thin",
            ]);
            let PlannedAction::Rewrite { args, .. } =
                plan_invocation("rustc", &lib, &test_env(), || None)
            else {
                panic!("expected Rewrite for {name}");
            };
            assert!(args.contains(&opt_level.to_string()), "{name}");
        }
    }

    #[test]
    fn rewrites_final_links_with_parallel_cached_lld_and_uncompressed_dwarf() {
        let env_cfg = test_env();
        let bin_in = to_vec(&[
            "--crate-name",
            "databend_query",
            "--crate-type",
            "bin",
            "-C",
            "opt-level=s",
            "-C",
            "lto=thin",
        ]);
        let PlannedAction::Rewrite {
            args: link_out,
            allow_sccache,
            ensure_cache_dir,
        } = plan_invocation("rustc", &bin_in, &env_cfg, || {
            Some("/sysroot/gcc-ld".to_string())
        })
        else {
            panic!("expected Rewrite for release binary");
        };
        assert!(!allow_sccache);
        assert_eq!(ensure_cache_dir.as_deref(), Some("/tmp/test-thinlto-cache"));
        assert!(link_out.contains(&"link-arg=-B/sysroot/gcc-ld".to_string()));
        assert!(link_out.contains(&"link-arg=-fuse-ld=lld".to_string()));
        assert!(link_out.contains(&"link-arg=-Wl,--thinlto-jobs=16".to_string()));
        assert!(!link_out
            .iter()
            .any(|x| x.contains("--compress-debug-sections")));
        assert!(!link_out.iter().any(|x| x.contains("--lto-")));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn marks_only_the_cache_objects_read() {
        use std::time::Duration;
        use std::time::SystemTime;

        let dir = env::temp_dir().join(format!("databend-wrapper-test-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let old = SystemTime::now() - Duration::from_secs(3600);
        for name in ["llvmcache-hit", "llvmcache-unused"] {
            let object = fs::File::create(dir.join(name)).unwrap();
            let times = fs::FileTimes::new().set_accessed(old).set_modified(old);
            object.set_times(times).unwrap();
        }

        // Opening a file without reading it does not change its access time by itself.
        let reads = cache_reads::CacheReads::watch(&dir).unwrap();
        fs::File::open(dir.join("llvmcache-hit")).unwrap();
        reads.mark_accessed();

        let hit = fs::metadata(dir.join("llvmcache-hit")).unwrap();
        let unused = fs::metadata(dir.join("llvmcache-unused")).unwrap();
        assert!(hit.accessed().unwrap() > old + Duration::from_secs(1800));
        assert_eq!(hit.modified().unwrap(), old);
        assert_eq!(unused.accessed().unwrap(), old);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn links_auxiliary_bins_without_lto_optimization() {
        let env_cfg = test_env();
        for (name, auxiliary) in [
            ("databend_planner_replay", true),
            ("databend_meta", false),
            ("databend_metactl", false),
        ] {
            let bin_in = to_vec(&[
                "--crate-name",
                name,
                "--crate-type",
                "bin",
                "-C",
                "opt-level=s",
                "-C",
                "lto=thin",
            ]);
            let PlannedAction::Rewrite { args, .. } =
                plan_invocation("rustc", &bin_in, &env_cfg, || {
                    Some("/sysroot/gcc-ld".to_string())
                })
            else {
                panic!("expected Rewrite for {name}");
            };
            for flag in ["link-arg=-Wl,--lto-O0", "link-arg=-Wl,--lto-CGO0"] {
                assert_eq!(args.contains(&flag.to_string()), auxiliary, "{name} {flag}");
            }
        }
    }
}
