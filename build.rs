use std::{
    env,
    path::{Path, PathBuf},
};

fn main() {
    for key in [
        "LIBTORRENT_DIR",
        "LIBTORRENT_DEPS_DIR",
        "VCPKG_INSTALLED_DIR",
        "VCPKG_TARGET_TRIPLET",
    ] {
        println!("cargo:rerun-if-env-changed={key}");
    }
    println!("cargo:rerun-if-changed=src/torrent/metadata.cpp");

    let target = env::var("TARGET").expect("Cargo target");
    let triplet = env::var("VCPKG_TARGET_TRIPLET").unwrap_or_else(|_| triplet(&target).to_owned());
    let install_root = env::var_os("VCPKG_INSTALLED_DIR");
    let installed = install_root
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("vcpkg_installed"))
        .join(&triplet);
    let project = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let local = project.join("../../self/download/download_wrapper");
    // 本机按架构安装的 libtorrent 独立于旧 wrapper，cargo clean 不会移除它。
    let mut prebuilt = project.join("../tools/libtorrent").join(&triplet);
    if !prebuilt.join("include/libtorrent/version.hpp").is_file() {
        prebuilt = local.join("build-libtorrent/macos-universal");
    }
    let manual = env::var_os("LIBTORRENT_DIR").map(PathBuf::from);
    let adjacent = install_root.is_none()
        && target.ends_with("-apple-darwin")
        && !installed.join("include/libtorrent/version.hpp").is_file()
        && prebuilt.join("include/libtorrent/version.hpp").is_file();
    let torrent = manual.clone().unwrap_or_else(|| {
        if adjacent {
            prebuilt
        } else {
            installed.clone()
        }
    });
    let deps = env::var_os("LIBTORRENT_DEPS_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            if adjacent {
                local.join("vcpkg_installed").join(&triplet)
            } else {
                installed
            }
        });

    println!(
        "cargo:rerun-if-changed={}",
        torrent.join("include/libtorrent/version.hpp").display()
    );
    assert!(
        torrent.join("include/libtorrent/version.hpp").is_file(),
        "libtorrent headers not found for {target} ({triplet}) at {}. Install vcpkg dependencies or set LIBTORRENT_DIR.",
        torrent.display()
    );
    assert!(
        deps.join("include/boost/version.hpp").is_file(),
        "Boost headers not found at {}. Set LIBTORRENT_DEPS_DIR.",
        deps.display()
    );
    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++17")
        .file("src/torrent/metadata.cpp")
        .include(torrent.join("include"))
        .include(deps.join("include"));
    if manual.is_some() || adjacent {
        // 与现有预编译 libtorrent 包的头文件和 Cargo 目标使用同一 ABI。
        build
            .define("TORRENT_ABI_VERSION", "2")
            .define("TORRENT_USE_OPENSSL", None)
            .define("TORRENT_USE_LIBCRYPTO", None)
            .define("TORRENT_SSL_PEERS", None)
            .define("TORRENT_USE_RTC", "0")
            .define("TORRENT_USE_I2P", "0")
            .define("BOOST_ASIO_NO_DEPRECATED", None);
    }
    if target.contains("android") {
        build
            .cpp_link_stdlib("c++_static")
            .cpp_link_stdlib_static(true);
    }
    if target.contains("windows") {
        build
            .define("NOMINMAX", None)
            .define("WIN32_LEAN_AND_MEAN", None)
            .define("_WIN32_WINNT", "0x0601");
    }
    if target.ends_with("-msvc") {
        build.flag("/EHsc");
    }
    build.compile("torrent_metadata");

    for dir in [&torrent, &deps] {
        println!(
            "cargo:rustc-link-search=native={}",
            dir.join("lib").display()
        );
    }
    link_static(&torrent, &["torrent-rasterbar", "libtorrent-rasterbar"]);
    link_static(&deps, &["ssl", "libssl"]);
    link_static(&deps, &["crypto", "libcrypto"]);
    if target.contains("android") {
        // NDK 的 libc++_static 不包含异常处理和 RTTI，需同时链接 libc++abi。
        println!("cargo:rustc-link-lib=static:-bundle=c++abi");
        // 不允许把缺少强符号的动态库发布给 App。
        println!("cargo:rustc-link-arg-cdylib=-Wl,-z,defs");
    }
    if target.contains("apple") {
        for framework in ["CoreFoundation", "SystemConfiguration"] {
            println!("cargo:rustc-link-lib=framework={framework}");
        }
    }
    if target.contains("windows") {
        for lib in [
            "ws2_32", "mswsock", "iphlpapi", "crypt32", "bcrypt", "advapi32", "user32",
        ] {
            println!("cargo:rustc-link-lib={lib}");
        }
    }
}

fn link_static(root: &Path, names: &[&str]) {
    let directory = root.join("lib");
    let name = names.iter().find(|name| {
        directory.join(format!("lib{name}.a")).is_file()
            || directory.join(format!("{name}.lib")).is_file()
            || directory.join(format!("lib{name}.lib")).is_file()
    });
    let name =
        name.unwrap_or_else(|| panic!("缺少 {} 静态库，目录 {}", names[0], directory.display()));
    let name = if directory.join(format!("{name}.lib")).is_file()
        || directory.join(format!("lib{name}.a")).is_file()
    {
        name.to_string()
    } else {
        format!("lib{name}")
    };
    println!("cargo:rustc-link-lib=static={name}");
}

fn triplet(target: &str) -> &'static str {
    match target {
        "aarch64-apple-darwin" => "arm64-osx",
        "x86_64-apple-darwin" => "x64-osx",
        "aarch64-apple-ios" => "arm64-ios",
        "aarch64-apple-ios-sim" => "arm64-ios-simulator",
        "x86_64-apple-ios" => "x64-ios",
        "aarch64-linux-android" => "arm64-android",
        "x86_64-linux-android" => "x64-android",
        "aarch64-unknown-linux-gnu" => "arm64-linux",
        "x86_64-unknown-linux-gnu" => "x64-linux",
        "aarch64-pc-windows-msvc" => "arm64-windows-static-md",
        "x86_64-pc-windows-msvc" => "x64-windows-static-md",
        _ => panic!("不支持的 libtorrent 构建目标: {target}"),
    }
}
