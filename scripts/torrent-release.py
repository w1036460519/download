#!/usr/bin/env python3
"""在 Release 中打包、下载 Rust wrapper 所需的预编译原生依赖。"""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile


ROOT = Path(__file__).resolve().parent.parent
INSTALLED = ROOT / 'vcpkg_installed'
DIST = ROOT / 'native-dist'
DEFAULT_REPOSITORY = 'w1036460519/download'


def release_tag() -> str:
    manifest = json.loads((ROOT / 'vcpkg.json').read_text(encoding='utf-8'))
    override = next(item for item in manifest['overrides'] if item['name'] == 'libtorrent')
    version = override['version']
    if not re.fullmatch(r'\d+\.\d+\.\d+(?:#\d+)?', version):
        raise ValueError(f'libtorrent 版本格式无效：{version}')
    return 'torrent-v' + version.replace('#', '-port')


def package_root(root: Path) -> Path:
    """Cargo 目标目录下只有一个 vcpkg triplet 目录含这套头文件。"""
    matches = list(root.glob('*/include/libtorrent/version.hpp'))
    if len(matches) != 1:
        raise ValueError(f'{root} 应包含一套 libtorrent 头文件，实际 {len(matches)} 套')
    package = matches[0].parents[2]
    if not (package / 'include/boost/version.hpp').is_file() or not (package / 'lib').is_dir():
        raise ValueError(f'{package} 缺少 Boost 头文件或静态库目录')
    libraries = {path.name for path in (package / 'lib').iterdir() if path.is_file()}
    for name, variants in {
        'libtorrent': {'libtorrent-rasterbar.a', 'torrent-rasterbar.lib', 'libtorrent-rasterbar.lib'},
        'OpenSSL SSL': {'libssl.a', 'ssl.lib', 'libssl.lib'},
        'OpenSSL Crypto': {'libcrypto.a', 'crypto.lib', 'libcrypto.lib'},
    }.items():
        if libraries.isdisjoint(variants):
            raise ValueError(f'{package} 缺少 {name} 静态库')
    return package


def pack(targets: list[str]) -> None:
    DIST.mkdir(exist_ok=True)
    for target in targets:
        package = package_root(INSTALLED / target)
        archive = DIST / f'torrent-{target}.tar.gz'
        with tarfile.open(archive, 'w:gz', dereference=True) as tar:
            for entry in ('include', 'lib'):
                tar.add(package / entry, arcname=f'{package.name}/{entry}')
        print(f'已打包 {archive.name}')


def fetch(targets: list[str]) -> None:
    repository = os.environ.get('GITHUB_REPOSITORY', DEFAULT_REPOSITORY)
    tag = release_tag()
    INSTALLED.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=INSTALLED) as directory:
        downloads = Path(directory)
        command = ['gh', 'release', 'download', tag, '--repo', repository, '--dir', directory]
        for target in targets:
            command.extend(('--pattern', f'torrent-{target}.tar.gz'))
        subprocess.run(command, check=True)
        for target in targets:
            root = downloads / target
            root.mkdir()
            with tarfile.open(downloads / f'torrent-{target}.tar.gz', 'r:gz') as tar:
                tar.extractall(root, filter='data')
            package_root(root)
            destination = INSTALLED / target
            # CI 使用新目录。本地重复运行时也允许覆盖相同 triplet。
            destination.mkdir(exist_ok=True)
            shutil.copytree(root, destination, dirs_exist_ok=True)
            print(f'已同步 {tag} 的 {target}')


def main() -> None:
    # Windows runner 重定向输出时可能使用 CP1252。
    sys.stdout.reconfigure(encoding='utf-8', errors='backslashreplace')
    sys.stderr.reconfigure(encoding='utf-8', errors='backslashreplace')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=('tag', 'pack', 'fetch'))
    parser.add_argument('targets', nargs='*')
    args = parser.parse_args()
    if args.operation == 'tag':
        print(release_tag())
        return
    if not args.targets or any(not re.fullmatch(r'[a-z0-9]+(?:[_-][a-z0-9]+)*', target) for target in args.targets):
        parser.error('请传入有效的 Cargo 目标')
    (pack if args.operation == 'pack' else fetch)(args.targets)


if __name__ == '__main__':
    main()
