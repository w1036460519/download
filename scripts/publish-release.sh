#!/usr/bin/env bash
# 两种构建按完整标签复用 Release，依赖包不占用仓库的 Latest 标记。
set -euo pipefail

tag=$1
shift
assets=("$@")
options=(--draft=false --prerelease=false)
case "$tag" in
  wrapper-v*) description="Rust wrapper"; expected=9 ;;
  torrent-v*) description="Prebuilt libtorrent, Boost and OpenSSL"; expected=11; options+=(--latest=false) ;;
  *) echo "::error::未知发布标签 $tag"; exit 1 ;;
esac

# macOS 和 iOS 模拟器的依赖按架构分别打包，wrapper 则已合并为通用库。
if (( ${#assets[@]} != expected )); then
  echo "::error::$tag 需要 $expected 个压缩包，实际 ${#assets[@]} 个"
  exit 1
fi
for asset in "${assets[@]}"; do
  if [[ ! -s "$asset" ]]; then
    echo "::error::产物缺失或为空 $asset"
    exit 1
  fi
done

repo="$GITHUB_REPOSITORY"
ref="refs/tags/$tag"
previous=$(git ls-remote --refs origin "$ref" | cut -f1)
echo "发布 ${tag}，原标签 ${previous:-不存在}，当前提交 $GITHUB_SHA"

# 同时查找正式版和上次中断留下的草稿。查询失败时直接退出。
release_id=$(gh api --paginate "repos/$repo/releases?per_page=100" \
  --jq ".[] | select(.tag_name == \"$tag\") | .id")
if [[ -z "$release_id" ]]; then
  gh release create "$tag" --repo "$repo" --target "$GITHUB_SHA" --title "$tag" --draft
elif [[ ! "$release_id" =~ ^[0-9]+$ ]]; then
  echo "::error::$tag 对应多个 Release，请先检查重复草稿"
  exit 1
fi

# 保留已有 Release，覆盖同名资产。失败后可重跑同一版本。
gh release upload "$tag" "${assets[@]}" --repo "$repo" --clobber

# --target 不会移动已有标签。仅当远端仍为刚才读到的提交时才允许更新。
if [[ "$previous" != "$GITHUB_SHA" ]]; then
  git push --force-with-lease="$ref:$previous" origin "$GITHUB_SHA:$ref"
fi
gh release edit "$tag" --repo "$repo" \
  --title "$tag" --notes "$description build for $GITHUB_SHA." "${options[@]}"

# 读取正式 Release，逐个核对上传的压缩包。
published=$(gh api "repos/$repo/releases/tags/$tag")
actual=$(git ls-remote --refs origin "$ref" | cut -f1)
if [[ "$actual" != "$GITHUB_SHA" ]] || ! jq -e --arg sha "$GITHUB_SHA" \
  '(.draft == false) and (.prerelease == false) and (.body | contains($sha))' <<< "$published" >/dev/null; then
  echo "::error::$tag 发布状态或提交校验失败"
  exit 1
fi
for asset in "${assets[@]}"; do
  name=${asset##*/}
  digest=$(sha256sum "$asset" | cut -d' ' -f1)
  if ! jq -e --arg name "$name" --arg digest "sha256:$digest" \
    'any(.assets[]; .name == $name and .state == "uploaded" and .digest == $digest)' \
    <<< "$published" >/dev/null; then
    echo "::error::$name 缺失或 SHA256 不一致"
    exit 1
  fi
  echo "校验通过 $name $digest"
done
