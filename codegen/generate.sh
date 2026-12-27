#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/.." && pwd)"
proto_root="$repo_root/tests/codegen/proto"
out_dir="$repo_root/tests/codegen/fixtures"
protoc_bin="${PROTOC:-protoc}"
lean4_plugin="${LEAN4_PLUGIN:-}"
grpc_plugin="${GRPC_PLUGIN:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --out)
      if [[ $# -lt 2 ]]; then
        echo "generate.sh: --out requires a directory" >&2
        exit 2
      fi
      out_dir="$2"
      shift 2
      ;;
    --out=*)
      out_dir="${1#--out=}"
      shift
      ;;
    *)
      echo "generate.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if ! command -v "$protoc_bin" >/dev/null 2>&1; then
  echo "generate.sh: protoc is not available: $protoc_bin" >&2
  exit 1
fi

if [[ -z "$lean4_plugin" ]]; then
  lean4_plugin="$repo_root/.lake/packages/protobuf/.lake/build/bin/protoc-gen-lean4"
  if [[ ! -x "$lean4_plugin" ]]; then
    if [[ ! -d "$repo_root/.lake/packages/protobuf" ]]; then
      echo "generate.sh: materializing root dependencies" >&2
      (cd "$repo_root" && lake build GrpcLeanin)
    fi
    echo "generate.sh: building upstream protoc-gen-lean4" >&2
    (cd "$repo_root/.lake/packages/protobuf" && lake build Plugin)
  fi
fi
if [[ ! -x "$lean4_plugin" ]]; then
  echo "generate.sh: upstream plugin is not executable: $lean4_plugin" >&2
  exit 1
fi

if [[ -z "$grpc_plugin" ]]; then
  grpc_plugin="$script_dir/.lake/build/bin/protoc-gen-lean4-grpc"
  if [[ ! -x "$grpc_plugin" ]]; then
    echo "generate.sh: building protoc-gen-lean4-grpc" >&2
    (cd "$script_dir" && lake build protoc-gen-lean4-grpc)
  fi
fi
if [[ ! -x "$grpc_plugin" ]]; then
  echo "generate.sh: grpc plugin is not executable: $grpc_plugin" >&2
  exit 1
fi

mapfile -t proto_files < <(
  cd "$proto_root"
  find . -type f -name '*.proto' -print | sed 's#^\./##' | LC_ALL=C sort
)
if [[ ${#proto_files[@]} -eq 0 ]]; then
  echo "generate.sh: no .proto files found under $proto_root" >&2
  exit 1
fi

mkdir -p "$out_dir"
out_dir="$(cd -- "$out_dir" && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf -- "$tmp_dir"' EXIT
mkdir -p "$tmp_dir/CodegenFixture"

"$protoc_bin" \
  --plugin="protoc-gen-lean4=$lean4_plugin" \
  --plugin="protoc-gen-lean4-grpc=$grpc_plugin" \
  --proto_path="$proto_root" \
  --lean4_out="$tmp_dir/CodegenFixture" \
  --lean4_opt=lean4_prefix=CodegenFixture \
  --lean4-grpc_out="$tmp_dir/CodegenFixture" \
  --lean4-grpc_opt=lean4_prefix=CodegenFixture \
  "${proto_files[@]}"

rm -rf -- "$out_dir/CodegenFixture"
mv "$tmp_dir/CodegenFixture" "$out_dir/CodegenFixture"
