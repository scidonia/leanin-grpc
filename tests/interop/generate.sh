#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/../.." && pwd)"
proto_root="$script_dir/proto"
generated_dir="$script_dir/generated"
protoc_bin="${PROTOC:-protoc}"
lean4_plugin="${LEAN4_PLUGIN:-}"
grpc_plugin="${GRPC_PLUGIN:-}"
check_only=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --check)
      check_only=true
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
  grpc_plugin="$repo_root/codegen/.lake/build/bin/protoc-gen-lean4-grpc"
  if [[ ! -x "$grpc_plugin" ]]; then
    echo "generate.sh: building protoc-gen-lean4-grpc" >&2
    (cd "$repo_root/codegen" && lake build protoc-gen-lean4-grpc)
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

tmp_dir="$(mktemp -d)"
trap 'rm -rf -- "$tmp_dir"' EXIT
mkdir -p "$tmp_dir/Interop"

"$protoc_bin" \
  --plugin="protoc-gen-lean4=$lean4_plugin" \
  --plugin="protoc-gen-lean4-grpc=$grpc_plugin" \
  --proto_path="$proto_root" \
  --lean4_out="$tmp_dir/Interop" \
  --lean4_opt=lean4_prefix=Interop \
  --lean4-grpc_out="$tmp_dir/Interop" \
  --lean4-grpc_opt=lean4_prefix=Interop \
  "${proto_files[@]}"

if $check_only; then
  if [[ ! -d "$generated_dir/Interop" ]]; then
    echo "FAIL interop-generate: checked-in generated directory is missing: $generated_dir/Interop" >&2
    exit 1
  fi
  if ! diff -ru "$generated_dir/Interop" "$tmp_dir/Interop" >"$tmp_dir/diff.txt"; then
    cat "$tmp_dir/diff.txt" >&2
    echo "FAIL interop-generate: regenerated files differ from checked-in files" >&2
    exit 1
  fi
  for rel in \
    Interop/helloworld.lean \
    Interop/helloworldGrpc.lean; do
    if [[ ! -s "$tmp_dir/$rel" ]]; then
      echo "FAIL interop-generate: expected generated file missing or empty: $rel" >&2
      exit 1
    fi
  done
  # Compare the complete file lists too, so an empty or extra file cannot hide behind diff.
  expected_list="$tmp_dir/expected.txt"
  actual_list="$tmp_dir/actual.txt"
  (cd "$tmp_dir" && find Interop -type f | LC_ALL=C sort) >"$expected_list"
  (cd "$generated_dir" && find Interop -type f | LC_ALL=C sort) >"$actual_list"
  if ! diff -u "$expected_list" "$actual_list"; then
    echo "FAIL interop-generate: checked-in generated file list differs" >&2
    exit 1
  fi
  pattern='/home/|/tmp/|[0-9]{4}-[0-9]{2}-[0-9]{2}T'
  control="$tmp_dir/control.txt"
  printf 'alpha\n/home/example/project\n2026-12-27T12:00:00Z\n' >"$control"
  if ! grep -Eq "$pattern" "$control"; then
    echo "FAIL interop-generate: forbidden-pattern detector did not match its positive control" >&2
    exit 1
  fi
  if grep -REn --include='*.lean' "$pattern" "$generated_dir/Interop" >&2; then
    echo "FAIL interop-generate: checked-in generated files contain an absolute path or timestamp" >&2
    exit 1
  fi
  if grep -REn --include='*.lean' "$pattern" "$tmp_dir/Interop" >&2; then
    echo "FAIL interop-generate: regenerated files contain an absolute path or timestamp" >&2
    exit 1
  fi
  echo "PASS interop-generate"
  exit 0
fi

mkdir -p "$generated_dir"
rm -rf -- "$generated_dir/Interop"
mv "$tmp_dir/Interop" "$generated_dir/Interop"
