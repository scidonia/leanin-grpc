#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "$script_dir/../.." && pwd)"
codegen_dir="$repo_root/codegen"
fixtures_dir="$script_dir/fixtures"
proto_dir="$script_dir/proto"
probes_dir="$script_dir/probes"
grpc_plugin="$codegen_dir/.lake/build/bin/protoc-gen-lean4-grpc"
lean4_plugin="$repo_root/.lake/packages/protobuf/.lake/build/bin/protoc-gen-lean4"
leanin_dynlib="$repo_root/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so"

tmp_dirs=()
cleanup() {
  if [[ ${#tmp_dirs[@]} -gt 0 ]]; then
    rm -rf -- "${tmp_dirs[@]}"
  fi
}
trap cleanup EXIT

TMP_PATH=""
new_tmp() {
  TMP_PATH="$(mktemp -d)"
  tmp_dirs+=("$TMP_PATH")
}

fail() {
  echo "FAIL $*" >&2
  exit 1
}

pass() {
  echo "PASS $*"
}

ensure_grpc_plugin() {
  if [[ ! -x "$grpc_plugin" ]]; then
    (cd "$codegen_dir" && lake build protoc-gen-lean4-grpc) >&2 ||
      fail "build: protoc-gen-lean4-grpc failed"
  fi
  [[ -x "$grpc_plugin" ]] || fail "build: plugin executable missing: $grpc_plugin"
}

quiet_build() {
  local log label
  new_tmp
  log="$TMP_PATH/build.log"
  label="$1"
  shift
  if ! "$@" >"$log" 2>&1; then
    cat "$log" >&2
    fail "$label"
  fi
}

run_build() {
  quiet_build "build: root lake build GrpcLeanin failed" \
    bash -c 'cd "$1" && lake build GrpcLeanin' _ "$repo_root"
  quiet_build "build: codegen lake build failed" \
    bash -c 'cd "$1" && lake build protoc-gen-lean4-grpc' _ "$codegen_dir"
  [[ -x "$grpc_plugin" ]] || fail "build: plugin executable missing: $grpc_plugin"
  if [[ ! -x "$lean4_plugin" ]]; then
    quiet_build "build: upstream Plugin build failed" \
      bash -c 'cd "$1" && lake build Plugin' _ "$repo_root/.lake/packages/protobuf"
  fi
  [[ -x "$lean4_plugin" ]] || fail "build: upstream plugin executable missing: $lean4_plugin"
  cmp "$codegen_dir/proto/google/protobuf/descriptor.proto" \
    "$repo_root/.lake/packages/protobuf/proto/google/protobuf/descriptor.proto" ||
    fail "build: vendored descriptor.proto differs from pinned protobuf source"
  cmp "$codegen_dir/proto/google/protobuf/compiler/plugin.proto" \
    "$repo_root/.lake/packages/protobuf/proto/google/protobuf/compiler/plugin.proto" ||
    fail "build: vendored plugin.proto differs from pinned protobuf source"
  pass build
}

run_determinism() {
  local tmp
  new_tmp
  tmp="$TMP_PATH"
  local out="$tmp/out"
  mkdir -p "$out"
  "$codegen_dir/generate.sh" --out "$out" >&2 || fail "determinism: generate.sh failed"
  if ! diff -ru "$fixtures_dir" "$out" >"$tmp/diff.txt"; then
    cat "$tmp/diff.txt" >&2
    fail "determinism: regenerated fixtures differ from checked-in fixtures"
  fi
  local rel
  for rel in \
    CodegenFixture/codegenfixture/v1/common.lean \
    CodegenFixture/codegenfixture/v1/echo.lean \
    CodegenFixture/codegenfixture/v1/echoGrpc.lean \
    CodegenFixture/codegenfixture/v1/only_messages.lean; do
    [[ -s "$out/$rel" ]] || fail "determinism: expected generated file missing or empty: $rel"
  done
  [[ ! -e "$out/CodegenFixture/codegenfixture/v1/only_messagesGrpc.lean" ]] ||
    fail "determinism: service module generated for a file with no service"
  local pattern='/home/|/tmp/|[0-9]{4}-[0-9]{2}-[0-9]{2}T'
  local control="$tmp/control.txt"
  printf 'alpha\n/home/example/project\n2026-12-27T12:00:00Z\n' >"$control"
  grep -Eq "$pattern" "$control" ||
    fail "determinism: forbidden-pattern detector did not match its positive control"
  if grep -REn --include='*.lean' "$pattern" "$fixtures_dir/CodegenFixture" >&2; then
    fail "determinism: checked-in fixture contains an absolute path or timestamp"
  fi
  if grep -REn --include='*.lean' "$pattern" "$out/CodegenFixture" >&2; then
    fail "determinism: regenerated fixture contains an absolute path or timestamp"
  fi
  pass determinism
}

run_surface() {
  local f="$fixtures_dir/CodegenFixture/codegenfixture/v1/echoGrpc.lean"
  local only="$fixtures_dir/CodegenFixture/codegenfixture/v1/only_messages.lean"
  [[ -s "$f" ]] || fail "surface: missing generated service module: $f"
  [[ -s "$only" ]] || fail "surface: positive control missing generated message module: $only"
  grep -Fq '«OnlyMessage»' "$only" ||
    fail "surface: positive control did not find a generated message declaration"
  [[ ! -e "$fixtures_dir/CodegenFixture/codegenfixture/v1/only_messagesGrpc.lean" ]] ||
    fail "surface: negative control found service module for only_messages.proto"

  assert_line() {
    grep -Fqx -- "$1" "$f" || fail "surface: missing exact line: $1"
  }
  assert_contains() {
    grep -Fq -- "$1" "$f" || fail "surface: missing text: $1"
  }

  assert_line 'import Grpc'
  assert_line 'import GrpcLeanin'
  assert_line 'import LeanIn.Task.Basic'
  assert_line 'import Protobuf'
  assert_line 'import «CodegenFixture».«codegenfixture».«v1».«common»'
  assert_line 'import «CodegenFixture».«codegenfixture».«v1».«echo»'
  assert_line 'namespace «codegenfixture».«v1»'
  assert_line 'end «codegenfixture».«v1»'
  assert_line 'structure «EchoServiceClient» where'
  assert_line '  channel : GrpcLeanin.Channel'
  assert_line 'structure «WatchStream» where'
  assert_line '  inner : GrpcLeanin.ServerStream'
  assert_line 'structure «UploadSender» where'
  assert_line '  inner : GrpcLeanin.ClientStream'
  assert_line 'structure «ChatCall» where'
  assert_line '  inner : GrpcLeanin.BidiCall'
  assert_line 'namespace «WatchStream»'
  assert_line 'namespace «UploadSender»'
  assert_line 'namespace «ChatCall»'
  assert_line 'namespace «EchoServiceClient»'
  assert_line 'end «EchoServiceClient»'
  assert_contains 'def «SayHello» (client : «EchoServiceClient») (request : «codegenfixture».«v1».«EchoRequest»)'
  assert_contains 'def «Watch» (client : «EchoServiceClient») (request : «codegenfixture».«v1».«SharedRequest»)'
  assert_contains 'def «Upload» (client : «EchoServiceClient»)'
  assert_contains 'def «Chat» (client : «EchoServiceClient»)'
  assert_contains 'GrpcLeanin.Error.protocol'
  assert_contains 'Protobuf.encode'
  assert_contains 'Protobuf.decodeThe'
  assert_contains 'GrpcLeanin.unary client.channel "/codegenfixture.v1.EchoService/SayHello" payload options'
  assert_contains 'GrpcLeanin.ServerStream.open client.channel "/codegenfixture.v1.EchoService/Watch" payload options'
  assert_contains 'GrpcLeanin.ClientStream.open client.channel "/codegenfixture.v1.EchoService/Upload" options'
  assert_contains 'GrpcLeanin.BidiCall.open client.channel "/codegenfixture.v1.EchoService/Chat" options'
  assert_contains 'Owner-lane rule:'
  local rule_count
  rule_count="$(grep -Fc 'Owner-lane rule:' "$f")"
  [[ "$rule_count" -eq 4 ]] || fail "surface: expected 4 Owner-lane rule docs, found $rule_count"
  pass surface
}

run_compile() {
  quiet_build "compile: root lake build GrpcLeanin failed" \
    bash -c 'cd "$1" && lake build GrpcLeanin' _ "$repo_root"
  [[ -f "$leanin_dynlib" ]] || fail "compile: LeanIn runtime library missing: $leanin_dynlib"
  local base_lean_path
  base_lean_path="$(cd "$repo_root" && lake env printenv LEAN_PATH)"
  [[ -n "$base_lean_path" ]] || fail "compile: lake env printenv LEAN_PATH returned empty"

  local tmp
  new_tmp
  tmp="$TMP_PATH"
  cp -R "$fixtures_dir/CodegenFixture" "$tmp/CodegenFixture"
  cp "$script_dir/FixtureCheck.lean" "$tmp/FixtureCheck.lean"

  compile_module() {
    local rel="$1"
    local out_rel="${rel%.lean}.olean"
    if ! LEAN_PATH="$tmp:$base_lean_path" lean \
        --load-dynlib="$leanin_dynlib" --root="$tmp" \
        -o "$tmp/$out_rel" "$tmp/$rel" >"$tmp/lean.out" 2>&1; then
      cat "$tmp/lean.out" >&2
      fail "compile: failed to compile $rel"
    fi
  }

  compile_module CodegenFixture/codegenfixture/v1/common.lean
  compile_module CodegenFixture/codegenfixture/v1/only_messages.lean
  compile_module CodegenFixture/codegenfixture/v1/echo.lean
  compile_module CodegenFixture/codegenfixture/v1/echoGrpc.lean

  if ! (cd "$tmp" && LEAN_PATH="$tmp:$base_lean_path" lean \
      --load-dynlib="$leanin_dynlib" --root="$tmp" FixtureCheck.lean) >"$tmp/check.out" 2>&1; then
    cat "$tmp/check.out" >&2
    fail "compile: FixtureCheck.lean failed to elaborate"
  fi
  if find "$fixtures_dir" \( -name '*.olean' -o -name '*.ilean' -o -name '*.ir' \) -print | grep -q .; then
    fail "compile: build artifacts were written into checked-in fixtures"
  fi
  pass compile
}

run_errors() {
  ensure_grpc_plugin
  local tmp
  new_tmp
  tmp="$TMP_PATH"
  local proto_plugin="$codegen_dir/proto/google/protobuf/compiler/plugin.proto"
  local proto_root="$codegen_dir/proto"

  encode_textproto() {
    local input="$1" output="$2"
    protoc --proto_path="$proto_root" \
      --encode=google.protobuf.compiler.CodeGeneratorRequest \
      "$proto_plugin" <"$input" >"$output" ||
      fail "errors: protoc failed to encode request from $input"
  }

  decode_response() {
    local response="$1" output="$2"
    protoc --proto_path="$proto_root" \
      --decode=google.protobuf.compiler.CodeGeneratorResponse \
      "$proto_plugin" <"$response" >"$output" ||
      fail "errors: protoc failed to decode plugin response"
  }

  run_plugin_expect_zero() {
    local request="$1" response="$2" label="$3"
    local rc=0
    "$grpc_plugin" <"$request" >"$response" 2>"$tmp/$label.stderr" || rc=$?
    if [[ "$rc" -ne 0 ]]; then
      cat "$tmp/$label.stderr" >&2
      fail "errors: plugin exited nonzero ($rc) for $label"
    fi
  }

  assert_error_response() {
    local response="$1" expected="$2" label="$3"
    local text="$tmp/$label.decoded"
    decode_response "$response" "$text"
    grep -q '^error:' "$text" || fail "errors: $label response has no error field"
    grep -Fq -- "$expected" "$text" ||
      fail "errors: $label response error does not contain: $expected"
    grep -Fq 'supported_features: 3' "$text" ||
      fail "errors: $label response missing supported_features: 3"
    grep -Fq 'minimum_edition: 1000' "$text" ||
      fail "errors: $label response missing minimum_edition: 1000"
    grep -Fq 'maximum_edition: 1001' "$text" ||
      fail "errors: $label response missing maximum_edition: 1001"
    if grep -q '^name:' "$text"; then
      fail "errors: $label error response unexpectedly listed an output file"
    fi
  }

  run_probe() {
    local label="$1" expected="$2"
    local request="$tmp/$label.req"
    local response="$tmp/$label.resp"
    encode_textproto "$probes_dir/$label.textproto" "$request"
    run_plugin_expect_zero "$request" "$response" "$label"
    assert_error_response "$response" "$expected" "$label"
  }

  run_probe invalid-prefix 'lean4_prefix must be a dot-separated ASCII Lean module name'
  run_probe unsafe-identifier 'invalid protobuf identifier'
  run_probe service-type-collision 'name collision'
  run_probe method-member-collision 'name collision'
  run_probe handle-method-collision 'name collision'
  run_probe unresolved-type 'unresolved message type'
  run_probe non-message-type 'is not a message type'
  run_probe non-target-type 'which is not listed in file_to_generate'
  run_probe duplicate-target 'is listed more than once'
  run_probe missing-descriptor 'was not found in protoc input'
  run_probe invalid-path 'protobuf file name'

  # Missing prefix.
  printf 'file_to_generate: "a.proto"\nproto_file { name: "a.proto" }\n' >"$tmp/missing-prefix.textproto"
  encode_textproto "$tmp/missing-prefix.textproto" "$tmp/missing-prefix.req"
  run_plugin_expect_zero "$tmp/missing-prefix.req" "$tmp/missing-prefix.resp" missing-prefix
  assert_error_response "$tmp/missing-prefix.resp" 'lean4_prefix is not specified' missing-prefix

  # Duplicate proto_file descriptor.
  printf 'file_to_generate: "a.proto"\nparameter: "lean4_prefix=CodegenFixture"\nproto_file { name: "a.proto" }\nproto_file { name: "a.proto" }\n' >"$tmp/duplicate-descriptor.textproto"
  encode_textproto "$tmp/duplicate-descriptor.textproto" "$tmp/duplicate-descriptor.req"
  run_plugin_expect_zero "$tmp/duplicate-descriptor.req" "$tmp/duplicate-descriptor.resp" duplicate-descriptor
  assert_error_response "$tmp/duplicate-descriptor.resp" 'proto_file descriptor name' duplicate-descriptor

  # Malformed raw bytes and invalid UTF-8 in request strings.
  printf '\xff\xff\xff' >"$tmp/malformed.req"
  run_plugin_expect_zero "$tmp/malformed.req" "$tmp/malformed.resp" malformed
  assert_error_response "$tmp/malformed.resp" 'malformed CodeGeneratorRequest' malformed

  printf '\x12\x02\xc3\x28' >"$tmp/invalid-utf8.req"
  run_plugin_expect_zero "$tmp/invalid-utf8.req" "$tmp/invalid-utf8.resp" invalid-utf8
  assert_error_response "$tmp/invalid-utf8.resp" 'malformed CodeGeneratorRequest' invalid-utf8

  # Protoc-driven error: the plugin reports a normal CodeGeneratorResponse error and
  # exits 0, so protoc must not diagnose a plugin process failure.
  mkdir -p "$tmp/drive/out"
  cat >"$tmp/drive/proto.proto" <<'EOF'
syntax = "proto3";
package drive;
message Req { string text = 1; }
service S { rpc M (Req) returns (Req); }
EOF
  local drive_rc=0
  if protoc \
      --plugin="protoc-gen-lean4-grpc=$grpc_plugin" \
      --proto_path="$tmp/drive" \
      --lean4-grpc_out="$tmp/drive/out" \
      --lean4-grpc_opt=lean4_prefix=bad-prefix \
      "$tmp/drive/proto.proto" >"$tmp/drive/protoc.log" 2>&1; then
    drive_rc=0
  else
    drive_rc=$?
  fi
  [[ "$drive_rc" -ne 0 ]] ||
    fail "errors: protoc-driven error unexpectedly succeeded; plugin response error was not reported"
  if grep -Fq 'Plugin failed with status code' "$tmp/drive/protoc.log"; then
    cat "$tmp/drive/protoc.log" >&2
    fail "errors: protoc reported a plugin process failure instead of a response error"
  fi
  grep -Fq 'lean4_prefix must be a dot-separated ASCII Lean module name' "$tmp/drive/protoc.log" ||
    { cat "$tmp/drive/protoc.log" >&2; fail "errors: protoc-driven error did not carry the plugin diagnostic"; }
  pass errors
}

mode="${1:-all}"
if [[ $# -gt 1 ]]; then
  fail "usage: check.sh [all|build|determinism|surface|compile|errors]"
fi

case "$mode" in
  all)
    run_build
    run_determinism
    run_surface
    run_compile
    run_errors
    ;;
  build) run_build ;;
  determinism) run_determinism ;;
  surface) run_surface ;;
  compile) run_compile ;;
  errors) run_errors ;;
  *)
    fail "usage: check.sh [all|build|determinism|surface|compile|errors]"
    ;;
esac
