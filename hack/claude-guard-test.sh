#!/usr/bin/env bash
# Table-driven test for hack/claude-guard.sh.
# Usage: bash hack/claude-guard-test.sh   (exit 0 = all cases pass)

set -u

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
guard="$script_dir/claude-guard.sh"
export CLAUDE_PROJECT_DIR
CLAUDE_PROJECT_DIR=$(cd "$script_dir/.." && pwd)

pass=0
fail=0

# check <expected-exit> <description> <tool> <field> <value>
#   field is the .tool_input key: file_path, notebook_path or command.
check() {
  local want=$1 desc=$2 tool=$3 field=$4 value=$5 json got
  json=$(jq -cn --arg t "$tool" --arg f "$field" --arg v "$value" \
    '{tool_name: $t, tool_input: {($f): $v}}')
  bash "$guard" <<<"$json" >/dev/null 2>&1
  got=$?
  if [ "$got" -eq "$want" ]; then
    pass=$((pass + 1))
  else
    fail=$((fail + 1))
    echo "FAIL: $desc (want exit $want, got $got)"
  fi
}

root=$CLAUDE_PROJECT_DIR

# --- generated / vendored paths: blocked ---
check 2 "vendor file"                    Edit         file_path "vendor/foo/bar.go"
check 2 "vendor file, absolute"          Write        file_path "$root/vendor/modules.txt"
check 2 "vendor via ./ and .. traversal" Edit         file_path "./internal/../vendor/foo/bar.go"
check 2 "deepcopy"                       Edit         file_path "api/v1alpha1/zz_generated.deepcopy.go"
check 2 "deepcopy, nested group dir"     MultiEdit    file_path "api/group/v1/zz_generated.deepcopy.go"
check 2 "CRD base"                       Write        file_path "config/crd/bases/x.yaml"
check 2 "RBAC role"                      Edit         file_path "config/rbac/role.yaml"
check 2 "PROJECT"                        Write        file_path "PROJECT"
check 2 "notebook under vendor"          NotebookEdit notebook_path "vendor/x/y.ipynb"

# --- env files: blocked ---
check 2 ".env"                           Write        file_path ".env"
check 2 "site.env"                       Edit         file_path "site.env"
check 2 "prefixed site.env"              Edit         file_path "hack/prod-site.env"

# --- hand-edited sources: allowed ---
check 0 "AGENTS.md"                      Edit         file_path "AGENTS.md"
check 0 "controller source"              Edit         file_path "internal/controller/foo.go"
check 0 "controller source, absolute"    Write        file_path "$root/internal/controller/foo.go"
check 0 "hand-written types"             Edit         file_path "api/v1alpha1/etcdcluster_types.go"
check 0 "sample CR"                      Edit         file_path "config/samples/x.yaml"
check 0 "traversal that leaves vendor"   Edit         file_path "vendor/../AGENTS.md"
check 0 "vendor-like name outside dir"   Edit         file_path "docs/vendor/notes.md"
check 0 "path outside the repo"          Write        file_path "/tmp/scratch.txt"

# --- Bash: blocked ---
check 2 "git push"                       Bash         command "git push"
check 2 "git push with remote/branch"    Bash         command "git push origin HEAD"
check 2 "git push after &&"              Bash         command "make test && git push --force"
check 2 "git -C dir push"                Bash         command "git -C /tmp/x push"
check 2 "cat site.env"                   Bash         command "cat ../harness/site.env"
check 2 "source site.env"                Bash         command "source ./prod/site.env"
check 2 "cat .env"                       Bash         command "cat .env"

# --- Bash: allowed ---
check 0 "make test"                      Bash         command "make test"
check 0 "go mod vendor"                  Bash         command "go mod vendor"
check 0 "go env"                         Bash         command "go env GOFLAGS"
check 0 "git status"                     Bash         command "git status --short"
check 0 "git diff"                       Bash         command "git diff HEAD~1"
check 0 "git commit"                     Bash         command "git commit -m 'docs: update'"
check 0 "git log grep"                   Bash         command "git log --grep push"
check 0 "make api-lint"                  Bash         command "make api-lint"

# --- other tools and empty input: allowed ---
check 0 "Read is not guarded"            Read         file_path "vendor/modules.txt"
check 0 "Edit without a path"            Edit         file_path ""

# --- malformed input: fail closed ---
for bad in "not json" "" "[1,2]" "{\"tool_name\": "; do
  bash "$guard" <<<"$bad" >/dev/null 2>&1
  got=$?
  if [ "$got" -eq 2 ]; then
    pass=$((pass + 1))
  else
    fail=$((fail + 1))
    echo "FAIL: malformed JSON '$bad' (want exit 2, got $got)"
  fi
done

# --- the block message is actionable ---
msg=$(jq -cn '{tool_name:"Edit", tool_input:{file_path:"vendor/foo/bar.go"}}' | bash "$guard" 2>&1 >/dev/null)
if [[ $msg == *"make manifests generate"* && $msg == *"go mod vendor"* && $msg == *"vendor/foo/bar.go"* ]]; then
  pass=$((pass + 1))
else
  fail=$((fail + 1))
  echo "FAIL: block message is not actionable: $msg"
fi

echo "claude-guard-test: $pass passed, $fail failed"
[ "$fail" -eq 0 ]
