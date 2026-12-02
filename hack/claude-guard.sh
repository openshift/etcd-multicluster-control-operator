#!/usr/bin/env bash
# PreToolUse guard for Claude Code (wired in .claude/settings.json).
#
# Reads the hook JSON on stdin. Exit 0 allows the tool call; exit 2 blocks it
# and returns stderr to the agent. Malformed input fails closed.
#
# Blocks:
#   Edit|Write|MultiEdit|NotebookEdit  generated/vendored paths and env files
#   Bash                               git push, and reading site/env files
#
# Verified by hack/claude-guard-test.sh.

set -u

block() {
  echo "claude-guard: $*" >&2
  exit 2
}

command -v jq >/dev/null 2>&1 || block "jq is required to parse hook input; failing closed"

input=$(cat)
jq -e 'type == "object"' >/dev/null 2>&1 <<<"$input" ||
  block "malformed hook JSON on stdin; failing closed"

tool=$(jq -r '.tool_name // empty' <<<"$input")

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(realpath -m "${CLAUDE_PROJECT_DIR:-$script_dir/..}")

# Normalize a path to be relative to the repo root (resolves ./ and ../).
relpath() {
  local p=$1 abs
  case $p in
    /*) abs=$(realpath -m "$p") ;;
    *) abs=$(realpath -m "$root/$p") ;;
  esac
  case $abs in
    "$root") echo "." ;;
    "$root"/*) echo "${abs#"$root"/}" ;;
    *) echo "$abs" ;; # outside the repo: not ours to police
  esac
}

case $tool in
  Edit | Write | MultiEdit | NotebookEdit)
    path=$(jq -r '.tool_input.file_path // .tool_input.notebook_path // empty' <<<"$input")
    [ -n "$path" ] || exit 0
    rel=$(relpath "$path")

    case $rel in
      api/*/zz_generated.*.go | api/*/*/zz_generated.*.go | \
        config/crd/bases/* | config/rbac/role.yaml | PROJECT | vendor | vendor/*)
        block "generated/vendored path is read-only to direct edits — run 'make manifests generate' or 'go mod vendor' instead: $rel"
        ;;
      .env | */.env | *site.env)
        block "environment files are off-limits to agents (may hold site credentials): $rel"
        ;;
    esac
    ;;

  Bash)
    cmd=$(jq -r '.tool_input.command // empty' <<<"$input")
    [ -n "$cmd" ] || exit 0

    # git push, including global options (git -C dir push, git --no-pager push).
    if [[ $cmd =~ (^|[^[:alnum:]_./-])git([[:space:]]+(-[Cc][[:space:]]+[^[:space:]]+|--[^[:space:]]+))*[[:space:]]+push([[:space:]]|$|[\;\&\|\)]) ]]; then
      block "git push is reserved for the human/closeout gate; commit locally and hand off"
    fi

    # Reading *site.env or .env (cat, source, grep, cp, ...).
    if [[ $cmd =~ site\.env || $cmd =~ (^|[/[:space:]\'\"=])\.env([[:space:]\'\"]|$) ]]; then
      block "reading site.env/.env files is off-limits to agents (may hold site credentials)"
    fi
    ;;
esac

exit 0
