#!/usr/bin/env python3
"""Generate structured GitHub Release notes for etcd-multicluster-control-operator.

Collects:
  - Digest-pinned manager and OLM bundle image refs and upgrade edge
  - Operator changes from git log between previous tag and HEAD
  - Optional curated per-release migration/breaking notes from docs/release-notes/<tag>.md

Usage:
  python3 hack/generate-release-notes.py \
    --tag v0.1.1 \
    [--prev-tag v0.1.0] \
    [--repo openshift/etcd-multicluster-control-operator] \
    [--manager-ref registry.example.com/...@sha256:...] \
    [--bundle-ref registry.example.com/...@sha256:...] \
    [--replaces etcd-multicluster-control-operator.v0.1.0] \
    [--migration-notes docs/release-notes/v0.1.1.md] \
    --out dist/release-notes.md
"""
import argparse
import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent


def run_git(*args: str, check: bool = True) -> str:
    p = subprocess.run(["git", "-C", str(ROOT), *args], text=True, capture_output=True)
    if check and p.returncode != 0:
        sys.exit(f"git {' '.join(args)} failed: {p.stderr.strip()}")
    return p.stdout.strip()


def find_previous_tag(current_tag: str) -> str:
    """Return the highest stable vX.Y.Z tag strictly less than current_tag."""
    def parse(v: str):
        parts = v.lstrip("v").split(".")
        if len(parts) != 3 or not all(p.isdigit() for p in parts):
            return None
        return tuple(int(p) for p in parts)

    current = parse(current_tag)
    if current is None:
        return ""
    best_tag, best_ver = "", None
    for t in run_git("tag", "--list", "v*", check=False).splitlines():
        ver = parse(t)
        if ver is None or ver >= current:
            continue
        if best_ver is None or ver > best_ver:
            best_tag, best_ver = t, ver
    return best_tag


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--prev-tag", default="")
    ap.add_argument("--repo", default="openshift/etcd-multicluster-control-operator")
    ap.add_argument("--manager-ref", default="")
    ap.add_argument("--bundle-ref", default="")
    ap.add_argument("--replaces", default="")
    ap.add_argument("--migration-notes", default="")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    tag = args.tag if args.tag.startswith("v") else f"v{args.tag}"
    prev_tag = args.prev_tag or find_previous_tag(tag)

    if prev_tag:
        raw_log = run_git("log", f"{prev_tag}..HEAD", "--no-merges", "--format=- %s (`%h`)", check=False)
    else:
        raw_log = run_git("log", "-n", "20", "--no-merges", "--format=- %s (`%h`)", check=False)
    commits = [line for line in raw_log.splitlines() if line]

    notes_path = pathlib.Path(args.migration_notes) if args.migration_notes else (
        ROOT / "docs" / "release-notes" / f"{tag}.md"
    )
    migration_body = notes_path.read_text().strip() if notes_path.exists() else ""

    lines = [f"## etcd-multicluster-control-operator {tag}", ""]

    if args.manager_ref or args.bundle_ref:
        lines.append("### Digest-Pinned Images")
        if args.manager_ref:
            lines.append(f"- **Manager (`amd64`/`arm64`, FIPS 140-3):** `{args.manager_ref}`")
        if args.bundle_ref:
            lines.append(f"- **OLM Bundle (`registry+v1`):** `{args.bundle_ref}`")
        lines.append(f"- **Upgrade edge (`replaces`):** `{args.replaces or 'initial release'}`")
        lines.append("")

    lines.append("### Operator Changes")
    if prev_tag:
        lines.append(f"_Changes since `{prev_tag}`:_")
    if commits:
        lines.extend(commits)
    else:
        lines.append("- No operator changes since previous release.")
    lines.append("")

    lines.append("### Upgrade & Migration Notes")
    if migration_body:
        lines.append(migration_body)
    else:
        lines.append("- No breaking operator changes reported for this release.")
    lines.append("")

    lines.append("### Install on OpenShift (OLM)")
    lines.append("Install the unified File-Based Catalog published by")
    lines.append("[`etcd-multicluster-operator`](https://github.com/openshift/etcd-multicluster-operator)")
    lines.append("and apply the ROSA HCP management-cluster install manifest from that release.")
    lines.append("")

    lines.append("### Install on Kubernetes (plain manifests)")
    lines.append("```bash")
    lines.append(
        f"kubectl apply -f https://github.com/{args.repo}/releases/download/{tag}/etcd-multicluster-control-operator-install.yaml"
    )
    lines.append("```")
    lines.append("")

    out_path = pathlib.Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines))
    print(f"Wrote release notes for {tag} (prev={prev_tag or 'none'}, commits={len(commits)}) to {out_path}")


if __name__ == "__main__":
    main()
