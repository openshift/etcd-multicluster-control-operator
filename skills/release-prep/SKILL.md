---
name: release-prep
description: "Cut a version-aligned etcd-multicluster-control-operator release: run local gates, validate the SDK-free registry+v1 OLM bundle, generate release notes, then tag and read back the published GitHub Release."
---

# Release preparation & publishing (control-operator)

One semver tag in this repository produces the FIPS multi-arch management
operator image and the SDK-free `registry+v1` OLM bundle consumed by the
unified `etcd-multicluster-operator` File-Based Catalog (ADR-0061). Full
detail in the superproject's `docs/RELEASE.md`.

## Inputs

- `RELEASE_TAG` — semver tag with leading `v` (e.g. `v0.1.2`), matching the
  intended `member-operator` and superproject release version.
- Optional curated notes at `docs/release-notes/<tag>.md`, copied from
  `docs/release-notes/TEMPLATE.md` when a release changes something an
  upgrader must know.

## Preconditions

A clean checkout on `main`, `make test lint api-lint` green, `go.mod` pinned
to the intended released `github.com/openshift/etcd-multicluster-member-operator`
version, `make manifests` regenerated and committed, and the caller
authenticated for `git push --tags` and `gh release create`.

## Procedure

### Step 1: run the local gates
Command:
    make test lint api-lint
Expect: all Go packages report `ok`, golangci-lint reports `0 issues.`, and the API linter reports `0 issues.`
Success: the complete output ends with `0 issues.` twice and no `FAIL` anywhere (the envtest packages are included)
On failure: stop — fix the finding in the branch; never weaken the lint configuration

### Step 2: confirm the member-operator module pin
Command:
    grep 'github.com/openshift/etcd-multicluster-member-operator' go.mod
Expect: a released semver (e.g. `v0.1.1`), not a pseudo-version ending in a branch SHA
Success: the module line matches the `member-operator` release being bundled in the same superproject tag
On failure: stop — run `go get github.com/openshift/etcd-multicluster-member-operator@vX.Y.Z` and `go mod tidy`, then re-run Step 1

### Step 3: build and validate the OLM bundle
Command:
    make bundle VERSION=0.1.2 IMG="REGISTRY/ORG/etcd-multicluster-control-operator@sha256:DIGEST"
Expect: `Generated OLM bundle etcd-multicluster-control-operator.v0.1.2 ... (2 CRDs)` followed by `Bundle validation PASSED`
Success: `hack/validate-bundle.py` exits 0 on `dist/bundle`, and `opm render dist/bundle` shows both `EtcdCluster` and `Dataplane` CRDs and both validating webhook definitions
On failure: stop — the validator output names the missing or malformed manifest

### Step 4: generate release notes and confirm curated content is embedded
Command:
    python3 hack/generate-release-notes.py --tag "$RELEASE_TAG" --out dist/release-notes.md
Expect: `Wrote release notes for v0.1.2 ...` and the curated `docs/release-notes/v0.1.2.md` appears under `### Upgrade & Migration Notes`
Success: the notes include the commit log since the previous tag, the digest-pinned image refs passed on the command line, and the curated upgrade notes (or the default "No breaking operator changes reported" line when absent)
On failure: stop — check the tag name and that `docs/release-notes/<tag>.md` exists on the tagged commit

### Step 5: create and push the signed release tag
Command:
    git tag -s -a "$RELEASE_TAG" -m "$RELEASE_TAG" && git push origin "$RELEASE_TAG"
Expect: the tag is created locally and pushed to `origin` (no remote rejection)
Success: `git ls-remote --tags origin "$RELEASE_TAG"` prints the tag object pointing at the merged `main` commit
On failure: stop — resolve signing or push permission issues; never move a tag that was already consumed by a published catalog

### Step 6: publish the GitHub Release
Command:
    gh release create "$RELEASE_TAG" --title "$RELEASE_TAG" --notes-file dist/release-notes.md
Expect: `gh` prints the new release URL
Success: `gh release view "$RELEASE_TAG" --json tagName,body --jq '.body'` includes the generated Operator Changes and Upgrade & Migration Notes sections
On failure: stop — if the tag already has a release, use `gh release edit` rather than deleting a consumed release

## Verification

- `git ls-remote --tags origin` shows `<tag>` on this repository at the
  merged `main` commit.
- `hack/validate-bundle.py` exits 0, and `opm render` on the pushed bundle
  shows `etcd-multicluster-control-operator.vX.Y.Z` with both CRDs.
- `gh release view <tag>` shows the generated notes with curated migration
  notes when provided.

## Failure taxonomy

- **Gate regression** — test/lint/api-lint fails. Fix the code or config;
  never bypass the gate.
- **Module pin drift** — `go.mod` names a pseudo-version instead of a
  released `member-operator`. Re-pin to the intended release and re-run
  Step 1.
- **Bundle regression** — `validate-bundle.py` flags a missing manifest,
  wildcard RBAC, or non-digest image. Fix the generator inputs and re-run.
- **Unpublished release** — the tag exists but `gh release create` failed.
  Re-run the command; do not delete and re-cut a tag that was already pulled.

## Blast radius

- Creates: one signed git tag and one GitHub Release, plus (when the
  operator pushes them) immutable manager and bundle image digests.
- Never touches: cluster state, the `main` branch history, or pre-existing
  tags.
