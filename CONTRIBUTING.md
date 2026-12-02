# Contributing to control-operator

This repository is one of three that move together: `control-operator` (this one),
the sibling `member-operator`, and the `etcd-multicluster-operator` superproject that
holds the design, ADRs, harness and the issue tracker. Agents read `AGENTS.md`; this
file is for the humans (and agent operators) who merge.

## The Critical Rule

**Understand every line you submit.** This project is agent-first, not agent-only: an
agent may write the change, but the person who opens the merge request can explain,
defend and debug each line of it. If you cannot, do not submit it.

- Review agent output as you would a colleague's patch, including tests and generated
  files, and run the gates below yourself instead of trusting a transcript.
- Commits and merge request descriptions carry **no AI attribution trailers**
  (`Co-Authored-By:`, "Generated with ...").
- Work is tracked in the superproject issue tracker, never in task-marker comments or
  planning notes in this repository (see `AGENTS.md`, "Work Tracking").

## Local development loop

Requires Go (see `go.mod`), `make`, `jq`, and for container builds `podman`
(`make docker-build CONTAINER_TOOL=podman`). Tool binaries install into `bin/` on demand.

```
make manifests generate        # CRDs, RBAC, webhook config, deepcopy — after types/markers/RBAC edits
go mod vendor                  # only when the member-operator API moved (see below)
make test                      # fmt, vet and envtest suites; reads vendor/
make lint                      # golangci-lint
make api-lint                  # kube-api-linter, OpenShift rule set (ADR-0020); zero findings
bash hack/claude-guard-test.sh # the agent guard's own test table
```

Generated and vendored files (`zz_generated.deepcopy.go`, `config/crd/bases/`,
`config/rbac/role.yaml`, `PROJECT`, `vendor/`) are never hand-edited: regenerate them and
commit the result. API changes also follow `../docs/api-review-checklist.md`.

## Sibling submodule and the three-repo merge sequence

`go.mod` replaces the member module with `../member-operator` and `vendor/` is committed.
`go test` and `go build` read `vendor/`, so a change to `member-operator/api` is not seen
here until you run `go mod vendor`. A change that spans repositories merges in this order:

1. **`member-operator` merges first.** Its merge request is the prerequisite; note its
   number in this repository's merge request.
2. **`control-operator` merges second.** Point the replace at the merged sibling checkout,
   run `go mod vendor`, regenerate, run the Tier-1 gates, and commit `vendor/` with the
   code change. Do not merge this while the sibling change is unmerged: `vendor/` would
   describe an API that `main` of the sibling does not have.
3. **`etcd-multicluster-operator` merges third.** Bump both submodule pointers to the
   **merged `main` SHAs** (not branch heads) and close the work item with `Closes #N`.

## IAM template neutrality

`config/aws/iam/` holds the trust and policy templates for the operator's two AWS roles,
with `testdata/` as the rendered golden output. They must stay site-neutral: `<fleet>`
and similar placeholders only, no account IDs, regions, zone IDs or owner names.

Every AWS API call this operator makes lives in `internal/awsnlb` (ELBv2) or
`internal/awssts` (EKS/EC2/STS). The `iam_policy_test.go` reflection tests in those
packages fail when a client method is not granted by the policy of the role that makes the
call. So a new AWS call changes the code, the `.tpl` policy and its `testdata/` in one
commit, and `make test` is the check.

## Verification tiers

Tier 1 is what this repository can prove alone, and every merge request reports it:

| Gate | Command |
|---|---|
| Unit and envtest | `make test` |
| Code lint | `make lint` |
| API conventions | `make api-lint` |

Higher tiers (multi-cluster harness runs, failure injection, live-cloud checks) run from
the superproject and are defined in `../TESTING.md`. A change that touches reconcile
behavior, placement, rollout or AWS paths states which higher tier it was exercised on, or
that it was not.

## Merge request checklist

The merge request template (`.gitlab/merge_request_templates/Default.md`) restates this
list. In short: link the superproject work item, state the `member-operator` prerequisite
and `go mod vendor` status, confirm API/RBAC/IAM template changes, and paste the Tier-1
results.
