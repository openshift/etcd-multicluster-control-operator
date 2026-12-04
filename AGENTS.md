# control-operator — Agent Guide

> Injected into agent context on **every turn**. Keep edits terse; link out instead of
> inlining. Humans: see `CONTRIBUTING.md`. Superproject (`etcd-multicluster-operator`,
> `../` when checked out as a submodule): `../AGENTS.md`, `../DESIGN.md`, `../TESTING.md`,
> `../docs/adr/`, `../docs/api-review-checklist.md`.

## Project Identity

Management-plane operator (`etcd-multicluster-control-operator`). It reconciles
`EtcdCluster` and `Dataplane` CRs (`etcd-multicluster.managed.openshift.io/v1alpha1`) on
the management cluster and projects `Member` CRs (API owned by the sibling
`member-operator`) onto remote Kubernetes/OpenShift data planes. Agent-first, not
agent-only: a human owns every merge.

## Canonical Commands

| Command | Purpose |
|---|---|
| `make test` | manifests, generate, fmt, vet, then envtest suites (`go test` reads `vendor/`) |
| `make lint` | `golangci-lint run` (`.golangci.yml`) |
| `make api-lint` | OpenShift `kube-api-linter` on `./api/...` (`.golangci-api.yml`); **zero findings** |
| `make manifests generate` | regenerate CRDs, RBAC, webhook config and deepcopy |
| `go mod vendor` | **required** after any `member-operator/api` change |
| `make build` | manager binary to `bin/manager` |
| `make test-race` | concurrency specs under `-race` (no envtest) |
| `bash hack/claude-guard-test.sh` | verify the agent edit/push guard |

After editing `*.go`: `make lint-fix && make test`. After editing `api/**/*_types.go` or
kubebuilder markers: `make manifests generate`, then `make api-lint`.
Container builds: `make docker-build CONTAINER_TOOL=podman` on Red Hat Hardened Images
FIPS builders (ADR-0033). `test/e2e/` is an unused scaffold; real e2e runs from the
superproject harness (`../TESTING.md`).

## Package & Manifest Map

```
cmd/main.go                    manager entry; flags, FIPS check (--require-fips)
api/v1alpha1/                  EtcdCluster, Dataplane types (+ sts_types.go, groupversion_info.go)
internal/controller/           EtcdCluster + Dataplane reconcilers, update/scale/classify/canary,
                               placement, PKI, endpoint, in-place intent, status merge
internal/webhook/v1alpha1/     admission validation
internal/fleet/                fleet identity derivation (ADR-0049)
internal/endpointalloc/        operator-assigned endpoint port allocation
internal/awsnlb/               ELBv2 NLB pool client      internal/awssts/  EKS/EC2 via STS role
internal/awsiam/               IAM template render/policy helpers
internal/version/ internal/fips/   etcd version parsing; FIPS enforcement
config/{crd,rbac,manager,webhook,default,samples,...}/   kustomize bases
config/aws/iam/                IAM trust/policy templates + testdata (see invariants)
hack/                          boilerplate.go.txt, claude-guard*.sh
```

**Module contract:** `go.mod` has `replace <member-operator module> => ../member-operator`
and `vendor/` is committed. `go test`/`go build` read `vendor/` unless `-mod=mod`, so a
sibling API edit is invisible until you run `go mod vendor` and commit the result.

## Generated / Frozen Paths (Never Hand-Edit)

`api/**/zz_generated.deepcopy.go`, `config/crd/bases/*.yaml`, `config/rbac/role.yaml`,
`PROJECT`, `vendor/**`. Regenerate with `make manifests generate` / `go mod vendor`.
`hack/claude-guard.sh` blocks direct agent edits of these (exit 2). Never remove
`// +kubebuilder:scaffold:*` markers. Do not move files; scaffold with `kubebuilder` CLI.

## Non-Obvious Invariants (Things Agents Get Wrong)

- **Spec = decisions, status = observations.** Reconcilers never write or default into
  `EtcdCluster.spec` or `Dataplane.spec`. Operator-chosen placement, port allocation and
  rollout state live in `status` or durable annotations. In-place intent
  (`inplace_intent.go`) is persisted *before* any destructive pod/member action so a
  mid-roll crash never strands a one-voter quorum (ADR-0050).
- **Measured, two-dimension version model (ADR-0040, ADR-0042).** `in-place` vs join-first
  `replace` keys on the canary-measured etcd `major.minor` across the trailing observed
  floor of all live members — conservative wins until the last replacement finishes.
  Never classify on image tag strings or the `delivered` version alone (`classify.go`).
- **63-char member-name budget (#60) and fleet identity (ADR-0049).** Data-plane
  namespaces and cloud tags derive deterministically from `(clusterID, namespace, name)`
  (`internal/fleet`). CRD admission bounds `EtcdCluster`/`Dataplane` names so projected
  names fit the 63-char DNS limit (`MaxMemberNameLength`); loosening it breaks projection.
- **IAM reflection and cloud auth (ADR-0035, ADR-0046).** Any new AWS API call in
  `internal/awsnlb` or `internal/awssts` must update `config/aws/iam/*.tpl` and `testdata/`
  in lockstep; `iam_policy_test.go` in both packages reflects over client methods and
  fails otherwise. Keep templates site-neutral (`<fleet>` placeholders, no account IDs or
  regions). AWS/ROSA data-plane auth is STS role assumption, never long-lived kubeconfig tokens.

## Project API Conventions (binding, ADR-0020)

ADR-0020 and `../docs/api-review-checklist.md` are the authority. Every API change must pass
`make api-lint` with zero findings.

- No booleans; `int32`/`int64` only; no `Phase`/`Ref`/`Timestamp` field names.
- Bound every string and array (`MaxLength`, `MaxItems`); `+listType` on every array.
- `+kubebuilder:validation:MinProperties=1` on struct types.
- Validate formats with CEL `+kubebuilder:validation:XValidation` using `self.matches(...)`,
  not `Pattern`; CEL also encodes every documented field relationship.
- `conditions` first in status; `metav1.Condition` only.
- Document constraints and enum values; optional fields state "when omitted" behavior.
- Developer notes (ADR references) go below `// + ---` in godoc.
- Wrap external `ObjectMeta` types in local `{Name, Spec}` structs.
- After changing the member API in `member-operator/`, `go mod vendor` here, then regenerate.

## Work Tracking & Commits (binding)

Plans, priorities, task lists and open questions live exclusively as issue-tracker work items on
the `etcd-multicluster-operator` superproject. Docs, ADRs and code comments describe current
state and history only; a known limitation may be stated with its work item cited by number.
No task-marker comments or roadmap notes in code or docs. Commits carry no AI attribution footers.
Logging: capitalized, no trailing period, past tense, typed object (`"Created Deployment"`).
