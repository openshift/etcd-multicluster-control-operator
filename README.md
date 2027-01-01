# control — management-cluster operator

<img align="right" width="112" alt="etcd-multicluster-control-operator icon" src="config/assets/etcd-multicluster-control-operator-icon.png">

The `EtcdCluster` operator. It runs on the management cluster, owns the
desired state of a multi-cluster etcd quorum, and drives member clusters
(data planes) to realize it.

## What it does

- **`EtcdCluster` API** (`etcd-multicluster.managed.openshift.io/v1alpha1`): the desired quorum — member
  count (1 or 3), operand image, and the data planes that host members,
  each referenced by a kubeconfig Secret on the management cluster.
- **Projection**: creates and maintains one `Member` per member on
  its data plane, and copies issued certificate Secrets alongside it.
- **PKI** (cert-manager on the management cluster): a per-quorum CA and
  issuer, one serving certificate per member with endpoint SANs, and a
  client certificate for consumers.
- **Lifecycle**: quorum health aggregation; rolling image updates (one
  member at a time, leader last, health-gated); scaling 1↔3 through
  learner joins and member removal; one-for-one member replacement
  (learner join then retire, or remove-first when the retiree is dead);
  stale-data cleanup on rejoin and a janitor for retired planes.
- **Admission** (validating webhook): rejects etcd version downgrades,
  enforces the size grammar and transition rules, and limits an update to
  one data-plane swap.

## Requirements

cert-manager on the management cluster, and a service account on each
data plane whose kubeconfig is stored as a Secret referenced by the
quorum. The development harness provisions both; see the superproject
`harness/` directory.

## Build and test

    make test       # envtest suites: controller and webhook
    make api-lint   # kube-api-linter with the openshift/api rule set (must be zero)
    make manifests generate

## Design authority

The decisions behind this operator are the ADRs in the parent
repository (`../docs/adr/`), and API changes must pass the conventions in
`ADR-0020` and `../docs/api-review-checklist.md`. Priorities and planned
work are tracked as GitHub issues on
[`openshift/etcd-multicluster-operator`](https://github.com/openshift/etcd-multicluster-operator/issues), not in this repository.
