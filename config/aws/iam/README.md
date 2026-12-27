# control-operator IAM templates (#45, plan R3)

Versioned IAM artifacts for the two AWS roles the control operator runs
under or assumes. Every AWS call made under either role is code in this
repository (`internal/awsnlb` via the ELBv2 API; `internal/awssts` via the
EKS and EC2 APIs; `internal/awsbackup` via the S3 and KMS APIs, #6), so the
unit tests here can prove that every client method is granted by the policy
of the role that makes the call.

## The roles

| Role | Trust template | Policy templates |
|---|---|---|
| `<fleet>-mgmt-control-operator` | `control-operator.trust.json.tpl` | `control-operator-nlb.policy.json.tpl`, `control-operator-assume-dataplane.policy.json.tpl`, `control-operator-backup.policy.json.tpl` |
| `<fleet>-dp-admin` | `dataplane-admin.trust.json.tpl` | `dataplane-admin.policy.json.tpl` |

**`<fleet>-mgmt-control-operator`** is the control operator's IRSA role on
the management cluster. Its trust pins the management cluster's OIDC
provider to the operator's ServiceAccount subject
(`system:serviceaccount:etcd-multicluster-operator:etcd-multicluster-operator-controller-manager`).
It carries two inline policies:

- **nlb-lifecycle** (`control-operator-nlb.policy.json.tpl`): the fleet's
  NLB pool lifecycle — create/modify/delete load balancers, listeners and
  target groups, describe everything, tag the fleet's endpoint objects.
  RegisterTargets/DeregisterTargets are deliberately absent: target
  membership belongs to the per-plane LBC roles (see the fleet
  superproject's `aws/roles/`).
- **sts-assume-role** (`control-operator-assume-dataplane.policy.json.tpl`):
  `sts:AssumeRole` on the data-plane administration role, nothing else.
- **backup-lifecycle** (`control-operator-backup.policy.json.tpl`, #6):
  the S3 snapshot lifecycle of a quorum's backups — put, get, delete and
  list the fleet's backup bucket, and generate/decrypt the KMS data keys
  SSE-KMS snapshot encryption needs. The backup Jobs the control operator
  creates on the management cluster (and the restore presigning) run under
  this role or a role the backup Secret names; the data planes never see
  an AWS credential (ADR-0055).

**`<fleet>-dp-admin`** is the data-plane administration role the control
operator assumes to reach each EKS data plane. Its trust accepts exactly
two identities (ADR-0035 D1/D10): the control operator's IRSA role, and —
as the stated pin behind that role — the management OIDC provider with the
same ServiceAccount subject. Its policy grants only `eks:DescribeCluster`
on the fleet's data-plane clusters and `ec2:DescribeSubnets` (the subnet →
zone lookup). Kubernetes permission comes exclusively from the EKS access
entry → group `etcd-multicluster-control` → ClusterRole chain, owned by
the member-operator repository.

So: the control operator's ServiceAccount (via IRSA on the management
cluster) assumes `<fleet>-mgmt-control-operator`, which assumes
`<fleet>-dp-admin`, which enters each data plane through the access entry
the member-operator repository defines.

## Placeholder contract

Templates carry `${VAR}` placeholders only, from this closed set:

| Placeholder | Meaning |
|---|---|
| `AWS_REGION` | AWS region of the fleet |
| `ACCOUNT_ID` | AWS account id |
| `RESOURCE_PREFIX` | fleet name; prefixes every fleet resource (`<prefix>-dp1`, target groups `<prefix>-*`) |
| `NLB_NAME` | pool NLB name prefix (`<fleet>-vip`) |
| `OIDC_PROVIDER_ARN` | management cluster's IAM OIDC provider ARN |
| `OIDC_ISSUER` | the provider ARN after `oidc-provider/` (the trust condition key) |
| `CONTROL_SERVICE_ACCOUNT_SUBJECT` | the control operator's ServiceAccount subject |
| `CONTROL_ROLE_ARN` | `<fleet>-mgmt-control-operator` role ARN |
| `DATAPLANE_ADMIN_ROLE_ARN` | `<fleet>-dp-admin` role ARN |
| `DATAPLANE_CLUSTER_ARNS` | JSON array of data-plane cluster ARNs; written as the bare string value `"${DATAPLANE_CLUSTER_ARNS}"`, which the renderer expands into an array |
| `BACKUP_BUCKET_ARN` | fleet backup bucket ARN (`arn:aws:s3:::<bucket>`, #6) |
| `BACKUP_KMS_KEY_ARN` | fleet backup KMS key ARN for SSE-KMS snapshot encryption (#6) |

## Rendering

`scripts/aws/iam-render.sh <template> [VAR=value…]` in the fleet
superproject renders any template for a site binding: it substitutes only
the placeholders above, expands the `DATAPLANE_CLUSTER_ARNS` list slot
into a JSON array, and validates the result as JSON. Nothing inlines
policy JSON outside these templates.

## Neutrality fixtures

`testdata/*.json` are rendered from the pre-#45 harness heredocs
(superproject `dd3caa1`, `harness/aws/lbc.sh` and `harness/aws/sts.sh`)
with fixed inputs, `jq -S`-canonicalized. The tests in
`internal/awsnlb/iam_policy_test.go` and
`internal/awssts/iam_policy_test.go` render each template with exactly
those inputs and require JSON-equivalent documents, so the conversion to
templates changed no statement, action, resource or condition. The #6
backup template has no pre-#45 heredoc; its fixture
(`testdata/control-operator-backup.policy.json`) is the rendered document
for the same shape of fixed inputs, and `internal/awsbackup/
iam_policy_test.go` holds it and the method-grant reflection to the
template.
