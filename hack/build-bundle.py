#!/usr/bin/env python3
"""Generate an SDK-free registry+v1 OLM bundle for etcd-multicluster-control-operator.

Usage:
  python3 hack/build-bundle.py VERSION MANAGER_IMAGE@sha256:... [OUT_DIR] [REPLACES_CSV]

Reads:
  - config/crd/bases/etcd-multicluster.managed.openshift.io_*.yaml (EtcdCluster, Dataplane)
  - config/rbac/role.yaml (manager ClusterRole)
  - config/rbac/metrics_auth_role.yaml (metrics authn/authz ClusterRole)
  - config/rbac/leader_election_role.yaml (namespace Role; leases + events only)
  - config/network-policy/allow-metrics-traffic.yaml
  - config/network-policy/allow-webhook-traffic.yaml
  - config/assets/etcd-multicluster-control-operator-icon.png
"""
import base64
import datetime
import json
import pathlib
import re
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
REPO_URL = "https://github.com/openshift/etcd-multicluster-control-operator"
UMBRELLA_URL = "https://github.com/openshift/etcd-multicluster-operator"
PKG = "etcd-multicluster-control-operator"
CHANNELS = "alpha"
DEFAULT_CHANNEL = "alpha"
OPERATOR_NAMESPACE = "etcd-multicluster-operator"
SA_NAME = "etcd-multicluster-operator-controller-manager"

CRDS = [
    ("dataplanes.etcd-multicluster.managed.openshift.io", "v1alpha1", "Dataplane"),
    ("etcdclusters.etcd-multicluster.managed.openshift.io", "v1alpha1", "EtcdCluster"),
]


def yq_json_docs(path: pathlib.Path):
    out = subprocess.check_output(["yq", "-o=json", ".", str(path)], text=True)
    dec = json.JSONDecoder()
    docs = []
    idx = 0
    n = len(out)
    while idx < n:
        while idx < n and out[idx].isspace():
            idx += 1
        if idx >= n:
            break
        obj, end = dec.raw_decode(out, idx)
        docs.append(obj)
        idx = end
    return docs


def main():
    if len(sys.argv) not in (3, 4, 5):
        sys.exit("usage: build-bundle.py VERSION MANAGER_IMAGE@sha256:... [OUT_DIR] [REPLACES_CSV]")

    version = sys.argv[1].lstrip("v")
    manager_img = sys.argv[2]
    out = pathlib.Path(sys.argv[3]) if len(sys.argv) >= 4 else ROOT / "dist" / "bundle"
    replaces = sys.argv[4] if len(sys.argv) == 5 else ""

    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.]+)?", version):
        sys.exit(f"invalid semver version: {version}")
    if "@sha256:" not in manager_img:
        sys.exit(f"manager image must be digest-pinned: {manager_img}")

    rbac_path = ROOT / "config" / "rbac" / "role.yaml"
    metrics_auth_path = ROOT / "config" / "rbac" / "metrics_auth_role.yaml"
    leader_path = ROOT / "config" / "rbac" / "leader_election_role.yaml"
    netpol_metrics_path = ROOT / "config" / "network-policy" / "allow-metrics-traffic.yaml"
    netpol_webhook_path = ROOT / "config" / "network-policy" / "allow-webhook-traffic.yaml"
    icon_path = ROOT / "config" / "assets" / "etcd-multicluster-control-operator-icon.png"
    crd_paths = sorted(
        (ROOT / "config" / "crd" / "bases").glob("etcd-multicluster.managed.openshift.io_*.yaml")
    )

    for p in (
        rbac_path,
        metrics_auth_path,
        leader_path,
        netpol_metrics_path,
        netpol_webhook_path,
        icon_path,
    ):
        if not p.exists():
            sys.exit(f"missing required input {p}; run `make manifests` first")
    if len(crd_paths) != len(CRDS):
        sys.exit(f"expected {len(CRDS)} CRDs in config/crd/bases, found {len(crd_paths)}")

    cluster_rules = []
    for path in (rbac_path, metrics_auth_path):
        for doc in yq_json_docs(path):
            if doc.get("kind") == "ClusterRole":
                cluster_rules.extend(doc.get("rules") or [])

    # Namespace-scoped permissions: leases + events only (trim legacy configmaps).
    namespace_rules = []
    for doc in yq_json_docs(leader_path):
        if doc.get("kind") != "Role":
            continue
        for rule in doc.get("rules") or []:
            if (rule.get("resources") or []) == ["configmaps"]:
                continue
            namespace_rules.append(rule)

    if not cluster_rules:
        sys.exit("expected ClusterRole rules in config/rbac/role.yaml")
    if not namespace_rules:
        sys.exit("expected Role rules in config/rbac/leader_election_role.yaml")

    icon_b64 = base64.b64encode(icon_path.read_bytes()).decode("ascii")

    if out.exists():
        shutil.rmtree(out)
    (out / "manifests").mkdir(parents=True)
    (out / "metadata").mkdir(parents=True)

    for crd in crd_paths:
        shutil.copy2(crd, out / "manifests" / crd.name)

    labels = {
        "control-plane": "controller-manager",
        "app.kubernetes.io/name": "control",
    }

    for pol_path, suffix in (
        (netpol_metrics_path, "allow-metrics-traffic"),
        (netpol_webhook_path, "allow-webhook-traffic"),
    ):
        pols = [d for d in yq_json_docs(pol_path) if d and d.get("kind") == "NetworkPolicy"]
        if len(pols) != 1:
            sys.exit(f"expected 1 NetworkPolicy in {pol_path}, found {len(pols)}")
        pol = pols[0]
        pol.setdefault("metadata", {}).pop("namespace", None)
        pol["metadata"]["name"] = f"{PKG}-{suffix}"
        pol["spec"]["podSelector"]["matchLabels"] = dict(labels)
        (out / "manifests" / f"{PKG}-{suffix}-networkpolicy.json").write_text(
            json.dumps(pol, indent=2) + "\n"
        )

    csv_name = f"{PKG}.v{version}"

    alm_examples = [
        {
            "apiVersion": "etcd-multicluster.managed.openshift.io/v1alpha1",
            "kind": "Dataplane",
            "metadata": {"name": "dp1"},
            "spec": {
                "sts": {
                    "clusterName": "fleet-dp1",
                    "region": "us-east-2",
                },
                "volumeClaimTemplates": [
                    {
                        "name": "data",
                        "spec": {
                            "accessModes": ["ReadWriteOnce"],
                            "storageClassName": "gp3-csi",
                            "resources": {"requests": {"storage": "16Gi"}},
                        },
                    }
                ],
            },
        },
        {
            "apiVersion": "etcd-multicluster.managed.openshift.io/v1alpha1",
            "kind": "EtcdCluster",
            "metadata": {"name": "cluster1", "namespace": "etcd-multicluster"},
            "spec": {
                "members": 3,
                "image": "registry.redhat.io/openshift4/ose-etcd-rhel9@sha256:0000000000000000000000000000000000000000000000000000000000000000",
                "deliveredVersion": "5.0.4",
                "failureDomain": "cluster",
                "endpoint": {"provider": "aws-nlb"},
            },
        },
    ]

    csv_description = (
        "## About etcd-multicluster Control Operator\n\n"
        "The etcd-multicluster Control Operator runs on the management OpenShift or "
        "Kubernetes cluster, owns the desired state of multi-cluster etcd quorums "
        "(`EtcdCluster`) and hosting planes (`Dataplane`), and reconciles `Member` "
        "workloads across independent data-plane clusters over mTLS.\n\n"
        "## Features and Usage\n\n"
        "- **Control-owned placement:** selects healthy data planes and availability zones "
        "with load-aware balancing (`cluster` or `clusterZone` failure domains) and drains "
        "planes cleanly on `Dataplane` deletion.\n"
        "- **Safe etcd lifecycle:** canary-verified image rolls (in-place for patch moves, "
        "same-plane learner replacement for WAL-line crossings, leader last), 1↔3 learner "
        "scaling, automatic sustained-failure replacement, S3+KMS backup/restore, and "
        "HyperShift-parity workload tuning and maintenance.\n"
        "- **ROSA HCP STS native:** pre-mounts a projected `sts.amazonaws.com` "
        "ServiceAccount token and accepts `AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`, "
        "`AWS_REGION`, `AWS_STS_ROLE_ARN`, and `AWS_NLB_*` via `Subscription.spec.config.env`.\n"
        "- **FIPS 140-3 baseline:** built on Red Hat Hardened Images with Go's certified "
        "FIPS 140-3 module enforced at startup (`--require-fips=true`).\n\n"
        "## Prerequisites\n\n"
        "1. OpenShift 4.18+ (including ROSA HCP) or Kubernetes with OLM installed.\n"
        "2. **cert-manager** (`cert-manager Operator for Red Hat OpenShift` on ROSA HCP) "
        "installed on the management cluster to issue per-quorum etcd leaf certificates "
        "(the operator's own admission webhooks are managed directly by OLM).\n"
        "3. On ROSA HCP with AWS STS / `aws-nlb`, create the control IAM role trusting "
        "`system:serviceaccount:etcd-multicluster-operator:etcd-multicluster-operator-controller-manager` "
        "and pass `AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/secrets/tokens/aws-token`, "
        "`AWS_REGION`, `AWS_STS_ROLE_ARN`, and `AWS_NLB_*` via `Subscription.spec.config.env`.\n"
        f"4. See the [ROSA HCP Installation Guide]({UMBRELLA_URL}/blob/main/docs/INSTALL-ROSA.md) "
        "for complete setup instructions.\n"
    )

    csv = {
        "apiVersion": "operators.coreos.com/v1alpha1",
        "kind": "ClusterServiceVersion",
        "metadata": {
            "name": csv_name,
            "annotations": {
                "alm-examples": json.dumps(alm_examples),
                "capabilities": "Full Lifecycle",
                "categories": "Database, OpenShift Optional",
                "containerImage": manager_img,
                "createdAt": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "description": "Management-cluster operator orchestrating multi-cluster mTLS etcd quorums across independent OpenShift and Kubernetes data planes.",
                "operatorframework.io/suggested-namespace": OPERATOR_NAMESPACE,
                "operators.operatorframework.io/builder": "etcd-multicluster-control-operator-hack",
                "repository": REPO_URL,
                "support": "Red Hat",
            },
        },
        "spec": {
            "version": version,
            "displayName": "etcd Multicluster Control Operator",
            "description": csv_description,
            "icon": [
                {
                    "base64data": icon_b64,
                    "mediatype": "image/png",
                }
            ],
            "keywords": ["etcd", "multicluster", "quorum", "openshift", "rosa", "control-plane"],
            "links": [
                {"name": "Repository", "url": REPO_URL},
                {"name": "Umbrella Project", "url": UMBRELLA_URL},
                {"name": "ROSA HCP Install Guide", "url": f"{UMBRELLA_URL}/blob/main/docs/INSTALL-ROSA.md"},
            ],
            "maintainers": [
                {"name": "Stephen Cuppett", "email": "scuppett@redhat.com"},
            ],
            "maturity": "alpha",
            "provider": {"name": "Red Hat", "url": UMBRELLA_URL},
            "installModes": [
                {"type": "OwnNamespace", "supported": True},
                {"type": "SingleNamespace", "supported": False},
                {"type": "MultiNamespace", "supported": False},
                {"type": "AllNamespaces", "supported": True},
            ],
            "webhookdefinitions": [
                {
                    "admissionReviewVersions": ["v1"],
                    "containerPort": 9443,
                    "deploymentName": SA_NAME,
                    "failurePolicy": "Fail",
                    "generateName": "vdataplane-v1alpha1.kb.io",
                    "objectSelector": {},
                    "rules": [
                        {
                            "apiGroups": ["etcd-multicluster.managed.openshift.io"],
                            "apiVersions": ["v1alpha1"],
                            "operations": ["CREATE", "UPDATE"],
                            "resources": ["dataplanes"],
                        }
                    ],
                    "sideEffects": "None",
                    "targetPort": 9443,
                    "type": "ValidatingAdmissionWebhook",
                    "webhookPath": "/validate-etcd-multicluster-managed-openshift-io-v1alpha1-dataplane",
                },
                {
                    "admissionReviewVersions": ["v1"],
                    "containerPort": 9443,
                    "deploymentName": SA_NAME,
                    "failurePolicy": "Fail",
                    "generateName": "vetcdcluster-v1alpha1.kb.io",
                    "objectSelector": {},
                    "rules": [
                        {
                            "apiGroups": ["etcd-multicluster.managed.openshift.io"],
                            "apiVersions": ["v1alpha1"],
                            "operations": ["CREATE", "UPDATE"],
                            "resources": ["etcdclusters"],
                        }
                    ],
                    "sideEffects": "None",
                    "targetPort": 9443,
                    "type": "ValidatingAdmissionWebhook",
                    "webhookPath": "/validate-etcd-multicluster-managed-openshift-io-v1alpha1-etcdcluster",
                },
            ],
            "install": {
                "strategy": "deployment",
                "spec": {
                    "permissions": [
                        {
                            "serviceAccountName": SA_NAME,
                            "rules": namespace_rules,
                        }
                    ],
                    "clusterPermissions": [
                        {
                            "serviceAccountName": SA_NAME,
                            "rules": cluster_rules,
                        }
                    ],
                    "deployments": [
                        {
                            "name": SA_NAME,
                            "spec": {
                                "replicas": 1,
                                "selector": {"matchLabels": labels},
                                "template": {
                                    "metadata": {
                                        "labels": labels,
                                        "annotations": {
                                            "openshift.io/required-scc": "restricted-v2",
                                        },
                                    },
                                    "spec": {
                                        "serviceAccountName": SA_NAME,
                                        "securityContext": {
                                            "runAsNonRoot": True,
                                            "seccompProfile": {"type": "RuntimeDefault"},
                                        },
                                        "volumes": [
                                            {
                                                "name": "aws-token",
                                                "projected": {
                                                    "sources": [
                                                        {
                                                            "serviceAccountToken": {
                                                                "path": "aws-token",
                                                                "audience": "sts.amazonaws.com",
                                                                "expirationSeconds": 3600,
                                                            }
                                                        }
                                                    ]
                                                },
                                            }
                                        ],
                                        "containers": [
                                            {
                                                "name": "manager",
                                                "image": manager_img,
                                                "command": ["/manager"],
                                                "args": [
                                                    "--leader-elect",
                                                    "--metrics-bind-address=:8443",
                                                    "--health-probe-bind-address=:8081",
                                                    "--require-fips=true",
                                                    "--webhook-port=9443",
                                                    "--webhook-cert-path=/apiserver.local.config/certificates",
                                                    "--webhook-cert-name=apiserver.crt",
                                                    "--webhook-cert-key=apiserver.key",
                                                ],
                                                "env": [
                                                    {
                                                        "name": "POD_NAME",
                                                        "valueFrom": {
                                                            "fieldRef": {"fieldPath": "metadata.name"}
                                                        },
                                                    },
                                                    {
                                                        "name": "POD_NAMESPACE",
                                                        "valueFrom": {
                                                            "fieldRef": {"fieldPath": "metadata.namespace"}
                                                        },
                                                    },
                                                ],
                                                "ports": [
                                                    {"name": "health", "containerPort": 8081, "protocol": "TCP"},
                                                    {"name": "metrics", "containerPort": 8443, "protocol": "TCP"},
                                                    {"name": "webhook-server", "containerPort": 9443, "protocol": "TCP"},
                                                ],
                                                "volumeMounts": [
                                                    {
                                                        "name": "aws-token",
                                                        "mountPath": "/var/run/secrets/tokens",
                                                        "readOnly": True,
                                                    }
                                                ],
                                                "livenessProbe": {
                                                    "httpGet": {"path": "/healthz", "port": 8081},
                                                    "initialDelaySeconds": 15,
                                                    "periodSeconds": 20,
                                                },
                                                "readinessProbe": {
                                                    "httpGet": {"path": "/readyz", "port": 8081},
                                                    "initialDelaySeconds": 5,
                                                    "periodSeconds": 10,
                                                },
                                                "resources": {
                                                    "requests": {"cpu": "250m", "memory": "256Mi"},
                                                },
                                                "securityContext": {
                                                    "allowPrivilegeEscalation": False,
                                                    "readOnlyRootFilesystem": True,
                                                    "capabilities": {"drop": ["ALL"]},
                                                },
                                            }
                                        ],
                                    },
                                },
                            },
                        }
                    ],
                },
            },
            "customresourcedefinitions": {
                "owned": [
                    {
                        "name": "etcdclusters.etcd-multicluster.managed.openshift.io",
                        "version": "v1alpha1",
                        "kind": "EtcdCluster",
                        "displayName": "etcd Cluster",
                        "description": "Desired state of a multi-cluster mTLS etcd quorum.",
                        "specDescriptors": [
                            {
                                "path": "members",
                                "displayName": "Members",
                                "description": "Desired quorum voter count (1 or 3).",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:number"],
                            },
                            {
                                "path": "image",
                                "displayName": "Operand Image",
                                "description": "Digest-pinned etcd operand container image.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "deliveredVersion",
                                "displayName": "Delivered Version",
                                "description": "Forward-only delivered release triple (X.Y.Z).",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "failureDomain",
                                "displayName": "Failure Domain",
                                "description": "Placement failure-domain policy (cluster or clusterZone).",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "endpoint.host",
                                "displayName": "Endpoint Host",
                                "description": "External VIP host when using the external endpoint provider.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "tuning.backendQuota",
                                "displayName": "Backend Quota",
                                "description": "etcd backend storage quota (default 8Gi).",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                        ],
                        "statusDescriptors": [
                            {
                                "path": "conditions",
                                "displayName": "Conditions",
                                "description": "Current quorum health, placement, update, and endpoint conditions.",
                                "x-descriptors": ["urn:alm:descriptor:io.kubernetes.conditions"],
                            },
                            {
                                "path": "endpoint",
                                "displayName": "Client Endpoint",
                                "description": "Consumer-facing mTLS etcd client endpoint URL.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "appliedVersion",
                                "displayName": "Applied Version",
                                "description": "Delivered version converged across every member.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "placement.current",
                                "displayName": "Current Placement",
                                "description": "Observed planes, zones, and member names hosting the quorum.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                        ],
                    },
                    {
                        "name": "dataplanes.etcd-multicluster.managed.openshift.io",
                        "version": "v1alpha1",
                        "kind": "Dataplane",
                        "displayName": "Data Plane",
                        "description": "A member OpenShift or Kubernetes cluster eligible to host etcd quorum members.",
                        "specDescriptors": [
                            {
                                "path": "sts.clusterName",
                                "displayName": "EKS Cluster Name (STS)",
                                "description": "Target EKS cluster name accessed via AWS STS assume-role.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "sts.region",
                                "displayName": "AWS Region (STS)",
                                "description": "AWS region for STS cluster discovery.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "kubeconfigSecret.name",
                                "displayName": "Kubeconfig Secret",
                                "description": "Secret carrying the kubeconfig for non-STS planes.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "volumeClaimTemplates",
                                "displayName": "Volume Claim Templates",
                                "description": "PersistentVolumeClaim templates for PVC-backed members.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                        ],
                        "statusDescriptors": [
                            {
                                "path": "conditions",
                                "displayName": "Conditions",
                                "description": "Plane availability, readiness, and evacuation conditions.",
                                "x-descriptors": ["urn:alm:descriptor:io.kubernetes.conditions"],
                            },
                            {
                                "path": "zones",
                                "displayName": "Availability Zones",
                                "description": "Discovered availability zones and per-zone scheduling health.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:text"],
                            },
                            {
                                "path": "memberCount",
                                "displayName": "Hosted Members",
                                "description": "Live count of etcd Members currently hosted on this plane.",
                                "x-descriptors": ["urn:alm:descriptor:com.tectonic.ui:number"],
                            },
                        ],
                    },
                ]
            },
            "relatedImages": [{"name": "manager", "image": manager_img}],
        },
    }
    if replaces:
        csv["spec"]["replaces"] = replaces

    (out / "manifests" / f"{PKG}.clusterserviceversion.yaml").write_text(json.dumps(csv, indent=2) + "\n")

    annotations = {
        "operators.operatorframework.io.bundle.mediatype.v1": "registry+v1",
        "operators.operatorframework.io.bundle.manifests.v1": "manifests/",
        "operators.operatorframework.io.bundle.metadata.v1": "metadata/",
        "operators.operatorframework.io.bundle.package.v1": PKG,
        "operators.operatorframework.io.bundle.channels.v1": CHANNELS,
        "operators.operatorframework.io.bundle.channel.default.v1": DEFAULT_CHANNEL,
        "com.redhat.openshift.versions": "v4.18",
    }
    (out / "metadata" / "annotations.yaml").write_text(json.dumps({"annotations": annotations}, indent=2) + "\n")

    arch_labels = {
        "operatorframework.io/arch.amd64": "supported",
        "operatorframework.io/arch.arm64": "supported",
        "operatorframework.io/os.linux": "supported",
    }
    oci_labels = {
        "org.opencontainers.image.source": REPO_URL,
        "org.opencontainers.image.title": f"{PKG}-bundle",
        "org.opencontainers.image.version": f"v{version}",
        "org.opencontainers.image.description": f"OLM registry+v1 bundle for {PKG}",
    }
    all_labels = {**annotations, **arch_labels, **oci_labels}
    containerfile = (
        "FROM scratch\n"
        + "".join(f'LABEL {k}="{v}"\n' for k, v in all_labels.items())
        + "COPY manifests /manifests\nCOPY metadata /metadata\n"
    )
    (out / "Containerfile").write_text(containerfile)
    print(f"Generated OLM bundle {csv_name} at {out} ({len(CRDS)} CRDs)")


if __name__ == "__main__":
    main()
