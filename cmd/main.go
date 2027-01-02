//go:debug fips140=on

/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awsnlb"
	"github.com/openshift/etcd-multicluster-control-operator/internal/controller"
	"github.com/openshift/etcd-multicluster-control-operator/internal/endpointalloc"
	"github.com/openshift/etcd-multicluster-control-operator/internal/fips"
	webhookv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/internal/webhook/v1alpha1"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(certmanagerv1.AddToScheme(scheme))
	utilruntime.Must(etcdclusterv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

// awsnlbListenerQuota is the AWS listener quota of one NLB; it is not
// adjustable, so it bounds the endpoint port range of an aws-nlb pool.
const awsnlbListenerQuota = 50

// nolint:gocyclo
func main() {
	// The backup-upload subcommand runs before controller-runtime's flags
	// exist: a backup Job's upload container invokes the operator's own
	// image with "backup-upload --file ..." (#6, ADR-0055), and the
	// subcommand's flag set is its own, never the manager's.
	if len(os.Args) > 1 && os.Args[1] == "backup-upload" {
		if err := runBackupUpload(context.Background(), os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var webhookPort int
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var requireFIPS bool
	var watchNamespace string
	var awsRegion, awsSTSRoleARN, awsNLBName, awsNLBVPCID, awsNLBSubnets string
	var awsNLBAssumeRoleARN, awsNLBExternalID string
	var endpointPortRange string
	var awsNLBMaxPool int
	var maxConcurrentReconciles, dataplaneBurst int
	var dataplaneQPS float64
	var gapDebounce, zonePendingThreshold time.Duration
	var autoReplaceMode string
	var autoReplaceHostPathDebounce, autoReplacePVCDebounce time.Duration
	var operatorImage string
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.IntVar(&webhookPort, "webhook-port", 9443, "Port the webhook server listens on. "+
		"Defaults to 9443. Set -1 to disable the webhook server.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	flag.BoolVar(&requireFIPS, "require-fips", true,
		"Refuse to start unless Go's FIPS 140-3 mode is active. FIPS is the "+
			"build baseline (ADR-0033); set false only for a deliberate non-FIPS run.")
	// Resolve numeric flag defaults from environment variables before
	// registering flags so OLM Subscription.spec.config.env configures the
	// operator cleanly while explicit CLI flags still take precedence.
	// Malformed numeric env vars fail closed at startup rather than
	// silently reverting to defaults.
	defaultMaxPool, err := envIntOrDefault("AWS_NLB_MAX_POOL", endpointalloc.DefaultMaxPool)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defaultMaxConcurrent, err := envIntOrDefault("MAX_CONCURRENT_RECONCILES", controller.DefaultMaxConcurrentReconciles)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defaultPlaneQPS, err := envFloatOrDefault("DATAPLANE_QPS", controller.DefaultPlaneQPS)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defaultPlaneBurst, err := envIntOrDefault("DATAPLANE_BURST", controller.DefaultPlaneBurst)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	flag.StringVar(&watchNamespace, "watch-namespace", envOrDefault("WATCH_NAMESPACE", ""),
		"Restrict the controller cache to one namespace (empty watches all). "+
			"Multiple hubs on one management cluster use this to own disjoint quorums. "+
			"Defaults to WATCH_NAMESPACE.")
	flag.StringVar(&awsRegion, "aws-region", envOrDefault("AWS_REGION", ""),
		"AWS region of the operator-owned NLB pool, and the default region for "+
			"Dataplanes using spec.sts when their own region is empty. Setting the "+
			"--aws-nlb-* flags together enables the aws-nlb endpoint provider; quorums "+
			"selecting it without these flags report ProviderNotConfigured. "+
			"Defaults to AWS_REGION.")
	flag.StringVar(&awsSTSRoleARN, "aws-sts-role-arn", envOrDefault("AWS_STS_ROLE_ARN", ""),
		"Full IAM role ARN the operator assumes for Dataplanes using spec.sts when "+
			"their own spec.sts.roleARN is empty. A Dataplane's roleARN overrides this "+
			"flag for that plane. No bare role names are resolved. Defaults to AWS_STS_ROLE_ARN.")
	flag.StringVar(&awsNLBName, "aws-nlb-name", envOrDefault("AWS_NLB_NAME", ""),
		"Base name of the operator-owned NLB pool (at most 29 characters, conventionally <fleet>-vip): "+
			"pool member i is <base>-<i>, for example eqo-vip-0, eqo-vip-1. Defaults to AWS_NLB_NAME.")
	flag.StringVar(&awsNLBVPCID, "aws-nlb-vpc-id", envOrDefault("AWS_NLB_VPC_ID", ""),
		"VPC ID the NLB pool lives in — a member VPC, never only the management cluster's (ADR-0010). "+
			"Defaults to AWS_NLB_VPC_ID.")
	flag.StringVar(&awsNLBSubnets, "aws-nlb-subnets", envOrDefault("AWS_NLB_SUBNETS", ""),
		"Comma-separated private subnet IDs each pool NLB is placed across. Defaults to AWS_NLB_SUBNETS.")
	flag.StringVar(&awsNLBAssumeRoleARN, "aws-nlb-assume-role-arn", envOrDefault("AWS_NLB_ASSUME_ROLE_ARN", ""),
		"IAM role ARN to assume for pool NLB operations when the NLBs live in a "+
			"different AWS account than the management cluster. Empty keeps the default "+
			"credential chain (IRSA, environment or shared profile). Defaults to AWS_NLB_ASSUME_ROLE_ARN.")
	flag.StringVar(&awsNLBExternalID, "aws-nlb-external-id", envOrDefault("AWS_NLB_EXTERNAL_ID", ""),
		"External ID the assumed role's trust policy requires. Ignored unless "+
			"--aws-nlb-assume-role-arn is set. Defaults to AWS_NLB_EXTERNAL_ID.")
	flag.StringVar(&endpointPortRange, "endpoint-port-range",
		envOrDefault("ENDPOINT_PORT_RANGE", endpointalloc.DefaultPortRange),
		"Inclusive first-last range every quorum's client port is assigned from, for both endpoint "+
			"providers. With aws-nlb the range is the listener-port set of each pool NLB, so its size "+
			"must be at most 50 (the NLB listener quota); with external it is the port set of the "+
			"declared VIP host. Defaults to ENDPOINT_PORT_RANGE.")
	flag.IntVar(&awsNLBMaxPool, "aws-nlb-max-pool", defaultMaxPool,
		"Most NLBs the aws-nlb pool may grow to (1-50). A quorum that finds every port of every pool "+
			"NLB taken reports EndpointReady=False/PoolExhausted. Defaults to AWS_NLB_MAX_POOL.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", defaultMaxConcurrent,
		"EtcdClusters reconciled at once. Each quorum still reconciles on one worker at a time. "+
			"Defaults to MAX_CONCURRENT_RECONCILES.")
	flag.Float64Var(&dataplaneQPS, "dataplane-qps", defaultPlaneQPS,
		"Sustained requests per second of each data-plane Kubernetes client, for both the kubeconfig "+
			"and the STS profile. The client-go default is 5. Defaults to DATAPLANE_QPS.")
	flag.IntVar(&dataplaneBurst, "dataplane-burst", defaultPlaneBurst,
		"Request burst of each data-plane Kubernetes client. The client-go default is 10. "+
			"Defaults to DATAPLANE_BURST.")
	flag.DurationVar(&gapDebounce, "dataplane-gap-debounce", controller.DefaultGapDebounce,
		"How long a Dataplane that was Ready keeps its Ready condition while an operational "+
			"probe fails (#59): the Available condition is immediate, but a plane losing Ready is a "+
			"placement gap, and a transient blip must never churn a settled quorum.")
	flag.DurationVar(&zonePendingThreshold, "dataplane-zone-pending-threshold", controller.DefaultZonePendingThreshold,
		"How long a member pod on a data plane may stay Pending with PodScheduled=False before its "+
			"availability zone reports Impaired and new placements skip it (#59).")
	flag.StringVar(&autoReplaceMode, "auto-replace-mode",
		envOrDefault("AUTO_REPLACE_MODE", etcdclusterv1alpha1.AutoReplaceEnabled),
		"Fleet default for how the operator responds to a sustained single-member failure (#24): "+
			"Enabled replaces the member automatically, SuggestOnly only reports a recommendation, "+
			"Disabled turns the response off. An EtcdCluster's spec.autoReplace overrides it per quorum. "+
			"Defaults to AUTO_REPLACE_MODE.")
	flag.DurationVar(&autoReplaceHostPathDebounce, "auto-replace-hostpath-debounce",
		controller.DefaultAutoReplaceHostPathDebounce,
		"How long a failed hostPath member (its node gone or NotReady, #24) must stay failed before a "+
			"same-plane replacement may act.")
	flag.DurationVar(&autoReplacePVCDebounce, "auto-replace-pvc-debounce", controller.DefaultAutoReplacePVCDebounce,
		"How long a failed PVC-backed member must stay failed — including its re-advertise and volume "+
			"reattach window (#24) — before an escalation may act.")
	flag.StringVar(&operatorImage, "operator-image", os.Getenv("OPERATOR_IMAGE"),
		"Image reference of this operator itself, used as the backup Jobs' upload container image (#6). "+
			"Defaults to the OPERATOR_IMAGE environment variable.")
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	// FIPS is the build baseline (#14, ADR-0033). Report the mode this
	// process actually got — GODEBUG can be supplied by the container
	// environment, so the build configuration is not proof — and fail closed
	// when the mode is required but inactive rather than serving traffic with
	// non-compliant crypto.
	setupLog.Info("FIPS 140-3 mode",
		"enabled", fips.Enabled(), "required", requireFIPS, "module", fips.Module())
	if err := fips.Enforce(requireFIPS); err != nil {
		setupLog.Error(err, "refusing to start")
		os.Exit(1)
	}

	// The aws-nlb endpoint provider is opt-in: its client is built only
	// when every flag is present, so a kind or external-VIP deployment
	// never touches AWS (ADR-0031).
	awsnlbCfg := awsnlbConfig(awsRegion, awsNLBName, awsNLBVPCID, awsNLBSubnets, awsNLBAssumeRoleARN, awsNLBExternalID)
	portRange, err := endpointOptions(endpointPortRange, awsNLBMaxPool, awsnlbCfg)
	if err != nil {
		setupLog.Error(err, "Invalid endpoint flags")
		os.Exit(1)
	}
	planeLimits, err := throughputOptions(maxConcurrentReconciles, dataplaneQPS, dataplaneBurst)
	if err != nil {
		setupLog.Error(err, "Invalid throughput flags")
		os.Exit(1)
	}
	if err := availabilityOptions(gapDebounce, zonePendingThreshold,
		autoReplaceHostPathDebounce, autoReplacePVCDebounce, autoReplaceMode); err != nil {
		setupLog.Error(err, "Invalid availability flags")
		os.Exit(1)
	}
	var nlbClient awsnlb.Client
	if awsnlbCfg != nil && awsnlbCfg.Configured() {
		nlb, err := awsnlb.NewClient(context.Background(), *awsnlbCfg)
		if err != nil {
			setupLog.Error(err, "Failed to build the AWS NLB client")
			os.Exit(1)
		}
		nlbClient = nlb
	} else if awsnlbCfg != nil {
		setupLog.Info("aws-nlb provider is incompletely configured",
			"region", awsRegion, "name", awsNLBName, "vpc", awsNLBVPCID, "subnets", awsNLBSubnets)
	}

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Initial webhook TLS options
	webhookTLSOpts := tlsOpts
	webhookServerOptions := webhook.Options{
		TLSOpts: webhookTLSOpts,
		Port:    webhookPort,
	}

	if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhook-cert-path", webhookCertPath, "webhook-cert-name", webhookCertName, "webhook-cert-key", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// Metrics certificates are not managed by cert-manager. To do so, enable
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml and
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheOptions(watchNamespace),
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "7b7d2541.io",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	// Fail fast when an existing Dataplane would be unreachable by design:
	// STS auth with no region or no assume-role target resolvable from its
	// own spec or the operator flags.
	if err := requireDataplaneSTSSettings(context.Background(), mgr.GetAPIReader(), awsRegion, awsSTSRoleARN); err != nil {
		setupLog.Error(err, "Dataplane STS auth is incomplete")
		os.Exit(1)
	}

	// The management cluster's identity for Member.spec.owner (#53,
	// ADR-0048): the kube-system Namespace UID, read once at startup
	// through the uncached API reader so --watch-namespace cache scoping
	// never blocks it.
	clusterID, err := resolveClusterID(context.Background(), mgr.GetAPIReader())
	if err != nil {
		setupLog.Error(err, "Failed to read the kube-system namespace UID")
		os.Exit(1)
	}
	setupLog.Info("Control-plane cluster identity", "clusterID", clusterID)

	if err := (&controller.EtcdClusterReconciler{
		Client:                      mgr.GetClient(),
		Scheme:                      mgr.GetScheme(),
		AWSNLB:                      awsnlbCfg,
		NLBClient:                   nlbClient,
		PortRange:                   portRange,
		MaxNLBPool:                  awsNLBMaxPool,
		MaxConcurrentReconciles:     maxConcurrentReconciles,
		PlaneLimits:                 planeLimits,
		AWSRegion:                   awsRegion,
		AWSSTSRoleARN:               awsSTSRoleARN,
		ClusterID:                   clusterID,
		AutoReplaceMode:             autoReplaceMode,
		AutoReplaceHostPathDebounce: autoReplaceHostPathDebounce,
		AutoReplacePVCDebounce:      autoReplacePVCDebounce,
		OperatorImage:               operatorImage,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "etcdcluster")
		os.Exit(1)
	}
	if err := (&controller.DataplaneReconciler{
		Client:               mgr.GetClient(),
		Scheme:               mgr.GetScheme(),
		AWSRegion:            awsRegion,
		AWSSTSRoleARN:        awsSTSRoleARN,
		PlaneLimits:          planeLimits,
		GapDebounce:          gapDebounce,
		ZonePendingThreshold: zonePendingThreshold,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "dataplane")
		os.Exit(1)
	}
	// nolint:goconst
	if os.Getenv("ENABLE_WEBHOOKS") != "false" {
		if err := webhookv1alpha1.SetupEtcdClusterWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "EtcdCluster")
			os.Exit(1)
		}
		if err := webhookv1alpha1.SetupDataplaneWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "Dataplane")
			os.Exit(1)
		}
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// cacheOptions scopes the manager's cache to one namespace when
// --watch-namespace is set. That is how multiple control hubs share one
// management cluster with disjoint quorum ownership (ADR-0009): each hub
// watches only its own namespace, so two hubs never reconcile the same
// EtcdCluster. An empty value keeps the cache cluster-wide.
// awsnlbConfig builds the NLB pool configuration from the operator
// flags. No flag set means the provider is absent (nil), so quorums using
// provider aws-nlb report ProviderNotConfigured. A partial set still
// yields a Config so the startup log can report exactly what is missing.
func awsnlbConfig(region, name, vpcID, subnets, assumeRoleARN, externalID string) *awsnlb.Config {
	if region == "" && name == "" && vpcID == "" && subnets == "" && assumeRoleARN == "" && externalID == "" {
		return nil
	}
	var ids []string
	for s := range strings.SplitSeq(subnets, ",") {
		if s = strings.TrimSpace(s); s != "" {
			ids = append(ids, s)
		}
	}
	return &awsnlb.Config{
		Region:           region,
		LoadBalancerName: name,
		VPCID:            vpcID,
		SubnetIDs:        ids,
		AssumeRoleARN:    assumeRoleARN,
		ExternalID:       externalID,
	}
}

// endpointOptions parses and validates the endpoint flags. The port range
// feeds both providers' allocator; with the aws-nlb provider configured its
// size is the number of listeners per pool NLB, which AWS caps at 50, and the
// pool base must leave room for the "-<index>" suffix inside the 32-character
// NLB name limit.
func endpointOptions(portRange string, maxPool int, nlb *awsnlb.Config) (endpointalloc.PortRange, error) {
	rng, err := endpointalloc.ParsePortRange(portRange)
	if err != nil {
		return endpointalloc.PortRange{}, fmt.Errorf("--endpoint-port-range: %w", err)
	}
	if maxPool < 1 || maxPool > awsnlb.MaxPoolSize {
		return endpointalloc.PortRange{}, fmt.Errorf("--aws-nlb-max-pool %d must be between 1 and %d",
			maxPool, awsnlb.MaxPoolSize)
	}
	if nlb == nil {
		return rng, nil
	}
	if len(nlb.LoadBalancerName) > awsnlb.MaxPoolBaseLength {
		return endpointalloc.PortRange{}, fmt.Errorf(
			"--aws-nlb-name %q has %d characters; at most %d "+
				"(pool members are <name>-<index> within the 32-character NLB name limit)",
			nlb.LoadBalancerName, len(nlb.LoadBalancerName), awsnlb.MaxPoolBaseLength)
	}
	if nlb.Configured() && rng.Size() > awsnlbListenerQuota {
		return endpointalloc.PortRange{}, fmt.Errorf(
			"--endpoint-port-range %s has %d ports; with the aws-nlb provider at most %d (the listener quota of one NLB)",
			rng, rng.Size(), awsnlbListenerQuota)
	}
	return rng, nil
}

// throughputOptions validates the concurrency and data-plane client flags.
// Zero would silently mean "the default" to controller-runtime (workers) and
// client-go (QPS and burst), and a negative QPS disables client-go's limiter;
// the operator refuses both so a typo cannot change the load it puts on the
// planes.
func throughputOptions(maxConcurrent int, qps float64, burst int) (controller.PlaneLimits, error) {
	if maxConcurrent < 1 {
		return controller.PlaneLimits{}, fmt.Errorf("--max-concurrent-reconciles %d must be at least 1", maxConcurrent)
	}
	if qps <= 0 {
		return controller.PlaneLimits{}, fmt.Errorf("--dataplane-qps %v must be greater than 0", qps)
	}
	if burst < 1 {
		return controller.PlaneLimits{}, fmt.Errorf("--dataplane-burst %d must be at least 1", burst)
	}
	return controller.PlaneLimits{QPS: float32(qps), Burst: burst}, nil
}

// availabilityOptions validates the availability-probing and auto-replace
// flags (#59, #24, ADR-0052): a non-positive duration would mean a plane
// flips Ready=False on its first blip (churning settled quorums) or a
// member is replaced before its failure is sustained, and an unknown
// auto-replace mode would silently fall back to the fleet default — the
// operator refuses all three at startup.
func availabilityOptions(gapDebounce, zonePendingThreshold, hostPathDebounce, pvcDebounce time.Duration,
	autoReplaceMode string) error {

	for _, flagValue := range []struct {
		name string
		d    time.Duration
	}{
		{name: "--dataplane-gap-debounce", d: gapDebounce},
		{name: "--dataplane-zone-pending-threshold", d: zonePendingThreshold},
		{name: "--auto-replace-hostpath-debounce", d: hostPathDebounce},
		{name: "--auto-replace-pvc-debounce", d: pvcDebounce},
	} {
		if flagValue.d <= 0 {
			return fmt.Errorf("%s %s must be a positive duration", flagValue.name, flagValue.d)
		}
	}
	switch autoReplaceMode {
	case etcdclusterv1alpha1.AutoReplaceEnabled,
		etcdclusterv1alpha1.AutoReplaceSuggestOnly,
		etcdclusterv1alpha1.AutoReplaceDisabled:
	default:
		return fmt.Errorf("--auto-replace-mode %q must be %s, %s or %s",
			autoReplaceMode, etcdclusterv1alpha1.AutoReplaceEnabled,
			etcdclusterv1alpha1.AutoReplaceSuggestOnly, etcdclusterv1alpha1.AutoReplaceDisabled)
	}
	return nil
}

func cacheOptions(namespace string) cache.Options {
	if namespace == "" {
		return cache.Options{}
	}
	return cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}}
}

// envOrDefault returns the trimmed environment variable value when non-empty,
// or fallback otherwise. Used so OLM Subscription.spec.config.env configures
// the operator on ROSA HCP without overriding explicit CLI flags.
func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// envIntOrDefault parses a non-empty integer environment variable, failing
// closed on invalid syntax rather than silently reverting to fallback.
func envIntOrDefault(key string, fallback int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return n, nil
}

// envFloatOrDefault parses a non-empty float64 environment variable, failing
// closed on invalid syntax rather than silently reverting to fallback.
func envFloatOrDefault(key string, fallback float64) (float64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, v, err)
	}
	return f, nil
}

// requireDataplaneSTSSettings fails startup when an existing Dataplane uses
// STS auth but cannot build a client from its own spec and the operator
// flags: no region (neither spec.sts.region nor --aws-region) or no role
// (neither spec.sts.roleARN nor --aws-sts-role-arn) (#18). Dataplanes that
// supply both themselves, and kubeconfig-profile Dataplanes, are unaffected.
func requireDataplaneSTSSettings(ctx context.Context, reader client.Reader, awsRegion, awsSTSRoleARN string) error {
	var dataplanes etcdclusterv1alpha1.DataplaneList
	if err := reader.List(ctx, &dataplanes); err != nil {
		return fmt.Errorf("listing dataplanes: %w", err)
	}
	var missingRegion, missingRole []string
	for _, dp := range dataplanes.Items {
		if !dp.Spec.STS.Configured() {
			continue
		}
		if dp.Spec.STS.Region == "" && awsRegion == "" {
			missingRegion = append(missingRegion, dp.Name)
		}
		if dp.Spec.STS.RoleARN == "" && awsSTSRoleARN == "" {
			missingRole = append(missingRole, dp.Name)
		}
	}
	var problems []string
	if len(missingRegion) > 0 {
		problems = append(problems, fmt.Sprintf(
			"dataplanes %s use spec.sts without spec.sts.region; set --aws-region or set region on each",
			strings.Join(missingRegion, ", ")))
	}
	if len(missingRole) > 0 {
		problems = append(problems, fmt.Sprintf(
			"dataplanes %s use spec.sts without spec.sts.roleARN; set --aws-sts-role-arn or set roleARN on each",
			strings.Join(missingRole, ", ")))
	}
	if len(problems) == 0 {
		return nil
	}
	return errors.New(strings.Join(problems, "; "))
}

// resolveClusterID reads the management cluster's identity: the
// metadata.uid of the kube-system Namespace, the standard Kubernetes
// cluster-ID convention (KEP-2149) and the Member.spec.owner clusterID
// (#53, ADR-0048). The reader must be uncached — the manager's API reader
// — so a --watch-namespace scoped cache never blocks the read. A missing
// namespace or an empty UID is an error: the operator refuses to project
// Members it cannot attribute.
func resolveClusterID(ctx context.Context, reader client.Reader) (string, error) {
	var ns corev1.Namespace
	if err := reader.Get(ctx, client.ObjectKey{Name: metav1.NamespaceSystem}, &ns); err != nil {
		return "", fmt.Errorf("reading namespace %s: %w", metav1.NamespaceSystem, err)
	}
	if ns.UID == "" {
		return "", fmt.Errorf("namespace %s carries no UID", metav1.NamespaceSystem)
	}
	return string(ns.UID), nil
}
