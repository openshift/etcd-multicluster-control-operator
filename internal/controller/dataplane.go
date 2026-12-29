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

package controller

import (
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	etcdclusterv1alpha1 "github.com/openshift/etcd-multicluster-control-operator/api/v1alpha1"
	"github.com/openshift/etcd-multicluster-control-operator/internal/awssts"
	memberv1alpha1 "github.com/openshift/etcd-multicluster-member-operator/api/v1alpha1"
)

// memberPlacement is what the control operator knows about one member's
// placement, resolved from its data plane (ADR-0036). The control operator
// chooses the plane and, under clusterZone, the zone — never a node: the pod
// is scheduled first and the address is adopted from where it landed.
//
// Member is the member's name (ND11): <quorum>-<plane> with the -a/-b
// suffix, read from status.placement — never derived from the plane here,
// because a successor can coexist with the member it replaces on the same
// plane. It drives the projected Member, its Certificate, its data dir and
// its claim name.
//
// NodeName and NodeIP are the ADOPTED node and address (the Member's spec),
// empty until adoption. ObservedNodeName and ObservedNodeIP are where the pod
// runs now (the Member's status); they differ from the adopted pair when the
// member moved. ObservedPodIP is the pod's own IP: two members of one quorum
// on one plane peer pod-to-pod, so the serving certificate must carry it
// alongside the node IP (#42, ND12) — it is empty while no pod is scheduled.
// ClientNodePort and PeerNodePort are read back from the
// Member's status: the plane's API server assigns them to the member's
// Service, and they are the ports in its advertised URLs (ADR-0030); both are
// zero until the member operator has created that Service.
type memberPlacement struct {
	Quorum    string
	Member    string
	DataPlane string

	NodeName string
	NodeIP   string

	ObservedNodeName string
	ObservedNodeIP   string
	ObservedPodIP    string

	ClientNodePort int32
	PeerNodePort   int32

	// Zone is the availability zone the member is constrained to (#8): the
	// live Member's spec.zone, or — for a member about to be created under
	// clusterZone — the zone assigned to it now. Empty under cluster.
	Zone string

	// Retiring marks a member of status.placement.current that target no
	// longer carries: its raft entry is a removal target for the
	// membership engine once its replacement has joined, and it is
	// excluded from the statuses and projections the quorum converges on.
	Retiring bool

	// SuccessorOf names the member this placement replaces (#42, ND8): set
	// for the in-flight successor of a same-plane replacement, which is a
	// Member object rather than a placement entry — current lists settled
	// members and target does not move, so the successor joins the
	// placements here, derived from its successor-of annotation, until the
	// roll flips current to name it. Empty for every settled member,
	// including a successor whose predecessor is gone.
	SuccessorOf string

	// Replaced names the predecessor of a settled member whose
	// replacement has flipped but not finished (#42, ND8): current names
	// this member, its successor-of record is live, and the predecessor's
	// Member still exists — it must leave raft and be deleted before the
	// replacement is done. SuccessorOf (pre-flip) and Replaced (post-flip)
	// together are the whole in-flight life of a replacement record; a
	// spent record (see replacedPredecessor) sets neither.
	Replaced string

	// StepUnresolved marks a settled member that is the unresolved
	// successor of an in-place step (#15 RC): it carries the replaced-from
	// record of a step and does not run the applied state, so a step is in
	// flight whatever the spec currently declares — a spec reverted to the
	// applied state mid-step must not strand its successor behind the
	// readiness gates. Derived from the live Member, so a placement whose
	// plane could not be read never reports it.
	StepUnresolved bool

	// Unreachable marks a memberPlacement whose data plane could not be
	// resolved this pass (Defect A, #21/#24 groundwork): the placement is
	// synthesized from the quorum's recorded history so the pass does not
	// abort before the membership engine can remove a dead voter and
	// health probes can run. The phases that dial the plane — projection,
	// the pass's endpoint set — skip it; its recorded address is only what
	// KnownMembers remembers, never a guess.
	Unreachable bool

	// Exists reports that the Member CR is present on the plane. Bootstrapped
	// that its spec already carries the bootstrap member list (founding
	// adoption or learner join done), State its initialClusterState, and
	// PVCBacked that it runs on a data claim rather than a host path.
	Exists       bool
	Bootstrapped bool
	State        string
	PVCBacked    bool

	// VerifiedArchitectures is the member's own architecture pin, read back
	// from its live spec (#15): immutable for the member's life, so a
	// replacement successor that relies on its predecessor's presence as its
	// destination evidence carries the pin forward — the durable record of
	// what that evidence proved. Empty for a member born without one (a
	// founder, a legacy member).
	VerifiedArchitectures []string

	// RunningImage is the image the member's pod currently runs (its status
	// report), and EffectiveConfig the configuration its render carries
	// (its spec) (#15): the destination credit and the predecessor's pin
	// record certify only the exact workload a serving member runs — never
	// another image's or configuration's.
	RunningImage    string
	EffectiveConfig *memberv1alpha1.MemberEffectiveConfig

	// Serving reports that the member's pod is observed running NOW (#15):
	// the member operator reports PodRunning=True under a pod UID. A
	// status.image alone is no such observation — it outlives the pod that
	// reported it — so only a serving member's presence credits its plane
	// as a legacy destination (verifyDestination).
	Serving bool
}

// adopted reports whether the member's address has been adopted.
func (p memberPlacement) adopted() bool { return p.NodeIP != "" }

// activePlacements returns the placements the quorum is converging on:
// every placement except the members being retired.
func activePlacements(placements []memberPlacement) []memberPlacement {
	active := make([]memberPlacement, 0, len(placements))
	for _, p := range placements {
		if !p.Retiring {
			active = append(active, p)
		}
	}
	return active
}

// observed reports whether the member pod has been scheduled and the Service
// has published both NodePorts: everything adoption needs. The pod's own IP
// is part of that (#42, ND12): the serving certificate must name it before
// the member adopts, or a same-plane peer rejects its pod-to-pod connections
// from the first dial.
func (p memberPlacement) observed() bool {
	return p.ObservedNodeIP != "" && p.ObservedPodIP != "" && p.ClientNodePort != 0 && p.PeerNodePort != 0
}

// moved reports an adopted member whose pod now runs at a different node IP
// than the one it advertises and that can be re-advertised. A hostPath member
// is pinned to its adopted node, so it only re-advertises when the SAME node
// came back with a new IP; a hostPath member on another node, or whose node
// is gone, is the replace case, not a move.
func (p memberPlacement) moved() bool {
	if !p.adopted() || p.ObservedNodeIP == "" || p.ObservedNodeIP == p.NodeIP {
		return false
	}
	return p.PVCBacked || p.ObservedNodeName == p.NodeName
}

// targetIP and targetNode are the address and node the member advertises, or
// is about to: the observed ones for a member awaiting adoption or
// re-advertise, else the adopted ones. The serving certificate must cover the
// target before it is adopted.
func (p memberPlacement) targetIP() string {
	if (!p.adopted() && p.ObservedNodeIP != "") || p.moved() {
		return p.ObservedNodeIP
	}
	return p.NodeIP
}

func (p memberPlacement) targetNode() string {
	if (!p.adopted() && p.ObservedNodeName != "") || p.moved() {
		return p.ObservedNodeName
	}
	return p.NodeName
}

// adopt sets the adopted pair to the observed one.
func (p *memberPlacement) adopt() {
	p.NodeName, p.NodeIP = p.ObservedNodeName, p.ObservedNodeIP
}

// bootstrapPeerList renders the founding members' initial cluster once
// every placement has an address and has published its peer NodePort. Until
// then it returns (nil, false) and the control operator withholds
// spec.initialCluster so no member starts against an incomplete member list
// (ADR-0030, ADR-0036).
func bootstrapPeerList(placements []memberPlacement) ([]memberv1alpha1.MemberPeer, bool) {
	peers := make([]memberv1alpha1.MemberPeer, 0, len(placements))
	for _, p := range placements {
		if p.PeerNodePort == 0 || !p.adopted() {
			return nil, false
		}
		peers = append(peers, memberv1alpha1.MemberPeer{
			Name:    p.Member,
			PeerURL: memberPeerURL(p),
		})
	}
	return peers, true
}

// rememberDataplanes persists every data plane the quorum has used:
// retired planes leave the placement, but their cleanup (member removal,
// finalizer) still needs to resolve them (ADR-0019). Their Dataplane
// objects stay resolvable until that cleanup is done: the Dataplane
// finalizer holds on the residue (ADR-0027).
func (r *EtcdClusterReconciler) rememberDataplanes(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) error {
	known := append([]etcdclusterv1alpha1.DataplaneReference{}, q.Status.KnownDataplanes...)
	changed := false
	for plane := range placementPlanes(q) {
		found := false
		for _, k := range known {
			if k.Name == plane {
				found = true
				break
			}
		}
		if !found {
			known = append(known, etcdclusterv1alpha1.DataplaneReference{Name: plane})
			changed = true
		}
	}
	if !changed {
		return nil
	}
	q.Status.KnownDataplanes = known
	return r.persistStatus(ctx, q)
}

// rememberMembers persists where each member is placed (name, data
// plane, peer URL). Unstarted learners are nameless in etcd's member
// list, so the peer URL is the attribution key for their cleanup
// (ADR-0019).
func (r *EtcdClusterReconciler) rememberMembers(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	placements []memberPlacement) error {
	known := append([]etcdclusterv1alpha1.KnownMember{}, q.Status.KnownMembers...)
	changed := false
	for _, p := range placements {
		if p.PeerNodePort == 0 || !p.adopted() {
			continue // no address adopted yet, or the Service has not published its NodePort
		}
		km := etcdclusterv1alpha1.KnownMember{
			MemberName: p.Member,
			DataPlane:  p.DataPlane,
			PeerURL:    memberPeerURL(p),
		}
		found := false
		for i := range known {
			if known[i].MemberName == km.MemberName {
				if known[i] != km {
					known[i] = km // placement may have moved nodes
					changed = true
				}
				found = true
				break
			}
		}
		if !found {
			known = append(known, km)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	q.Status.KnownMembers = known
	return r.persistStatus(ctx, q)
}

// knownMemberByPeerURLs attributes a (possibly unstarted) etcd member to
// its data plane via the remembered peer URLs.
func knownMemberByPeerURLs(q *etcdclusterv1alpha1.EtcdCluster, peerURLs []string) *etcdclusterv1alpha1.KnownMember {
	for i := range q.Status.KnownMembers {
		if slices.Contains(peerURLs, q.Status.KnownMembers[i].PeerURL) {
			return &q.Status.KnownMembers[i]
		}
	}
	return nil
}

// allDataplaneRefs returns every data plane the quorum has used — current
// and target placement plus known history (ADR-0019): teardown paths must
// clean up retired planes too.
func allDataplaneRefs(q *etcdclusterv1alpha1.EtcdCluster) []etcdclusterv1alpha1.DataplaneReference {
	seen := map[string]bool{}
	var refs []etcdclusterv1alpha1.DataplaneReference
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		refs = append(refs, etcdclusterv1alpha1.DataplaneReference{Name: name})
	}
	for plane := range placementPlanes(q) {
		add(plane)
	}
	for _, dp := range q.Status.KnownDataplanes {
		add(dp.Name)
	}
	return refs
}

// planeOfMember attributes a member name to its data plane through the
// quorum's placement and remembered history. A member's name is not its
// plane (ND11: the -a/-b suffix), so the plane is looked up, never
// trimmed off the name.
func planeOfMember(q *etcdclusterv1alpha1.EtcdCluster, member string) string {
	for _, pm := range q.Status.Placement.Current {
		if pm.Member == member {
			return pm.Name
		}
	}
	for _, pm := range q.Status.Placement.Target {
		if pm.Member == member {
			return pm.Name
		}
	}
	for _, km := range q.Status.KnownMembers {
		if km.MemberName == member {
			return km.DataPlane
		}
	}
	return ""
}

// planeInTarget reports whether the target placement still places a
// member on the plane: a retiring member's projection must not be
// deleted while its same-plane successor shares it (#42, ND8).
func planeInTarget(q *etcdclusterv1alpha1.EtcdCluster, plane string) bool {
	for _, pm := range q.Status.Placement.Target {
		if pm.Name == plane {
			return true
		}
	}
	return false
}

// placementOfMember finds a member's entry among the pass's placements
// (#15 RC): the membership admission guard needs the placement of a
// learner about to be promoted. nil when no placement carries the member.
func placementOfMember(placements []memberPlacement, member string) *memberPlacement {
	for i := range placements {
		if placements[i].Member == member {
			return &placements[i]
		}
	}
	return nil
}

// memberReady reads the PodRunning condition (booleans are forbidden in
// the API; the condition carries the ready state — ADR-0020). An absent
// condition counts as unknown.
func memberReady(qm *memberv1alpha1.Member) metav1.ConditionStatus {
	if c := meta.FindStatusCondition(qm.Status.Conditions, "PodRunning"); c != nil {
		return c.Status
	}
	return metav1.ConditionUnknown
}

// memberPodStatus derives the member pod's state for status reporting
// from the PodRunning condition reason (Running, Pending, Failed,
// NotReady, or Unknown when no condition exists yet).
func memberPodStatus(qm *memberv1alpha1.Member) string {
	if c := meta.FindStatusCondition(qm.Status.Conditions, "PodRunning"); c != nil {
		return c.Reason
	}
	return "Unknown"
}

// memberPeerURL is the member's advertised peer URL: the adopted node IP and
// the peer NodePort the plane's API server assigned to its Service
// (ADR-0030). Empty until the address is adopted.
func memberPeerURL(p memberPlacement) string {
	if !p.adopted() {
		return ""
	}
	return fmt.Sprintf("https://%s:%d", p.NodeIP, p.PeerNodePort)
}

// splitPeerURL parses an advertised member peer URL back into its node IP
// and peer NodePort. The remembered history stores peer URLs as the only
// identity an unstarted learner has (ADR-0019); the degraded placement of
// an unreachable plane (Defect A) re-hydrates its member's address from
// one. ok is false for anything not of the https://host:port shape.
func splitPeerURL(raw string) (addr string, port int32, ok bool) {
	host, portText, err := net.SplitHostPort(strings.TrimPrefix(raw, "https://"))
	if err != nil {
		return "", 0, false
	}
	n, err := strconv.ParseInt(portText, 10, 32)
	if err != nil || n < 1 {
		return "", 0, false
	}
	return host, int32(n), true
}

// memberTargetPeerURL is the peer URL the member has, or is about to
// re-advertise to: it differs from memberPeerURL while a move is pending.
func memberTargetPeerURL(p memberPlacement) string {
	if p.targetIP() == "" || p.PeerNodePort == 0 {
		return ""
	}
	return fmt.Sprintf("https://%s:%d", p.targetIP(), p.PeerNodePort)
}

// dataplaneCache caches per-data-plane clients. A kubeconfig-profile
// client (ADR-0014) is keyed by the Secret's resourceVersion so rotation
// rebuilds it; an STS-profile client (#18, ADR-0035) is keyed by the
// assumed role, cluster and resolved endpoint so a moved endpoint
// rebuilds it too.
type dataplaneCache struct {
	mu      sync.Mutex
	scheme  *runtime.Scheme
	clients map[string]cachedClient

	// awsRegion is the operator's --aws-region fallback for Dataplanes
	// whose spec.sts.region is empty.
	awsRegion string
	// awsSTSRoleARN is the operator's --aws-sts-role-arn: the role the
	// operator assumes for every sts-auth Dataplane that sets no
	// per-plane spec.sts.roleARN override.
	awsSTSRoleARN string
	// buildSTS builds a client for an STS-auth Dataplane and reports the
	// resolved API endpoint, which is part of the cache key. Tests inject
	// a fake; nil uses the awssts package.
	buildSTS stsClientBuilder

	// buildKubeconfig builds a client for a kubeconfig-auth Dataplane from
	// its parsed REST config. Tests inject a fake; nil uses client.New.
	buildKubeconfig kubeconfigClientBuilder

	// zonesSTS resolves an STS-auth Dataplane's availability zones (#8).
	// Tests inject a fake; nil uses awssts.ResolveZones.
	zonesSTS stsZoneResolver

	// limits is the --dataplane-qps/--dataplane-burst rate limit of every
	// client this cache builds, for the kubeconfig and the STS profile alike.
	limits PlaneLimits
}

type cachedClient struct {
	rv     string
	client client.Client
}

// stsClientBuilder builds an STS-auth client and returns its resolved
// endpoint. The endpoint participates in the cache key so a Dataplane
// whose endpoint moved gets a fresh client.
type stsClientBuilder func(ctx context.Context, cfg awssts.Config) (client.Client, string, error)

// kubeconfigClientBuilder builds a kubeconfig-auth client from its parsed
// REST config, which already carries the cache's rate limits.
type kubeconfigClientBuilder func(cfg *rest.Config) (client.Client, error)

// stsZoneResolver resolves an STS-auth plane's availability zones from
// its registered subnets (DescribeCluster + ec2:DescribeSubnets).
type stsZoneResolver func(ctx context.Context, cfg awssts.Config) ([]awssts.Zone, error)

// Defaults of --dataplane-qps and --dataplane-burst. The client-go defaults
// (QPS 5, burst 10) throttle one worker's fan-out across a plane's Members and
// Secrets well before eight workers share the plane's client (#36).
const (
	DefaultPlaneQPS   = 50
	DefaultPlaneBurst = 100
)

// PlaneLimits is the client-side rate limit applied to every data-plane
// client, whichever auth profile builds it. The zero value keeps the client-go
// defaults, which is what tests that never set it get.
type PlaneLimits struct {
	QPS   float32
	Burst int
}

// apply sets the limit on a plane's rest.Config.
func (l PlaneLimits) apply(cfg *rest.Config) {
	cfg.QPS = l.QPS
	cfg.Burst = l.Burst
}

func newDataplaneCache(awsRegion, awsSTSRoleARN string) *dataplaneCache {
	return &dataplaneCache{
		scheme:        remoteScheme(),
		clients:       map[string]cachedClient{},
		awsRegion:     awsRegion,
		awsSTSRoleARN: awsSTSRoleARN,
	}
}

// identityOf returns the cache key identifying the plane's CURRENT client
// (#15): the kubeconfig Secret's UID/resourceVersion, or the STS
// role/cluster/endpoint — the durable data-plane identity behind the
// Dataplane display name. Empty when the plane has no cached client yet
// (callers resolve the client first) or the cache is nil (a direct test
// reconciler): the empty identity matches only evidence recorded under an
// empty identity, never a resolved plane's.
func (c *dataplaneCache) identityOf(plane string) string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.clients[plane]; ok {
		return cached.rv
	}
	return ""
}

// remoteScheme is the API surface control needs on data planes: core
// (nodes, secrets, namespaces, pods), apps (the member-operator
// deployment probe, #59), discovery (the member-operator webhook's
// EndpointSlices, #59) and Member.
func remoteScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		panic(err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		panic(err)
	}
	if err := discoveryv1.AddToScheme(s); err != nil {
		panic(err)
	}
	if err := schedulingv1.AddToScheme(s); err != nil {
		panic(err)
	}
	if err := memberv1alpha1.AddToScheme(s); err != nil {
		panic(err)
	}
	return s
}

// operatorNamespace is where a Dataplane's kubeconfig Secret lives when
// its reference names no namespace: the namespace the control operator
// runs in (POD_NAMESPACE, else the service account's), "default" outside
// a cluster.
func operatorNamespace() string {
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		return ns
	}
	if raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
		if ns := strings.TrimSpace(string(raw)); ns != "" {
			return ns
		}
	}
	return "default"
}

// dpClient returns a cached client for the data plane, rebuilding it when
// the auth profile or its identity changed. An STS-profile Dataplane
// (#18, ADR-0035) is built through the AWS assume-role builder; a
// kubeconfig-profile one is untouched by that path. local must be a
// reader that can see the Secret's namespace even when the controller's
// cache is namespace-scoped (--watch-namespace): callers pass the
// uncached API reader.
func (c *dataplaneCache) dpClient(ctx context.Context, local client.Reader,
	dp *etcdclusterv1alpha1.Dataplane) (client.Client, error) {
	if dp.Spec.STS.Configured() {
		return c.stsClient(ctx, dp)
	}
	if dp.Spec.KubeconfigSecret.Name == "" {
		return nil, fmt.Errorf("dataplane %s sets neither kubeconfigSecret nor sts; exactly one is required", dp.Name)
	}

	ref := dp.Spec.KubeconfigSecret
	key := ref.Key
	if key == "" {
		key = "kubeconfig"
	}
	namespace := ref.Namespace
	if namespace == "" {
		namespace = operatorNamespace()
	}

	var secret corev1.Secret
	if err := local.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.Name}, &secret); err != nil {
		return nil, fmt.Errorf("reading kubeconfig secret %s/%s for Dataplane %s: %w", namespace, ref.Name, dp.Name, err)
	}
	raw, ok := secret.Data[key]
	if !ok || len(raw) == 0 {
		return nil, fmt.Errorf("kubeconfig secret %s/%s has no key %q", namespace, ref.Name, key)
	}

	// The Secret's UID and resourceVersion identify this exact content.
	version := string(secret.UID) + "/" + secret.ResourceVersion

	// Fast path: a cache hit must not pay for parsing and client construction.
	// The lock covers only the map lookup; the build below runs without it so
	// one plane's client construction cannot serialize every other plane.
	c.mu.Lock()
	cached, ok := c.clients[dp.Name]
	c.mu.Unlock()
	if ok && cached.rv == version {
		return cached.client, nil
	}

	cfg, err := c.kubeconfigRESTConfig(raw)
	if err != nil {
		return nil, fmt.Errorf("parsing kubeconfig for %s: %w", dp.Name, err)
	}
	build := c.buildKubeconfig
	if build == nil {
		build = c.kubeconfigClientFor
	}
	remote, err := build(cfg)
	if err != nil {
		return nil, fmt.Errorf("building client for %s: %w", dp.Name, err)
	}

	// Compare and insert under the lock. A concurrent miss may have stored
	// the same version while this client was being built; the loser's client
	// is discarded, as in the STS path.
	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.clients[dp.Name]; ok && cached.rv == version {
		return cached.client, nil
	}
	c.clients[dp.Name] = cachedClient{rv: version, client: remote}
	return remote, nil
}

// kubeconfigRESTConfig parses a plane's kubeconfig and applies the operator's
// client rate limit, which a kubeconfig never carries.
func (c *dataplaneCache) kubeconfigRESTConfig(raw []byte) (*rest.Config, error) {
	cfg, err := clientcmd.RESTConfigFromKubeConfig(raw)
	if err != nil {
		return nil, err
	}
	c.limits.apply(cfg)
	return cfg, nil
}

// kubeconfigClientFor is the production kubeconfig builder: the parsed REST
// config and the remote API surface the control operator needs.
func (c *dataplaneCache) kubeconfigClientFor(cfg *rest.Config) (client.Client, error) {
	return client.New(cfg, client.Options{Scheme: c.scheme})
}

// stsClient builds (or reuses) the client for an STS-profile Dataplane.
// The effective role is the per-plane spec.sts.roleARN when set, else the
// operator's --aws-sts-role-arn. The cache key names that effective role,
// the cluster and the resolved endpoint: changing any of them rebuilds the
// client, and an endpoint change self-heals through the awssts endpoint
// cache. Building before the key lookup is cheap — DescribeCluster is
// cached for 15 minutes in awssts, so a rebuild is a local client
// construction.
func (c *dataplaneCache) stsClient(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane) (client.Client, error) {
	cfg, err := c.stsConfig(dp)
	if err != nil {
		return nil, err
	}

	build := c.buildSTS
	if build == nil {
		build = c.stsClientFor
	}
	remote, endpoint, err := build(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("building STS client for Dataplane %s: %w", dp.Name, err)
	}

	key := fmt.Sprintf("sts:%s/%s@%s", cfg.RoleARN, cfg.ClusterName, endpoint)
	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.clients[dp.Name]; ok && cached.rv == key {
		return cached.client, nil
	}
	c.clients[dp.Name] = cachedClient{rv: key, client: remote}
	return remote, nil
}

// stsConfig resolves an STS-profile Dataplane's effective AWS settings:
// the region (spec.sts.region, else --aws-region) and the role
// (spec.sts.roleARN, else --aws-sts-role-arn).
func (c *dataplaneCache) stsConfig(dp *etcdclusterv1alpha1.Dataplane) (awssts.Config, error) {
	region := dp.Spec.STS.Region
	if region == "" {
		region = c.awsRegion
	}
	if region == "" {
		return awssts.Config{}, fmt.Errorf("dataplane %s sets spec.sts without spec.sts.region and the operator has no --aws-region", dp.Name)
	}
	roleARN := dp.Spec.STS.RoleARN
	if roleARN == "" {
		roleARN = c.awsSTSRoleARN
	}
	if roleARN == "" {
		return awssts.Config{}, fmt.Errorf("dataplane %s sets spec.sts without spec.sts.roleARN and the operator has no --aws-sts-role-arn", dp.Name)
	}
	return awssts.Config{
		ClusterName: dp.Spec.STS.ClusterName, RoleARN: roleARN, Region: region,
		QPS: c.limits.QPS, Burst: c.limits.Burst,
	}, nil
}

// dpZones reports the availability zones of an STS-profile Dataplane,
// resolved from the plane's registered subnets on the same assumed-role
// credentials as its client (#8, ADR-0036), sorted by zone ID. A
// kubeconfig-profile plane cannot report zones: it returns (nil, false,
// nil) and the caller leaves status.zones empty.
func (c *dataplaneCache) dpZones(ctx context.Context, dp *etcdclusterv1alpha1.Dataplane) ([]etcdclusterv1alpha1.DataplaneZone, bool, error) {
	if !dp.Spec.STS.Configured() {
		return nil, false, nil
	}
	cfg, err := c.stsConfig(dp)
	if err != nil {
		return nil, true, err
	}
	resolve := c.zonesSTS
	if resolve == nil {
		resolve = awssts.ResolveZones
	}
	found, err := resolve(ctx, cfg)
	if err != nil {
		return nil, true, fmt.Errorf("resolving zones of Dataplane %s: %w", dp.Name, err)
	}
	zones := make([]etcdclusterv1alpha1.DataplaneZone, 0, len(found))
	for _, z := range found {
		zones = append(zones, etcdclusterv1alpha1.DataplaneZone{ID: z.ID, Name: z.Name, Subnets: z.Subnets})
	}
	slices.SortFunc(zones, func(a, b etcdclusterv1alpha1.DataplaneZone) int { return strings.Compare(a.ID, b.ID) })
	if len(zones) == 0 {
		zones = nil
	}
	return zones, true, nil
}

// stsClientFor is the production STS builder: awssts resolves the
// endpoint and CA and wraps the transport with short-lived EKS bearer
// tokens, and the client uses the remoteScheme API surface.
func (c *dataplaneCache) stsClientFor(ctx context.Context, cfg awssts.Config) (client.Client, string, error) {
	restCfg, err := awssts.RestConfig(ctx, cfg)
	if err != nil {
		return nil, "", err
	}
	remote, err := client.New(restCfg, client.Options{Scheme: c.scheme})
	if err != nil {
		return nil, "", err
	}
	return remote, restCfg.Host, nil
}

// dataplaneClient resolves a Dataplane by name and returns its client.
// A Dataplane being deleted still resolves: its finalizer holds until
// every member and projection has left it (ADR-0027).
func (r *EtcdClusterReconciler) dataplaneClient(ctx context.Context, name string) (client.Client, error) {
	_, remote, err := r.dataplaneAndClient(ctx, name)
	return remote, err
}

// dataplaneAndClient is dataplaneClient that also returns the Dataplane
// object, for callers that need its spec or observed zones.
func (r *EtcdClusterReconciler) dataplaneAndClient(ctx context.Context, name string) (
	*etcdclusterv1alpha1.Dataplane, client.Client, error) {

	var dp etcdclusterv1alpha1.Dataplane
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &dp); err != nil {
		return nil, nil, fmt.Errorf("reading Dataplane %s: %w", name, err)
	}
	remote, err := r.dataplane.dpClient(ctx, r.freshReader(), &dp)
	if err != nil {
		return nil, nil, err
	}
	return &dp, remote, nil
}

// currentMember returns the data plane's Member, or nil when there is
// none yet (the Member, or its CRD, is absent). It carries the node the
// member is pinned to and the NodePorts its Service was assigned.
func currentMember(ctx context.Context, remote client.Client, quorum, member string) (*memberv1alpha1.Member, error) {
	var m memberv1alpha1.Member
	err := remote.Get(ctx, client.ObjectKey{Namespace: quorum, Name: member}, &m)
	switch {
	case err == nil:
		return &m, nil
	case apierrors.IsNotFound(err) || meta.IsNoMatchError(err):
		return nil, nil
	default:
		return nil, err
	}
}

// planeState is what placement needs to know about one data plane.
// unreachable marks a plane current carries a member on but this pass
// could not resolve (Defect A): its placement is degraded, not fatal.
type planeState struct {
	entry   etcdclusterv1alpha1.PlacementMember
	dp      *etcdclusterv1alpha1.Dataplane
	current *memberv1alpha1.Member
	remote  client.Client

	unreachable    bool
	unreachableErr error
}

// placementOf reads a live Member into a placement: the adopted node and
// address from its spec.advertisement, the observed ones and the NodePorts from its status.
func placementOf(entry etcdclusterv1alpha1.PlacementMember, m *memberv1alpha1.Member) memberPlacement {
	return memberPlacement{
		Quorum: m.Namespace, Member: entry.Member, DataPlane: entry.Name, Zone: m.Spec.Zone,
		NodeName: m.Spec.Advertisement.NodeName, NodeIP: m.Spec.Advertisement.Address,
		ObservedNodeName: m.Status.NodeName, ObservedNodeIP: m.Status.NodeIP, ObservedPodIP: m.Status.PodIP,
		ClientNodePort: m.Status.ClientNodePort, PeerNodePort: m.Status.PeerNodePort,
		Exists: true, Bootstrapped: len(m.Spec.InitialCluster) > 0, State: m.Spec.InitialClusterState,
		PVCBacked:             len(m.Spec.VolumeClaimTemplates) > 0,
		VerifiedArchitectures: m.Spec.VerifiedArchitectures,
		RunningImage:          m.Status.Image,
		EffectiveConfig:       m.Spec.EffectiveConfig,
		Serving:               memberServing(m),
	}
}

// memberServing reports whether the member operator observes the Member's
// pod running now (#15): PodRunning=True and a reported pod UID.
func memberServing(m *memberv1alpha1.Member) bool {
	c := meta.FindStatusCondition(m.Status.Conditions, "PodRunning")
	return c != nil && c.Status == metav1.ConditionTrue && m.Status.PodUID != ""
}

// resolvePlacements builds the client for every plane the quorum's
// placement names — status.placement.current (what exists) merged with
// status.placement.target (what is being converged to) — and reads each
// member's Member, if any. It selects no node (ADR-0036 I1): the member
// pod is scheduled by the plane, and the node it lands on is adopted
// afterwards from the Member's status.
//
// An entry of current whose member target no longer carries is a member
// being retired: the placement is marked Retiring, its raft entry becomes
// a removal target for the membership engine once its replacement has
// joined, and it is excluded from the statuses and projections the
// quorum converges on (ND8/ND11: during a replacement the successor and
// its predecessor legitimately share a plane).
//
// An unreachable plane an EXISTING member runs on is tolerated as a
// degraded placement (Defect A, #21/#24 groundwork): synthesized from the
// quorum's recorded history and marked Unreachable, so dead-voter removal
// and the health probes still execute while the dialing phases skip the
// plane. Only a plane the quorum has not reached yet (a fresh target
// admission), or a pass where no named plane resolves at all, still fails
// — reported to the caller as the placement failure it is.
//
// Under failureDomain clusterZone it decides each NEW member's zone (#8):
// a zone of its plane that no other member of the cluster holds,
// alphabetically — the zone target already carries from selection, or a
// fresh choice when the entry carries none. A zone with no node is
// eligible — the plane's zones come from its subnets, not from its
// nodes, and the pending pod makes the node appear. A member that
// already exists keeps its zone (Member.spec.zone is immutable), so every
// replacement re-derives its zone from the zones of the members that
// never left; a retiring member's zone counts free. When no zone
// qualifies the member is not projected and the error is a
// *noZoneAvailableError.
func (r *EtcdClusterReconciler) resolvePlacements(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster) ([]memberPlacement, error) {
	// The union: current entries first (in current order), then the
	// target entries the members have not reached yet.
	entries := append([]etcdclusterv1alpha1.PlacementMember{}, q.Status.Placement.Current...)
	currentPlanes := placementPlaneSet(q.Status.Placement.Current)
	for _, t := range q.Status.Placement.Target {
		if !currentPlanes[t.Name] {
			entries = append(entries, t)
		}
	}
	targetMembers := map[string]bool{}
	for _, t := range q.Status.Placement.Target {
		targetMembers[t.Member] = true
	}

	planes, err := r.resolvePlaneStates(ctx, q, entries, currentPlanes)
	if err != nil {
		return nil, err
	}

	// Zones the cluster's existing members hold: a new member must avoid
	// them. Existing members are never moved by this path.
	clusterZone := q.Spec.FailureDomainPolicy() == etcdclusterv1alpha1.FailureDomainClusterZone
	occupied := map[string]bool{}
	if clusterZone {
		for _, ps := range planes {
			if ps.current != nil && ps.current.Spec.Zone != "" {
				occupied[ps.current.Spec.Zone] = true
			} else if ps.entry.Zone != "" {
				occupied[ps.entry.Zone] = true
			}
		}
	}

	placements := make([]memberPlacement, 0, len(planes))
	for _, ps := range planes {
		if ps.unreachable {
			p := degradedPlacement(q, ps.entry)
			p.Retiring = !targetMembers[ps.entry.Member]
			placements = append(placements, p)
			continue
		}
		if ps.current != nil {
			p := placementOf(ps.entry, ps.current)
			p.Retiring = !targetMembers[ps.entry.Member]
			if !p.Retiring {
				p.Replaced = r.replacedPredecessor(ctx, q, ps.entry.Name, ps.current)
				p.StepUnresolved = stepSuccessorUnresolved(q, ps.current)
			}
			placements = append(placements, p)
			continue
		}
		p := memberPlacement{
			Quorum: q.Name, Member: ps.entry.Member, DataPlane: ps.entry.Name,
			Zone: ps.entry.Zone, Retiring: !targetMembers[ps.entry.Member],
		}
		if clusterZone && p.Zone == "" && !p.Retiring {
			zone, err := chooseZone(ps.entry.Name, ps.dp.Status.Zones, occupied)
			if err != nil {
				return nil, err
			}
			occupied[zone] = true
			p.Zone = zone
		}
		placements = append(placements, p)
	}

	// In-flight successors (#42, ND8): a same-plane replacement's successor
	// is a Member object, not a placement entry — current lists settled
	// members and target does not move. The membership engine must still
	// converge on it (learner add, catch up, promote), so every Member
	// annotated successor-of in the quorum's namespace joins the
	// placements here, derived from the objects themselves rather than a
	// new API field. Every Dataplane is scanned: a single-voter quorum's
	// cross-plane replacement creates its successor on a plane that is in
	// neither current nor target.
	placed := map[string]bool{}
	for _, p := range placements {
		placed[p.Member] = true
	}
	var all etcdclusterv1alpha1.DataplaneList
	if err := r.List(ctx, &all); err != nil {
		return nil, fmt.Errorf("listing Dataplanes: %w", err)
	}
	for i := range all.Items {
		remote, err := r.dataplaneClient(ctx, all.Items[i].Name)
		if err != nil {
			continue // an unreachable plane's scan is skipped, not fatal
		}
		var members memberv1alpha1.MemberList
		if err := remote.List(ctx, &members, client.InNamespace(r.fleetNamespace(ctx, q))); err != nil {
			continue
		}
		for j := range members.Items {
			m := &members.Items[j]
			pred := m.Annotations[successorOfAnnotation]
			if pred == "" || placed[m.Name] {
				continue
			}
			p := placementOf(etcdclusterv1alpha1.PlacementMember{Name: all.Items[i].Name, Member: m.Name}, m)
			p.SuccessorOf = pred
			placements = append(placements, p)
			placed[m.Name] = true
		}
	}
	return placements, nil
}

// degradedPlacement synthesizes the placement of a member whose data
// plane could not be resolved this pass (Defect A): what the quorum's
// recorded history knows — the remembered peer URL re-hydrated into its
// adopted address — and nothing more, marked Unreachable so the dialing
// phases skip the plane while the membership engine can still see and
// remove the member's raft entry. A member with no remembered address
// keeps an empty one: never guessed.
func degradedPlacement(q *etcdclusterv1alpha1.EtcdCluster, entry etcdclusterv1alpha1.PlacementMember) memberPlacement {
	p := memberPlacement{
		Quorum: q.Name, Member: entry.Member, DataPlane: entry.Name,
		Zone: entry.Zone, Unreachable: true,
	}
	for i := range q.Status.KnownMembers {
		km := &q.Status.KnownMembers[i]
		if km.MemberName != entry.Member {
			continue
		}
		if km.DataPlane != "" && km.DataPlane != entry.Name {
			continue
		}
		if ip, port, ok := splitPeerURL(km.PeerURL); ok {
			p.NodeIP = ip
			p.PeerNodePort = port
		}
		break
	}
	return p
}

// resolvePlaneStates builds one planeState per placement entry, tolerating
// unreachable planes an EXISTING member runs on (Defect A): they resolve
// degraded — marked unreachable, their placements synthesized later from
// the quorum's recorded history — so the pass reaches the membership
// engine instead of aborting before a dead voter can leave. A plane the
// quorum has never reached (a fresh target admission) must resolve, and a
// pass where no named plane resolves at all is still the
// DataPlaneUnreachable failure it always was: a pass with no plane to
// read must not carry on with guesses.
func (r *EtcdClusterReconciler) resolvePlaneStates(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	entries []etcdclusterv1alpha1.PlacementMember, currentPlanes map[string]bool) ([]planeState, error) {

	planes := make([]planeState, 0, len(entries))
	resolved := 0
	var failure error
	for _, e := range entries {
		var current *memberv1alpha1.Member
		err := error(nil)
		dp, remote, derr := r.dataplaneAndClient(ctx, e.Name)
		switch {
		case derr != nil:
			err = derr
		default:
			var cerr error
			current, cerr = currentMember(ctx, remote, r.fleetNamespace(ctx, q), e.Member)
			if cerr != nil {
				err = fmt.Errorf("reading Member on %s: %w", e.Name, cerr)
			}
		}
		if err == nil {
			planes = append(planes, planeState{entry: e, dp: dp, current: current, remote: remote})
			resolved++
			continue
		}
		if !currentPlanes[e.Name] {
			return nil, fmt.Errorf("resolving the data plane %s: %w", e.Name, err)
		}
		if failure == nil {
			failure = fmt.Errorf("resolving the data plane %s: %w", e.Name, err)
		}
		planes = append(planes, planeState{entry: e, unreachable: true, unreachableErr: err})
	}
	if len(entries) > 0 && resolved == 0 {
		return nil, failure
	}
	return planes, nil
}

// replacedPredecessor derives the post-flip state of a settled member's
// successor-of record (#42, ND8): the predecessor it names, while that
// predecessor's Member still exists and the replacement has therefore
// not finished; "" otherwise. A record is spent — it sets nothing — when
// its predecessor is gone (a finished replacement whose record clear was
// interrupted), or when the member carrying it is not at target
// (memberAtTarget): a roll's own successor always is, so a settled member
// that is not at target finished an EARLIER roll, and the -a/-b alternation
// makes the name it points at exist again as this roll's in-flight
// successor (observed live: update act A6). The one exception is the
// retargeted replacement's pinned flip (#15 RC): a successor settled under
// a superseded target while its predecessor still stands retires that
// predecessor first — the record stays live while the predecessor is
// placed nowhere and carries no record of its own, the shape no spent
// record has. The predecessor is read where it runs — the member's own
// plane for a same-plane replacement, its remembered plane for a
// single-voter quorum's cross-plane one. A predecessor that cannot be
// read fails closed to "in flight": the classifier must never act on a
// replacement it cannot see the end of.
func (r *EtcdClusterReconciler) replacedPredecessor(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane string, m *memberv1alpha1.Member) string {

	pred := m.Annotations[successorOfAnnotation]
	if pred == "" {
		return ""
	}
	targetConfig, err := effectiveTargetOf(q)
	if err != nil {
		return pred // an unresolvable target cannot prove the record spent: fail closed
	}
	if !memberAtTarget(m, q.Spec.Image, targetConfig) {
		if !r.retirementOwed(ctx, q, plane, pred) {
			return ""
		}
		return pred
	}
	if pp := planeOfMember(q, pred); pp != "" {
		plane = pp
	}
	remote, err := r.dataplaneClient(ctx, plane)
	switch {
	case apierrors.IsNotFound(err):
		return "" // the plane object is gone: its members left with it
	case err != nil:
		return pred
	}
	existing, err := currentMember(ctx, remote, r.fleetNamespace(ctx, q), pred)
	switch {
	case err != nil:
		return pred
	case existing == nil:
		return ""
	}
	return pred
}

// retirementOwed reports whether the predecessor a successor-of record
// names still owes its retirement under a retargeted replacement's pinned
// flip (#15 RC): the predecessor's Member exists, is placed nowhere (not
// in current) and carries no successor-of record of its own. The act-A6
// spent record names a member that exists as THIS roll's in-flight
// successor — which carries its own record — and stays spent; an
// unreadable or absent predecessor owes nothing.
func (r *EtcdClusterReconciler) retirementOwed(ctx context.Context, q *etcdclusterv1alpha1.EtcdCluster,
	plane, pred string) bool {

	if containsString(currentMemberNames(q), pred) {
		return false // still placed: this is not a post-flip shape
	}
	if pp := planeOfMember(q, pred); pp != "" {
		plane = pp
	}
	remote, err := r.dataplaneClient(ctx, plane)
	if err != nil {
		return false // unreadable: the legacy spent verdict stands
	}
	existing, err := currentMember(ctx, remote, r.fleetNamespace(ctx, q), pred)
	if err != nil || existing == nil {
		return false
	}
	_, owes := existing.Annotations[successorOfAnnotation]
	return !owes
}

// expectedMemberCount is the quorum size the health gate expects in the
// raft member list: the effective desired members (spec.members, the
// single founding member of a restore whose founder has not earned the
// applied state yet, #6, or a tuned quorum's founding set until it earns
// that state, #15), plus one per in-flight
// successor — a same-plane replacement deliberately holds the successor
// and its predecessor together until the roll retires the predecessor
// (#42, ND8), and that overlap is the mechanic working, not a membership
// failure.
func expectedMemberCount(q *etcdclusterv1alpha1.EtcdCluster, placements []memberPlacement) int {
	expected := int(effectiveDesiredMembers(q))
	for _, p := range placements {
		if p.SuccessorOf != "" {
			expected++
		}
	}
	return expected
}
