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

package awsnlb

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/endpointalloc"
)

const (
	// MaxPoolSize bounds the pool: member names are <base>-0 .. <base>-49.
	MaxPoolSize = 50
	// MaxPoolBaseLength is the longest pool base: "<base>-49" must fit the
	// 32-character NLB name limit.
	MaxPoolBaseLength = 29
)

// PoolName is the name of pool member i: <base>-<i> (eqo-vip-0, eqo-vip-1, ...).
func PoolName(base string, i int) string {
	return fmt.Sprintf("%s-%d", base, i)
}

// poolIndex returns the pool index encoded in name, only when name is exactly
// PoolName(base, i) for some i in [0, MaxPoolSize): a lookalike (leading zeros,
// an index past the pool) is not a pool member.
func poolIndex(base, name string) (int, bool) {
	suffix, ok := strings.CutPrefix(name, base+"-")
	if !ok {
		return 0, false
	}
	i, err := strconv.Atoi(suffix)
	if err != nil || i < 0 || i >= MaxPoolSize || PoolName(base, i) != name {
		return 0, false
	}
	return i, true
}

// PoolListener is one listener on a pool NLB as the tags describe it: the
// listener tags are the assignment store (#36).
type PoolListener struct {
	ARN  string
	Port int32
	// Quorum is the etcdcluster tag; empty for a listener the operator did not
	// tag, which still occupies its port.
	Quorum string
	// TargetGroupARN is the group the listener's default action forwards to.
	TargetGroupARN string
}

// PoolLB is one pool member NLB and its listeners.
type PoolLB struct {
	Index     int
	Name      string
	ARN       string
	DNSName   string
	Listeners []PoolListener
}

// Pool is a snapshot of the fleet's NLB pool, LBs sorted by index.
type Pool struct {
	LBs []PoolLB
}

// LB returns the pool member with the given index, or nil.
func (p *Pool) LB(index int) *PoolLB {
	for i := range p.LBs {
		if p.LBs[i].Index == index {
			return &p.LBs[i]
		}
	}
	return nil
}

// ListenersOf returns the listeners tagged for quorum, in pool order.
func (p *Pool) ListenersOf(quorum string) []PoolListener {
	var out []PoolListener
	for _, lb := range p.LBs {
		for _, l := range lb.Listeners {
			if l.Quorum == quorum {
				out = append(out, l)
			}
		}
	}
	return out
}

// AddLB inserts a member, keeping the pool sorted by index.
func (p *Pool) AddLB(lb PoolLB) {
	p.LBs = append(p.LBs, lb)
	slices.SortFunc(p.LBs, func(a, b PoolLB) int { return a.Index - b.Index })
}

// RemoveLB drops the member with the given index.
func (p *Pool) RemoveLB(index int) {
	p.LBs = slices.DeleteFunc(p.LBs, func(lb PoolLB) bool { return lb.Index == index })
}

// AddListener records a listener on the member with the given index.
func (p *Pool) AddListener(index int, l PoolListener) {
	if lb := p.LB(index); lb != nil {
		lb.Listeners = append(lb.Listeners, l)
	}
}

// RemoveListener drops the listener with the given ARN from every member.
func (p *Pool) RemoveListener(arn string) {
	for i := range p.LBs {
		p.LBs[i].Listeners = slices.DeleteFunc(p.LBs[i].Listeners, func(l PoolListener) bool { return l.ARN == arn })
	}
}

// Hosts converts the snapshot to the allocator's occupancy: one host per
// member, each port owned by its listener's quorum tag.
func (p *Pool) Hosts() []endpointalloc.Host {
	hosts := make([]endpointalloc.Host, 0, len(p.LBs))
	for _, lb := range p.LBs {
		used := make(map[int32]string, len(lb.Listeners))
		for _, l := range lb.Listeners {
			used[l.Port] = l.Quorum
		}
		hosts = append(hosts, endpointalloc.Host{Index: lb.Index, Name: lb.Name, Used: used})
	}
	return hosts
}
