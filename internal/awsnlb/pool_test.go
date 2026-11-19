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
	"slices"
	"testing"

	"gitlab.cee.redhat.com/scuppett/etcd-multicluster-control-operator/internal/endpointalloc"
)

func TestPoolName(t *testing.T) {
	if got := PoolName("eqo-vip", 0); got != testPoolMember0 {
		t.Errorf("PoolName(eqo-vip, 0) = %q", got)
	}
	if got := PoolName("eqo-vip", 49); got != "eqo-vip-49" {
		t.Errorf("PoolName(eqo-vip, 49) = %q", got)
	}
	// 29 characters of base plus "-49" is the 32-character NLB name limit.
	base := "abcdefghijklmnopqrstuvwxyzabc"
	if len(base) != MaxPoolBaseLength || len(PoolName(base, MaxPoolSize-1)) != 32 {
		t.Errorf("a %d-character base must yield 32-character names, got %q", MaxPoolBaseLength, PoolName(base, MaxPoolSize-1))
	}
}

func TestPoolIndex(t *testing.T) {
	cases := []struct {
		name   string
		want   int
		wantOK bool
	}{
		{testPoolMember0, 0, true},
		{"eqo-vip-12", 12, true},
		{"eqo-vip-49", 49, true},
		{"eqo-vip-50", 0, false},  // beyond the pool
		{"eqo-vip-007", 0, false}, // not the canonical spelling
		{"eqo-vip-", 0, false},
		{"eqo-vip", 0, false},
		{"eqo-vip-a", 0, false},
		{"eqo-vip-1-2", 0, false},
		{"other-vip-1", 0, false},
		{"eqo-vip-3x", 0, false},
	}
	for _, c := range cases {
		got, ok := poolIndex("eqo-vip", c.name)
		if ok != c.wantOK || (ok && got != c.want) {
			t.Errorf("poolIndex(%q) = (%d, %v), want (%d, %v)", c.name, got, ok, c.want, c.wantOK)
		}
	}
}

func testPool() Pool {
	return Pool{LBs: []PoolLB{
		{Index: 0, Name: testPoolMember0, ARN: "lb0", DNSName: "dns0", Listeners: []PoolListener{
			{ARN: "l-a", Port: 2379, Quorum: "a", TargetGroupARN: "tg-a"},
			{ARN: "l-b", Port: 2381, Quorum: "b", TargetGroupARN: "tg-b"},
		}},
		{Index: 2, Name: "eqo-vip-2", ARN: "lb2", DNSName: "dns2", Listeners: []PoolListener{
			{ARN: "l-c", Port: 2379, Quorum: "c", TargetGroupARN: "tg-c"},
			{ARN: "l-x", Port: 2380}, // a listener this operator did not tag
		}},
	}}
}

func TestPoolHosts(t *testing.T) {
	pool := testPool()
	hosts := pool.Hosts()
	if len(hosts) != 2 || hosts[0].Index != 0 || hosts[1].Index != 2 {
		t.Fatalf("Hosts() = %+v, want hosts #0 and #2", hosts)
	}
	if hosts[0].Name != testPoolMember0 || hosts[0].Used[2379] != "a" || hosts[0].Used[2381] != "b" {
		t.Errorf("host #0 = %+v", hosts[0])
	}
	if owner, held := hosts[1].Used[2380]; !held || owner != "" {
		t.Errorf("an untagged listener must hold its port with the empty owner, got %q (held %v)", owner, held)
	}

	idx, port, create, err := endpointalloc.Pick(hosts, endpointalloc.PortRange{First: 2379, Last: 2381}, "b", true, 10)
	if err != nil || idx != 0 || port != 2381 || create {
		t.Errorf("Pick for the holder of #0:2381 = (%d, %d, %v, %v)", idx, port, create, err)
	}
}

func TestPoolMutation(t *testing.T) {
	p := testPool()

	if lb := p.LB(2); lb == nil || lb.ARN != "lb2" {
		t.Fatalf("LB(2) = %+v", lb)
	}
	if p.LB(1) != nil {
		t.Fatal("LB(1) must be absent")
	}

	p.AddListener(0, PoolListener{ARN: "l-d", Port: 2380, Quorum: "d", TargetGroupARN: "tg-d"})
	if got := len(p.LB(0).Listeners); got != 3 {
		t.Fatalf("AddListener left %d listeners on #0, want 3", got)
	}

	p.AddLB(PoolLB{Index: 1, Name: "eqo-vip-1", ARN: "lb1", DNSName: "dns1"})
	if got := []int{p.LBs[0].Index, p.LBs[1].Index, p.LBs[2].Index}; !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("AddLB must keep the pool sorted by index, got %v", got)
	}

	if got := p.ListenersOf("a"); len(got) != 1 || got[0].ARN != "l-a" {
		t.Fatalf("ListenersOf(a) = %+v", got)
	}
	p.RemoveListener("l-a")
	if got := p.ListenersOf("a"); len(got) != 0 {
		t.Fatalf("RemoveListener left %+v", got)
	}

	p.RemoveLB(1)
	if p.LB(1) != nil || len(p.LBs) != 2 {
		t.Fatalf("RemoveLB(1) left %+v", p.LBs)
	}
}
