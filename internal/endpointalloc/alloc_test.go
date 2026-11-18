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

package endpointalloc

import (
	"errors"
	"testing"
)

// full returns a host whose every port in r is held by a distinct owner.
func full(index int, r PortRange) Host {
	h := Host{Index: index, Used: map[int32]string{}}
	for p := r.First; p <= r.Last; p++ {
		h.Used[p] = "owner"
	}
	return h
}

func TestParsePortRange(t *testing.T) {
	cases := []struct {
		in      string
		want    PortRange
		wantErr bool
	}{
		{in: "2379-2428", want: PortRange{First: 2379, Last: 2428}},
		{in: " 22379-22428 ", want: PortRange{First: 22379, Last: 22428}},
		{in: "2379-2379", want: PortRange{First: 2379, Last: 2379}},
		{in: "1-65535", want: PortRange{First: 1, Last: 65535}},
		{in: "2428-2379", wantErr: true},
		{in: "0-10", wantErr: true},
		{in: "1-65536", wantErr: true},
		{in: "2379", wantErr: true},
		{in: "a-b", wantErr: true},
		{in: "", wantErr: true},
		{in: "2379-", wantErr: true},
		{in: "-5-10", wantErr: true},
	}
	for _, c := range cases {
		got, err := ParsePortRange(c.in)
		if (err != nil) != c.wantErr {
			t.Errorf("ParsePortRange(%q) error = %v, wantErr %v", c.in, err, c.wantErr)
			continue
		}
		if err == nil && got != c.want {
			t.Errorf("ParsePortRange(%q) = %+v, want %+v", c.in, got, c.want)
		}
	}
}

func TestPortRangeSize(t *testing.T) {
	if got := (PortRange{First: 2379, Last: 2428}).Size(); got != 50 {
		t.Errorf("Size() = %d, want 50", got)
	}
	if got := (PortRange{First: 2379, Last: 2379}).Size(); got != 1 {
		t.Errorf("Size() = %d, want 1", got)
	}
}

func TestPick(t *testing.T) {
	r := PortRange{First: 2379, Last: 2381} // range size 3
	cases := []struct {
		name       string
		hosts      []Host
		owner      string
		grow       bool
		maxHosts   int
		wantIndex  int
		wantPort   int32
		wantCreate bool
		wantErr    error
	}{
		{
			name: "no host yet: create #0 at the first port", grow: true, maxHosts: 10,
			wantIndex: 0, wantPort: 2379, wantCreate: true,
		},
		{
			name: "free port on #0: lowest free port", grow: true, maxHosts: 10,
			hosts:     []Host{{Index: 0, Used: map[int32]string{2379: "a"}}},
			wantIndex: 0, wantPort: 2380,
		},
		{
			name: "#0 full: create #1", grow: true, maxHosts: 10,
			hosts:     []Host{full(0, r)},
			wantIndex: 1, wantPort: 2379, wantCreate: true,
		},
		{
			name: "two full: create #2", grow: true, maxHosts: 10,
			hosts:     []Host{full(0, r), full(1, r)},
			wantIndex: 2, wantPort: 2379, wantCreate: true,
		},
		{
			name: "port freed on #0 while #1 has room: reuse the freed port on #0", grow: true, maxHosts: 10,
			hosts: []Host{
				{Index: 0, Used: map[int32]string{2379: "a", 2381: "c"}},
				{Index: 1, Used: map[int32]string{2379: "d"}},
			},
			wantIndex: 0, wantPort: 2380,
		},
		{
			name: "held slot: the owner gets its own slot back", owner: "me", grow: true, maxHosts: 10,
			hosts: []Host{
				{Index: 0, Used: map[int32]string{2379: "a", 2380: "b", 2381: "c"}},
				{Index: 1, Used: map[int32]string{2379: "d", 2380: "me"}},
			},
			wantIndex: 1, wantPort: 2380,
		},
		{
			name: "held slot beats a lower free port on an earlier host", owner: "me", grow: true, maxHosts: 10,
			hosts: []Host{
				{Index: 0, Used: map[int32]string{2379: "a"}},
				{Index: 1, Used: map[int32]string{2381: "me"}},
			},
			wantIndex: 1, wantPort: 2381,
		},
		{
			name: "only #1 exists and is full: create #0", grow: true, maxHosts: 10,
			hosts:     []Host{full(1, r)},
			wantIndex: 0, wantPort: 2379, wantCreate: true,
		},
		{
			name: "only #1 exists with room: fill it rather than create #0", grow: true, maxHosts: 10,
			hosts:     []Host{{Index: 1, Used: map[int32]string{2379: "a"}}},
			wantIndex: 1, wantPort: 2380,
		},
		{
			name: "gap below the highest index is filled first", grow: true, maxHosts: 10,
			hosts:     []Host{full(0, r), full(2, r)},
			wantIndex: 1, wantPort: 2379, wantCreate: true,
		},
		{
			name: "external, one host, full: exhausted", grow: false, maxHosts: 1,
			hosts:   []Host{full(0, r)},
			wantErr: ErrExhausted,
		},
		{
			name: "external, one host: lowest free port", grow: false, maxHosts: 1,
			hosts:     []Host{{Index: 0, Used: map[int32]string{2379: "a", 2381: "c"}}},
			wantIndex: 0, wantPort: 2380,
		},
		{
			name: "external, no host listed: exhausted, never created", grow: false, maxHosts: 1,
			wantErr: ErrExhausted,
		},
		{
			name: "maxHosts reached: exhausted", grow: true, maxHosts: 2,
			hosts:   []Host{full(0, r), full(1, r)},
			wantErr: ErrExhausted,
		},
		{
			name: "maxHosts reached by a gap-leaving pool: exhausted", grow: true, maxHosts: 2,
			hosts:   []Host{full(0, r), full(3, r)},
			wantErr: ErrExhausted,
		},
		{
			name: "a port outside the range does not count as used", grow: true, maxHosts: 10,
			hosts:     []Host{{Index: 0, Used: map[int32]string{9999: "x"}}},
			wantIndex: 0, wantPort: 2379,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			idx, port, create, err := Pick(c.hosts, r, c.owner, c.grow, c.maxHosts)
			if !errors.Is(err, c.wantErr) {
				t.Fatalf("err = %v, want %v", err, c.wantErr)
			}
			if err != nil {
				return
			}
			if idx != c.wantIndex || port != c.wantPort || create != c.wantCreate {
				t.Errorf("Pick = (%d, %d, %v), want (%d, %d, %v)", idx, port, create, c.wantIndex, c.wantPort, c.wantCreate)
			}
		})
	}
}

func TestPickNeverReturnsAUsedPort(t *testing.T) {
	r := PortRange{First: 100, Last: 104}
	hosts := []Host{{Index: 0, Used: map[int32]string{}}}
	seen := map[[2]int32]bool{}
	for i := range 12 {
		owner := string(rune('a' + i))
		idx, port, create, err := Pick(hosts, r, owner, true, 5)
		if err != nil {
			t.Fatalf("pick %d: %v", i, err)
		}
		key := [2]int32{int32(idx), port}
		if seen[key] {
			t.Fatalf("pick %d returned the used slot %v", i, key)
		}
		seen[key] = true
		if create {
			hosts = append(hosts, Host{Index: idx, Used: map[int32]string{}})
		}
		for j := range hosts {
			if hosts[j].Index == idx {
				hosts[j].Used[port] = owner
			}
		}
	}
	if len(hosts) != 3 {
		t.Errorf("12 owners on a 5-port range need 3 hosts, got %d", len(hosts))
	}
}
