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

// Package endpointalloc picks the client port of a quorum's stable endpoint.
// The operator, never the spec, chooses every port (#36): one pure allocator
// serves the aws-nlb provider (a slot on a pool of NLBs, listener tags as the
// store) and the external provider (a port on the declared VIP host, the
// fleet's published status.endpoint as the store). It imports neither AWS nor
// Kubernetes: callers build the occupancy and apply the answer.
package endpointalloc

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

const (
	// DefaultPortRange is the --endpoint-port-range default: fifty ports, the
	// listener quota of one NLB.
	DefaultPortRange = "2379-2428"
	// DefaultMaxPool is the --aws-nlb-max-pool default.
	DefaultMaxPool = 10

	minPort = 1
	maxPort = 65535
)

// ErrExhausted means no host has a free port and the pool may not grow.
var ErrExhausted = errors.New("no free endpoint port")

// PortRange is the inclusive set of ports the operator assigns from.
type PortRange struct {
	First, Last int32
}

// ParsePortRange parses "first-last" (the --endpoint-port-range grammar).
func ParsePortRange(s string) (PortRange, error) {
	first, last, ok := strings.Cut(strings.TrimSpace(s), "-")
	if !ok {
		return PortRange{}, fmt.Errorf("port range %q must be first-last, e.g. %s", s, DefaultPortRange)
	}
	lo, err := parsePort(first)
	if err != nil {
		return PortRange{}, fmt.Errorf("port range %q: %w", s, err)
	}
	hi, err := parsePort(last)
	if err != nil {
		return PortRange{}, fmt.Errorf("port range %q: %w", s, err)
	}
	if lo > hi {
		return PortRange{}, fmt.Errorf("port range %q: first port %d is above last port %d", s, lo, hi)
	}
	return PortRange{First: lo, Last: hi}, nil
}

func parsePort(s string) (int32, error) {
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil {
		return 0, fmt.Errorf("%q is not a port number", s)
	}
	if n < minPort || n > maxPort {
		return 0, fmt.Errorf("port %d is outside %d-%d", n, minPort, maxPort)
	}
	return int32(n), nil
}

// Size is the number of ports in the range.
func (r PortRange) Size() int {
	return int(r.Last-r.First) + 1
}

// String renders the range in the flag grammar.
func (r PortRange) String() string {
	return fmt.Sprintf("%d-%d", r.First, r.Last)
}

// Host is one listening address: an aws-nlb pool member (Index >= 0) or an
// external VIP host (Index 0, Name = spec.endpoint.host).
type Host struct {
	Index int
	Name  string
	// Used maps each port in use to its owner's key. An owner key is opaque to
	// the allocator; "" marks a port held by something that is not a quorum.
	Used map[int32]string
}

// heldBy returns the lowest port h holds for owner.
func (h Host) heldBy(owner string) (int32, bool) {
	var best int32
	found := false
	for p, o := range h.Used {
		if o == owner && (!found || p < best) {
			best, found = p, true
		}
	}
	return best, found
}

// free returns the lowest port of r that h does not use.
func (h Host) free(r PortRange) (int32, bool) {
	for p := r.First; p <= r.Last; p++ {
		if _, used := h.Used[p]; !used {
			return p, true
		}
	}
	return 0, false
}

// Pick returns the slot for owner: the slot it already holds on any host;
// else the lowest-index host with a free port and its lowest free port; else,
// when grow is true and len(hosts) < maxHosts, the lowest missing index with
// r.First (create=true). Otherwise ErrExhausted.
//
// Lowest-slot-first is what makes a freed port the next one handed out, and
// the held-slot rule is what makes an assignment sticky: a quorum's consumer
// URL never moves because a lower slot opened up.
func Pick(hosts []Host, r PortRange, owner string, grow bool, maxHosts int) (index int, port int32, create bool, err error) {
	byIndex := make(map[int]Host, len(hosts))
	indexes := make([]int, 0, len(hosts))
	for _, h := range hosts {
		byIndex[h.Index] = h
		indexes = append(indexes, h.Index)
	}
	slices.Sort(indexes)

	if owner != "" {
		// A held port outside the range (the range was narrowed after the
		// assignment) is still held: never move a running quorum.
		for _, i := range indexes {
			if p, ok := byIndex[i].heldBy(owner); ok {
				return i, p, false, nil
			}
		}
	}
	for _, i := range indexes {
		if p, ok := byIndex[i].free(r); ok {
			return i, p, false, nil
		}
	}
	if grow && len(hosts) < maxHosts {
		next := 0
		for _, i := range indexes {
			if i != next {
				break
			}
			next++
		}
		return next, r.First, true, nil
	}
	return 0, 0, false, ErrExhausted
}
