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
	"testing"
)

func TestCacheOptions(t *testing.T) {
	if got := cacheOptions(""); len(got.DefaultNamespaces) != 0 {
		t.Fatalf("empty watch namespace must leave the cache cluster-wide, got %v", got.DefaultNamespaces)
	}
	got := cacheOptions("hub2")
	if len(got.DefaultNamespaces) != 1 {
		t.Fatalf("expected exactly one scoped namespace, got %v", got.DefaultNamespaces)
	}
	if _, ok := got.DefaultNamespaces["hub2"]; !ok {
		t.Fatalf("expected the cache scoped to hub2, got %v", got.DefaultNamespaces)
	}
}
