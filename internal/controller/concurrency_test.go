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

import "testing"

// TestConcurrencyOptions pins how --max-concurrent-reconciles reaches the
// controller: the worker count is passed through, and an unset value keeps
// controller-runtime's own default of one worker.
func TestConcurrencyOptions(t *testing.T) {
	if got := (&EtcdClusterReconciler{}).controllerOptions().MaxConcurrentReconciles; got != 0 {
		t.Errorf("unset MaxConcurrentReconciles = %d, want 0 (controller-runtime defaults it to 1)", got)
	}
	r := &EtcdClusterReconciler{MaxConcurrentReconciles: DefaultMaxConcurrentReconciles}
	if got := r.controllerOptions().MaxConcurrentReconciles; got != 8 {
		t.Errorf("MaxConcurrentReconciles = %d, want 8", got)
	}
}
