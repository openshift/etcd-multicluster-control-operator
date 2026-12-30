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

package v1alpha1

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The #15 recovery hold's client-side wire shape: status.maintenance.recovery
// is a value field tagged omitzero, the way action is. An unrecorded hold is
// the zero value, omitted on the wire and not Held; a recorded hold is a
// complete record that round-trips unchanged; a partial record is never
// silently dropped by the encoding — it is serialized, so the API server
// sees and refuses it (the envtest "maintenance recovery hold admission"
// proves the refusal) — and in memory it is Held but never Complete. The
// cluster identity is optional, so a record written before it was still
// reads as a complete hold and is never given one by a round trip. What the
// server admits is not decided here: these tests cover the Go encoding only.

func maintenanceTimes() (metav1.Time, metav1.Time) {
	at := metav1.NewTime(time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC))
	return at, metav1.NewTime(at.Add(5 * time.Minute))
}

func completeRecovery(clusterID string) MaintenanceRecovery {
	at, deadline := maintenanceTimes()
	return MaintenanceRecovery{
		MemberID: "1", Name: "q-dp1", Endpoint: "https://10.0.0.1:2379",
		StartedAt: &at, Deadline: &deadline, ClusterID: clusterID,
	}
}

func TestMaintenanceRecoveryUnrecordedIsOmitted(t *testing.T) {
	at, _ := maintenanceTimes()
	for name, in := range map[string]MaintenanceStatus{
		"empty":       {},
		"cooling off": {CooldownUntil: &at},
	} {
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("%s: marshal: %v", name, err)
		}
		if strings.Contains(string(b), `"recovery"`) {
			t.Errorf("%s: an unrecorded hold must be omitted, got %s", name, b)
		}
		var out MaintenanceStatus
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("%s: unmarshal: %v", name, err)
		}
		if out.Recovery.Held() {
			t.Errorf("%s: an unrecorded hold must read back unheld, got %+v", name, out.Recovery)
		}
	}
}

func TestMaintenanceRecoveryCompleteRoundTrips(t *testing.T) {
	_, deadline := maintenanceTimes()
	in := MaintenanceStatus{CooldownUntil: &deadline, Recovery: completeRecovery("51a15c0ffee0001")}
	if !in.Recovery.Held() || !in.Recovery.Complete() {
		t.Fatalf("precondition: a complete record is held and complete: %+v", in.Recovery)
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(b), `"recovery":{`) || !strings.Contains(string(b), `"clusterID":"51a15c0ffee0001"`) {
		t.Fatalf("a recorded hold must be serialized with its cluster identity, got %s", b)
	}
	var out MaintenanceStatus
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !out.Recovery.Held() || !out.Recovery.Complete() || !equality.Semantic.DeepEqual(in, out) {
		t.Errorf("the recovery hold must round-trip unchanged:\n in: %+v\nout: %+v", in.Recovery, out.Recovery)
	}
}

func TestMaintenanceRecoveryPartialIsHeldSerializedAndNeverComplete(t *testing.T) {
	at, _ := maintenanceTimes()
	without := func(drop func(*MaintenanceRecovery)) MaintenanceRecovery {
		r := completeRecovery("")
		drop(&r)
		return r
	}
	cases := []struct {
		name    string
		partial MaintenanceRecovery
	}{
		{"only a member ID", MaintenanceRecovery{MemberID: "1"}},
		{"only a cluster identity", MaintenanceRecovery{ClusterID: "51a15c0ffee0001"}},
		{"only a dispatch instant", MaintenanceRecovery{StartedAt: &at}},
		{"all but the member ID", without(func(r *MaintenanceRecovery) { r.MemberID = "" })},
		{"all but the member name", without(func(r *MaintenanceRecovery) { r.Name = "" })},
		{"all but the endpoint", without(func(r *MaintenanceRecovery) { r.Endpoint = "" })},
		{"all but the dispatch instant", without(func(r *MaintenanceRecovery) { r.StartedAt = nil })},
		{"all but the deadline", without(func(r *MaintenanceRecovery) { r.Deadline = nil })},
	}
	for _, c := range cases {
		if !c.partial.Held() {
			t.Errorf("%s: a partial record must fail closed — held, never read as no hold", c.name)
		}
		if c.partial.Complete() {
			t.Errorf("%s: a partial record must never be complete", c.name)
		}
		b, err := json.Marshal(MaintenanceStatus{Recovery: c.partial})
		if err != nil {
			t.Fatalf("%s: marshal: %v", c.name, err)
		}
		if !strings.Contains(string(b), `"recovery":{`) {
			t.Errorf("%s: a partial record must reach the server to be refused, never be dropped by the client, got %s", c.name, b)
		}
	}
}

func TestMaintenanceRecordsWithoutClusterIdentityStillRead(t *testing.T) {
	// A hold and an in-flight claim exactly as an operator without the
	// cluster identity wrote them.
	legacy := `{"action":{"memberID":"2","name":"q-dp2","endpoint":"https://10.0.0.2:2379",` +
		`"startedAt":"2026-12-27T12:00:00Z","deadline":"2026-12-27T12:05:00Z"},` +
		`"recovery":{"memberID":"1","name":"q-dp1","endpoint":"https://10.0.0.1:2379",` +
		`"startedAt":"2026-12-27T11:50:00Z","deadline":"2026-12-27T11:55:00Z"}}`
	var out MaintenanceStatus
	if err := json.Unmarshal([]byte(legacy), &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !out.Recovery.Held() || !out.Recovery.Complete() || out.Recovery.MemberID != "1" || out.Recovery.ClusterID != "" {
		t.Errorf("the older hold must read as a complete hold with no cluster identity, got %+v", out.Recovery)
	}
	if !out.Action.Configured() || out.Action.ClusterID != "" {
		t.Errorf("the older claim must read with no cluster identity, got %+v", out.Action)
	}
	b, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(b), `"clusterID"`) {
		t.Errorf("the round trip must not give an older record a cluster identity, got %s", b)
	}
}
