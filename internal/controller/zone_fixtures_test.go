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

// Zone fixtures shared by the hydration and placement specs (#8): the
// us-east-2 zones as a data plane reports them (name = the
// topology.kubernetes.io/zone label value, id = the physical zone).
const (
	testAWSRegion = "us-east-2"
	zoneDP        = "zone-dp1"

	zoneAName = "us-east-2a"
	zoneBName = "us-east-2b"
	zoneCName = "us-east-2c"
	zoneAID   = "use2-az1"
	zoneBID   = "use2-az2"
	zoneCID   = "use2-az3"

	subnetA1 = "subnet-zone-a1"
	subnetA2 = "subnet-zone-a2"
	subnetB  = "subnet-zone-b"
	subnetC  = "subnet-zone-c"
)
