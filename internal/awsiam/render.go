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

// Package awsiam renders and evaluates the IAM templates under
// config/aws/iam/ (#45, R3). The templates are the versioned artifacts
// for the control operator's IRSA role and the data-plane administration
// role it assumes; the fleet superproject renders them for deployments
// (scripts/aws/iam-render.sh). This package mirrors that contract in Go so
// tests can run offline: it substitutes the closed placeholder set,
// expands the DATAPLANE_CLUSTER_ARNS JSON-list slot into an array, and
// evaluates Allow statements with IAM matching semantics (action names
// case-insensitive, resource ARNs case-sensitive, * and ? wildcards).
package awsiam

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
)

// Placeholders is the closed set every ${VAR} in a template must come
// from; iam-render.sh substitutes exactly these and nothing else.
var Placeholders = map[string]bool{
	"AWS_REGION":                      true,
	"ACCOUNT_ID":                      true,
	"RESOURCE_PREFIX":                 true,
	"NLB_NAME":                        true,
	"OIDC_PROVIDER_ARN":               true,
	"OIDC_ISSUER":                     true,
	"CONTROL_SERVICE_ACCOUNT_SUBJECT": true,
	"CONTROL_ROLE_ARN":                true,
	"DATAPLANE_ADMIN_ROLE_ARN":        true,
	"DATAPLANE_CLUSTER_ARNS":          true,
	"BACKUP_BUCKET_ARN":               true,
	"BACKUP_KMS_KEY_ARN":              true,
}

// clusterARNsSlot is the JSON-list placeholder as it appears in a
// template: a string value whose entire content is the placeholder, which
// the renderer expands into an array.
const clusterARNsSlot = `"${DATAPLANE_CLUSTER_ARNS}"`

// placeholderRe finds every ${VAR} reference in a template.
var placeholderRe = regexp.MustCompile(`\$\{([A-Za-z0-9_]+)\}`)

// Render reads one template, substitutes the ${VAR} placeholders from
// vars and unmarshals the result. vars["DATAPLANE_CLUSTER_ARNS"] must be
// a JSON array of strings and replaces the bare string slot
// "${DATAPLANE_CLUSTER_ARNS}" (iam-render.sh's jq pass). A placeholder
// outside the closed set, or one with no value, is an error: either would
// silently deploy a document that does not say what it appears to.
func Render(path string, vars map[string]string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading IAM template: %w", err)
	}
	doc := string(raw)

	for _, m := range placeholderRe.FindAllStringSubmatch(doc, -1) {
		if !Placeholders[m[1]] {
			return nil, fmt.Errorf("%s: placeholder ${%s} is outside the closed set", path, m[1])
		}
	}
	if list, ok := vars["DATAPLANE_CLUSTER_ARNS"]; ok {
		var arns []string
		if err := json.Unmarshal([]byte(list), &arns); err != nil {
			return nil, fmt.Errorf("%s: DATAPLANE_CLUSTER_ARNS must be a JSON array of ARNs: %w", path, err)
		}
		doc = strings.ReplaceAll(doc, clusterARNsSlot, list)
	}
	// One substitution pass, so a value that itself contains ${...} is
	// never re-expanded (envsubst behaves the same way).
	doc = placeholderRe.ReplaceAllStringFunc(doc, func(ref string) string {
		if value, ok := vars[strings.Trim(ref, "${}")]; ok {
			return value
		}
		return ref
	})
	if leftover := placeholderRe.FindAllString(doc, -1); len(leftover) > 0 {
		return nil, fmt.Errorf("%s: no value for placeholder(s) %s", path, strings.Join(leftover, ", "))
	}

	var out map[string]any
	if err := json.Unmarshal([]byte(doc), &out); err != nil {
		return nil, fmt.Errorf("%s: rendered document is not valid JSON: %w", path, err)
	}
	return out, nil
}

// Equivalent reports whether two rendered documents are JSON-equivalent —
// the comparison jq -S makes: keys sorted, number formats and whitespace
// ignored, values compared structurally.
func Equivalent(a, b map[string]any) bool {
	ab, err := json.Marshal(a)
	if err != nil {
		return false
	}
	bb, err := json.Marshal(b)
	if err != nil {
		return false
	}
	return bytes.Equal(ab, bb)
}
