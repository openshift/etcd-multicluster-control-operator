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

package awsiam

import (
	"regexp"
	"strings"
)

// GrantsAction reports whether an Allow statement of doc lists an action
// pattern matching action. Action names compare case-insensitively with *
// and ? wildcards, the way IAM matches them.
func GrantsAction(doc map[string]any, action string) bool {
	for _, stmt := range allowStatements(doc) {
		if matchesAny(valueList(stmt, "Action"), action, true) {
			return true
		}
	}
	return false
}

// Allows reports whether an Allow statement of doc grants action on
// resource: the statement's action pattern matches (case-insensitive) and
// one of the same statement's Resource patterns matches resource. Resource
// ARNs compare case-sensitively, the way IAM matches them.
func Allows(doc map[string]any, action, resource string) bool {
	for _, stmt := range allowStatements(doc) {
		if !matchesAny(valueList(stmt, "Action"), action, true) {
			continue
		}
		if matchesAny(valueList(stmt, "Resource"), resource, false) {
			return true
		}
	}
	return false
}

// allowStatements returns the doc's statements with Effect Allow.
func allowStatements(doc map[string]any) []map[string]any {
	raw, _ := doc["Statement"].([]any)
	var out []map[string]any
	for _, s := range raw {
		if stmt, ok := s.(map[string]any); ok && stmt["Effect"] == "Allow" {
			out = append(out, stmt)
		}
	}
	return out
}

// valueList reads stmt[key] as a list of strings: a JSON string is one
// entry, a JSON array of strings stays a list, anything else is absent.
func valueList(stmt map[string]any, key string) []string {
	switch v := stmt[key].(type) {
	case string:
		return []string{v}
	case []any:
		var out []string
		for _, e := range v {
			if s, ok := e.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// matchesAny reports whether any pattern matches s.
func matchesAny(patterns []string, s string, foldCase bool) bool {
	for _, p := range patterns {
		if wildcardMatch(p, s, foldCase) {
			return true
		}
	}
	return false
}

// wildcardMatch reports whether pattern matches s the way IAM matches
// action names and resource ARNs: * spans any run of characters, ? exactly
// one, everything else is literal, and the whole string must match.
func wildcardMatch(pattern, s string, foldCase bool) bool {
	var re strings.Builder
	if foldCase {
		re.WriteString(`(?i)`)
	}
	re.WriteString(`\A`)
	for _, c := range pattern {
		switch c {
		case '*':
			re.WriteString(".*")
		case '?':
			re.WriteString(".")
		default:
			re.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	re.WriteString(`\z`)
	match, err := regexp.Compile(re.String())
	if err != nil {
		return false
	}
	return match.MatchString(s)
}
