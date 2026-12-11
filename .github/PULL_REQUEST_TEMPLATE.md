## Summary

<!-- What changes and why, in a few sentences. Understand every line you submit (CONTRIBUTING.md). -->

## Work item

Part of openshift/etcd-multicluster-operator#<number>

<!-- Not "Closes": the superproject pull request closes the work item. -->

## Sibling and merge order

- [ ] No `member-operator` API change in this pull request
- [ ] `member-operator` prerequisite pull request: <link>, **merged**
- [ ] `go mod vendor` re-run against the merged sibling; `vendor/` committed
- [ ] The superproject pull request bumping submodule pointers to merged `main` SHAs follows this one

## API / RBAC / IAM checklist

- [ ] Types or markers changed: `make manifests generate` run, outputs committed, none hand-edited
- [ ] API change follows ADR-0020 and `../docs/api-review-checklist.md`
- [ ] RBAC markers updated for every new resource or verb the controller uses
- [ ] New AWS API call: `config/aws/iam/*.tpl` and `testdata/` updated in this pull request
- [ ] IAM templates stay site-neutral (placeholders only; no account IDs, regions or zone IDs)
- [ ] Spec carries decisions only; operator choices land in status or durable annotations

## Tier-1 gates

<!-- Paste the tail of each run, not just a tick. -->

- [ ] `make test`:
  ```
  ```
- [ ] `make lint`:
  ```
  ```
- [ ] `make api-lint` (zero findings):
  ```
  ```

Higher-tier verification (see `../TESTING.md`): <tier and result, or "not run">

## Housekeeping

- [ ] No task-marker comments or planning notes added; follow-ups are work items
- [ ] No AI attribution trailers in commits
