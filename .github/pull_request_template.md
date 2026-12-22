## What and why

<!-- What this changes, and the problem it solves. Link the issue, if there is one. -->

## Checklist

- [ ] `scripts/ci.sh ci` passes locally (or the parts this touches: see CONTRIBUTING.md, "Development")
- [ ] Tests for the change (a fix comes with a test that failed before it)
- [ ] A line in `Unreleased` in CHANGELOG.md for a change people will notice; under "Changed: check these when upgrading" if apps or deployments must do something
- [ ] The docs say what changed: the guide page, and docs/CONTRACT.md or docs/PROTOCOL.md for API or wire changes
- [ ] A change to the data format that earlier versions can't read is called out (docs/operations/upgrading.md, "One-way versions")
