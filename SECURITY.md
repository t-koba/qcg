# Security Policy

## Reporting a vulnerability

Report vulnerabilities privately through the repository's GitHub Security
Advisories page. Do not open a public issue for an unpatched vulnerability.
Include affected versions, reproduction steps, impact, and any suggested
mitigation. Maintainers will acknowledge the report, coordinate a fix and
release, and credit the reporter when requested.

## Supported version

qcg has no public release yet. Security fixes apply to the current development
source; no released version is supported.

## Release bundle verification

The matching `SHA256SUMS-<os>-<arch>` file checks archive integrity, not who
published it. To verify signed provenance before extraction, use the GitHub
CLI (`gh`) with online access and substitute your archive filename:

```bash
gh attestation verify qcg-linux-x86_64.tar.gz --repo t-koba/qcg --signer-workflow t-koba/qcg/.github/workflows/release.yml
```

This verifies that qcg's release workflow attested to the archive. It does not
assert that the code is safe or that the build is reproducible.

## Scope reminders

qcg executes generator contracts selected from an installed catalog or passed
explicitly as a local path. Approved commands, containers, network access,
secrets, and side effects remain security-sensitive. Review package provenance
and the permission summary before installation or execution, and do not use
`--yes` for an unreviewed package. Generator-package URL installs still
require out-of-band checksum or signature verification.
