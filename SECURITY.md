# Security policy

## Reporting a vulnerability

Report security bugs by email to [security@d8a.tech](mailto:security@d8a.tech). Please do not open a public issue or pull request for them.

Include what you can of the following:

- the d8a version, or the image tag or digest
- the relevant configuration, without secrets
- the steps to reproduce the problem and what an attacker gains from it

## Supported versions

Security fixes go into the newest release. Older versions do not get separate patches.

## Patch management

This part covers the software in this repository, the container image `ghcr.io/d8a-tech/d8a`, its base image and third-party dependencies.

### Sources

- Reports sent to the address above.
- GitHub security advisories and Dependabot alerts.
- A scan of the container image after every release and every night.

### Deadlines

Counted from the moment a fix is available and we know about the vulnerability.

| Severity | Deadline |
|---|---|
| Actively exploited (e.g. listed in CISA KEV), any severity | 72 hours |
| Critical (CVSS 9.0 and higher) | 7 days |
| High (CVSS 7.0 to 8.9) | 30 days |
| Medium (CVSS 4.0 to 6.9) | 90 days |
| Low | Next regular release |

Severity may be lowered when d8a does not reach the vulnerable code. The reasoning is recorded with the finding.

### Process

1. Every finding above low severity is recorded with its severity and due date.
2. The fix goes through a pull request, review and CI tests.
3. The fix ships in a new release, with a new container image.

If a deadline cannot be met, the reason and a compensating measure are recorded with the finding, and reviewed every 30 days until the fix is released.

This policy is reviewed at least once a year.
