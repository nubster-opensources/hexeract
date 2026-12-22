# Security policy

## Supported versions

Hexeract follows the [semver policy](docs/SEMVER_POLICY.md). During the 0.x phase, only the latest minor release receives security fixes. The current supported release line is **0.7.x** (MSRV: Rust 1.94).

| Version | Supported          |
| ------- | ------------------ |
| 0.7.x   | :white_check_mark: |
| < 0.7   | :x:                |

The supported window will be widened once Hexeract reaches 1.0.

## Reporting a vulnerability

If you find a security vulnerability in Hexeract, please **do not** open a public issue on the repository. Disclosure rules:

1. Email a detailed report to **security@nubster.com** with the subject prefix `[hexeract security]`.
2. The report should include:
   - A description of the vulnerability and the attacker model.
   - Affected versions and crates.
   - Reproduction steps or a proof of concept.
   - The impact you anticipate (data leak, denial of service, privilege escalation, etc.).
   - Suggested mitigation if you have one.
3. You will receive an acknowledgement within **7 calendar days**. If you do not, please follow up at the same address.
4. We will work with you to validate, scope and remediate the issue. A coordinated disclosure timeline will be agreed in writing. The default embargo period is **90 days** from acknowledgement.
5. Once a fix is published, you will be credited in the release notes unless you prefer to remain anonymous.

## Encrypted reporting

If your report includes confidential proof-of-concept material, please encrypt it with the Nubster security GPG key. The fingerprint and public key are published at <https://nubster.com/.well-known/security.txt> (once Nubster publishes them).

## Out of scope

The following are explicitly **out of scope** for vulnerability reports:

- Issues in unsupported versions.
- Vulnerabilities in third-party dependencies that are already publicly disclosed and tracked upstream. Report them to the upstream project.
- Reports based on theoretical attacks without a working proof of concept.
- Denial of service achievable only by malicious operators of the database backend the publisher and worker connect to. The threat model assumes a trusted database.

## Secret scanning of pull requests

Every pull request runs a `Secret scan` job, through `.github/workflows/secret-scan.yml`. It runs [gitleaks](https://github.com/gitleaks/gitleaks), at a pinned version whose checksum is verified, over the pull request's commits and its description, and fails if it finds anything. The scan runs on the GitHub runner, with a token limited to `contents: read`.

The scan uses gitleaks' default rules plus `.gitleaks.toml`. That file exempts only the disposable TLS fixtures of the RabbitMQ tests. A change to `.gitleaks.toml` therefore deserves the same scrutiny as a change to the workflow.

If a secret was pushed, treat it as exposed, whether or not the scan caught it. Revoke or rotate it, then remove it from the branch. Deleting the commit does not undo the exposure.

## Public security advisories

Confirmed and fixed vulnerabilities are published on the security advisories page of the repository. RustSec advisories are also coordinated for severe issues when applicable.
