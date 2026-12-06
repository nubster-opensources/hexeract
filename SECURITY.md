# Security policy

## Supported versions

Hexeract follows the [semver policy](docs/SEMVER_POLICY.md). During the 0.x phase, only the latest minor release receives security fixes. The current supported release line is **0.6.x** (MSRV: Rust 1.94).

| Version | Supported          |
| ------- | ------------------ |
| 0.6.x   | :white_check_mark: |
| < 0.6   | :x:                |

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

## AI-assisted pull request review

Every pull request opened from a branch of this repository is reviewed by an AI model, through `.github/workflows/ai-review.yml`. Contributors should know what leaves GitHub when that happens.

- **What is sent.** The pull request's diff, its title and description, and excerpts of the changed files around each point the review raises, are sent to Mistral's API (`api.mistral.ai`). Nothing else from the repository is sent.
- **What comes back.** The review is posted as comments on the pull request. To do that, the workflow runs with a token limited to `contents: read` and `pull-requests: write`. The review code lives in [`nubster-opensources/.github`](https://github.com/nubster-opensources/.github) and is pinned to a commit SHA, so an update to that repository changes nothing here until a pull request moves the pin. Moving the pin is reviewed like any other dependency update.
- **What is skipped.** Pull requests from forks and from Dependabot are not reviewed. GitHub does not give them the Mistral key, so their content never reaches the API.
- **Secret scan first.** Before the review starts, a `Secret scan` job runs [gitleaks](https://github.com/gitleaks/gitleaks), at a pinned version whose checksum is verified, over the pull request's commits and its description. If it finds anything, the review does not run and nothing is sent. The scan uses gitleaks' default rules plus `.gitleaks.toml`. That file exempts only the disposable TLS fixtures of the RabbitMQ tests. A change to `.gitleaks.toml` therefore deserves the same scrutiny as a change to the workflow.

If a secret was pushed despite the scan, treat it as exposed, whether or not the review ran. Revoke or rotate it, then remove it from the branch. Deleting the commit does not undo what was already sent.

## Public security advisories

Confirmed and fixed vulnerabilities are published on the security advisories page of the repository. RustSec advisories are also coordinated for severe issues when applicable.
