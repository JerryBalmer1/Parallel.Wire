# Security policy

Parallel.Wire has not been security audited.

## Supported versions

Only the latest 0.1.x release receives security fixes.

## Reporting a vulnerability

Please report vulnerabilities privately, using GitHub's private vulnerability
reporting for this repository: open the Security tab and choose "Report a
vulnerability", or go to
<https://github.com/JerryBalmer1/parallel.wire/security/advisories/new>.

Do not open a public issue or pull request for a vulnerability.

Please include:

* the affected version (`wire version --json`) and platform (host OS, container
  runtime, container image);
* a description of the problem and its impact;
* steps or a minimal program to reproduce it;
* anything you know about a fix or mitigation.

I will respond on a best-effort basis; there is no guaranteed response or fix time.

## Scope

What counts as a vulnerability is defined by the trust model in
[docs/trust-model.md](docs/trust-model.md): for example the daemon trusting what the
shim or a child process sends, or the API socket boundary. Parallel.Wire observes,
records and remote-controls processes; it does not enforce policy, and containment
is the container runtime's job, so a process escaping its container is out of scope
unless Parallel.Wire caused it.
