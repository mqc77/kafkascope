# Security Policy

## Supported versions

Security fixes are provided for the latest `0.1.x` release.

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting: open the repository's **Security** tab and
choose **Report a vulnerability**. Do not open a public issue for security problems.

Include:

- Kafkascope version and platform.
- The connection configuration (redact credentials).
- Steps to reproduce and the impact.
- Any relevant logs or a minimal proof of concept.

We aim to acknowledge reports within 72 hours and will coordinate a fix and disclosure timeline.

## Scope

Areas of particular interest:

- Credential handling: passwords must never be written to `config.toml` or logs.
- TLS: verification must only be disabled by an explicit per-connection opt-in.
- Read-only enforcement: a read-only connection must not be able to produce or mutate the cluster.
- Robustness: malformed Kafka metadata, message headers or consumer assignments must not panic the
  GUI or CLI.

Kafkascope connects only to brokers you configure. It has no telemetry or automatic update checks.
