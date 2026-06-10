# Changelog

## 0.3.0

### Canonical wire vocabulary (0046)

- The `POST /api/v1/anchors` request body now sends the canonical
  `folder_slug` key instead of the legacy `matter_slug` (this was the
  last Satsignal tool still speaking legacy on the wire). No call-site
  changes needed: `matter_slug=` / `--matter` keep working and fold
  into the canonical key before the network call; responses are read
  canonical-first with legacy fallback, and `.proof.json` sidecars
  still carry both key sets.
- Self-hosted servers must accept `folder_slug` (any 2026-06+ build;
  app.satsignal.cloud has accepted both since the alias shim shipped).
- Docs/examples now teach the canonical spelling; the Lambda example
  reads `SATSIGNAL_FOLDER_SLUG` (legacy `SATSIGNAL_MATTER_SLUG` still
  honored as a fallback).

## 0.2.0

Two changes ship together in this release; both are backward-compatible.

### Additive proof/folder vocabulary aliases

- New `--folder` CLI option and `folder_slug=` keyword on
  `anchor_object` / `anchor_prefix` / `SatsignalApi.anchor_standard`,
  alongside the frozen legacy `--matter` / `matter_slug=`.
- The previously-required `--matter` is now satisfiable by **either**
  `--folder` or `--matter` (only fails if neither is given) — no
  previously-working invocation breaks.
- `proof.json` sidecars now carry `folder_slug` / `proof_id` /
  `proof_url` **alongside** the legacy `matter_slug` / `bundle_id`
  keys (additive superset; legacy keys retained).
- Conflict rule: `--folder`/`folder_slug=` and `--matter`/`matter_slug=`
  with different non-empty values are rejected before any network call
  (mirrors the server's `conflicting_alias` behavior); equal accepted.
- The HTTP request body still sends the frozen `matter_slug` wire
  token, so this works unchanged against every Satsignal server
  (including older / self-hosted deployments).
- `User-Agent` default aligned to the package version.

### Previously-unreleased behavior (first shipped here)

- `--dry-run` no longer requires `SATSIGNAL_API_KEY` (commit
  `34018da`, landed on `main` after the `v0.1.0` tag and not part of
  any prior release). Surfaced and released here so `0.2.0` reflects
  the full state of `main`.

Every existing `--matter` / `matter_slug=` usage and every prior
`proof.json` consumer keeps working byte-identically.

## 0.1.0

Initial release — anchor S3/R2/GCS/Azure blob objects to BSV via
Satsignal (tag `v0.1.0`, commit `870c547`).
