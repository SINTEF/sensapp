# Remove Frontend npm Overrides

`frontend/package.json` overrides two transitive packages to clear `npm audit`:

- `js-yaml` 4.3.2 or newer, under `@hey-api/json-schema-ref-parser`, which still pins 4.2.0
  (checked 8 December 2026).
- `cross-spawn` 7.1.2 or newer, under `@hey-api/shared` 0.5.0, which pins 7.0.6 (GHSA-ghv9-86vm-4v8m,
  GHSA-m6qr-m48x-3xhh, GHSA-w3gc-668g-rf8f, Windows only, fixed in 7.1.1). Only the OpenAPI client
  generator runs it.

The `minimatch` override was removed on 8 December 2026: eslint 10.16 and typescript-eslint 8.75 ask for
minimatch 11 themselves.

Once the upstream packages depend on patched versions themselves, remove the override and
rerun `npm audit`, client generation, lint, tests, build, and a live API smoke test.
