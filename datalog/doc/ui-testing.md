# Hacking on the Workbench UI with Headless Chromium

Unit tests in `cmd/datalog` catch Go/SSE/HTML regressions, but they cannot see
CSS specificity battles (`oat.css` overriding `[hidden]` or `.badge`),
Datastar attribute coercions (`data-attr:disabled=""`), horizontal table
wrapping, or half-screen layout crushes. Always run a real headless Chromium
pass whenever you change `cmd/datalog/internal/view/` or any SSE handler.

## 1. Enter the Dev Shell

The repository's [flake.nix](../flake.nix) pins `go`, `nodejs` (built-in
`WebSocket` + `fetch`, zero npm dependencies), headless `chromium`, and a
deterministic `FONTCONFIG_FILE` (with `CHROMIUM_BIN` pre-wired):

```bash
nix develop
```

> **Note on Linux sandboxes & macOS:** `scripts/ui-smoke.mjs` launches Chromium
> with `--headless=new --disable-gpu --no-sandbox` so it works inside
> containers and unprivileged namespaces. On macOS, `CHROMIUM_BIN` defaults to
> `/Applications/Google Chrome.app/Contents/MacOS/Google Chrome` (override
> `CHROMIUM_BIN` if using another Chromium binary).

## 2. Run the UI Smoke & Screenshot Pass

1. Start the workbench against a scratch copy of `examples/mordor` (so
   `.datalog/sessions/` doesn't dirty the repo):

   ```bash
   tmp=$(mktemp -d)
   cp examples/mordor/mordor.yaml "$tmp/mordor.yaml"
   go -C cmd/datalog run . rules import -rules "$tmp/rules" -y examples/mordor/rules.dl
   go -C cmd/datalog run . serve \
     -listen 127.0.0.1:8080 \
     -d examples/mordor/covenant_copy_smb.zip \
     -c "$tmp/mordor.yaml" \
     -rules "$tmp/rules"
   ```

2. Run `scripts/ui-smoke.mjs` against it:

   ```bash
   node scripts/ui-smoke.mjs http://127.0.0.1:8080 "$tmp/shots"
   ```

   It drives the pinned `CHROMIUM_BIN` over CDP with zero npm installs and
   checks:
   - **Zero JS exceptions** (`Runtime.exceptionThrown`)
   - **Zero console warnings/errors** (catches Datastar `PatchElementsNoTargetsFound`, signal errors, etc.)
   - **Zero 4xx/5xx responses** (including missing assets or `/favicon.ico`)
   - **End-to-end interactions:** Data row selection, creating a Query
     conversation, clicking `#send` (catches `disabled=""` bugs that `Enter`
     masks), switching tabs, opening a Rules group detail, expanding Facts,
     and opening a `why?` derivation tree
   - **Visual captures** across wide dark (`1440×900`), half-screen beside vim
     (`960×900`), and light mode (`prefers-color-scheme: light`)

3. Inspect the PNGs in `$tmp/shots` before committing CSS/view changes.

## 3. Common Visual Traps to Watch For

- **`oat.css` vs `[hidden]`:** `oat.css` sets explicit `display` values on
  buttons/controls that beat the browser's default `[hidden]` rule. Keep
  `[hidden] { display: none !important; }` in `workbench.css`.
- **Datastar boolean attributes:** `data-attr:disabled="$busy && ..."` sets
  `disabled=""` (truthy in HTML!) when `$busy` is `""`. Always coerce to strict
  boolean (`Boolean($busy) && ...`).
- **Narrow transcript tables:** Put `overflow-x: auto` on `.query-table-scroll`
  around a `width: max-content; min-width: 100%` table with `white-space: nowrap`
  cells so hostnames and Windows paths scroll instead of wrapping into 3-letter
  vertical columns, while `.table-meta` (`Copy TSV`) stays pinned underneath.
- **Observer targets across Datastar morphs:** When `publishRail()` or
  `publishSessionChanged()` replaces an element by ID, attach any
  `MutationObserver` to a stable ancestor (e.g. `#conversations` or
  `#browser-rules`) rather than the replaced node itself.
