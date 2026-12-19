# Hacking on the Workbench UI with Headless Chromium (`flake.nix`)

Unit tests in `cmd/datalog` catch Go/SSE/HTML regressions, but they cannot see
CSS specificity battles (`oat.css` overriding `[hidden]` or `.badge`),
Datastar attribute coercions (`data-attr:disabled=""`), horizontal table
wrapping, or half-screen layout crushes. Always run a real headless Chromium
pass whenever you change `cmd/datalog/internal/view/` or any SSE handler.

## 1. Pinning Headless Chromium in `flake.nix`

Pin Chromium, Node (22+ for built-in `WebSocket` and `fetch`, so CDP scripts
need zero npm dependencies), and a baseline font set in your dev shell so
screenshots render deterministically across machines:

```nix
{
  description = "Datalog Workbench UI dev shell";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" "x86_64-darwin" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            go
            nodejs_22 # built-in WebSocket + fetch for zero-dep CDP scripts
          ] ++ lib.optionals stdenv.isLinux [
            chromium
            fontconfig
            dejavu_fonts
            noto-fonts
          ];

          # Point UI scripts at the pinned browser binary.
          CHROMIUM_BIN =
            if pkgs.stdenv.isLinux then "${pkgs.chromium}/bin/chromium"
            else "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";

          # Give headless Chromium a deterministic fontconfig in pure shells.
          FONTCONFIG_FILE = pkgs.lib.optionalString pkgs.stdenv.isLinux (
            pkgs.makeFontsConf {
              fontDirectories = [ pkgs.dejavu_fonts pkgs.noto-fonts ];
            }
          );
        };
      });
    };
}
```

> **Note on Linux sandboxes & CI:** In containers or unprivileged user
> namespaces where Chromium's SUID/userns sandbox isn't available, launch with
> `--headless=new --disable-gpu --no-sandbox`. On macOS, `nixpkgs`'s Linux
> `chromium` derivation isn't built; either point `CHROMIUM_BIN` at Chrome/
> Playwright's bundled Chromium or use `playwright-driver.browsers`.

## 2. Running the Zero-Dependency UI Smoke & Screenshot Pass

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

   It drives the pinned `CHROMIUM_BIN` (default `chromium`) over CDP with zero
   npm installs and checks:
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
- **Narrow transcript tables:** Put `overflow-x: auto` on a scroll wrapper
  around a `width: max-content; min-width: 100%` table with `white-space: nowrap`
  cells so hostnames and Windows paths scroll instead of wrapping into 3-letter
  vertical columns.
- **Observer targets across Datastar morphs:** When `publishRail()` or
  `publishSessionChanged()` replaces an element by ID, attach any
  `MutationObserver` to a stable ancestor (e.g. `#conversations` or
  `#browser-rules`) rather than the replaced node itself.
