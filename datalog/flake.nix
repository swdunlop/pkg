{
  description = "Datalog engine, Parquet EDB, and Workbench UI dev shell";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
        "x86_64-darwin"
      ];
      forAllSystems = f:
        nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages =
            with pkgs;
            [
              go
              nodejs
            ]
            ++ lib.optionals stdenv.hostPlatform.isLinux [
              chromium
              fontconfig
              dejavu_fonts
              noto-fonts
            ];

          # Pin headless Chromium for scripts/ui-smoke.mjs.
          CHROMIUM_BIN =
            if pkgs.stdenv.hostPlatform.isLinux then
              "${pkgs.chromium}/bin/chromium"
            else
              "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";

          # Deterministic fontconfig so headless Chromium renders crisp text in
          # pure shells and CI.
          FONTCONFIG_FILE = pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux (
            pkgs.makeFontsConf {
              fontDirectories = [
                pkgs.dejavu_fonts
                pkgs.noto-fonts
              ];
            }
          );
        };
      });
    };
}
