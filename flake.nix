{
  description = "leanin-grpc — a gRPC client for Lean 4 on LeanIn";

  inputs = {
    # nixpkgs tracks `nixos-unstable`; no revision is written here. flake.lock records the
    # revision actually resolved, and `nix flake update nixpkgs` advances it.
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

    flake-parts.url = "github:hercules-ci/flake-parts";

    treefmt-nix.url = "github:numtide/treefmt-nix";
    treefmt-nix.inputs.nixpkgs.follows = "nixpkgs";

    # These four non-flake source inputs pin the Lean dependency sources at their release tags.
    # Lake resolves the same tags into `.lake/packages`, so flake.lock records the exact commit
    # behind each tag alongside lake-manifest.json, and `nix flake update` can be audited for
    # dependency drift without fetching a sibling checkout.
    sc-http-lean = {
      url = "github:scidonia/sc-http-lean/v0.34.3";
      flake = false;
    };

    protobuf = {
      url = "github:Lean-zh/protobuf/v0.4.0";
      flake = false;
    };

    leanin = {
      url = "github:scidonia/leanin/v0.36.0";
      flake = false;
    };

    sc_tls = {
      url = "github:scidonia/sc-tls-lean/v0.9.0";
      flake = false;
    };
  };

  outputs =
    inputs@{ flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];

      imports = [ inputs.treefmt-nix.flakeModule ];

      perSystem =
        { config, pkgs, ... }:
        let
          # The official binary release of Lean v4.35.0, the version `lean-toolchain` names.
          # The tarball is the exact build, so a store that lacks it downloads the release
          # rather than compiling a toolchain from source.
          leanRelease =
            {
              x86_64-linux = {
                suffix = "linux";
                hash = "sha256-colZekRUMkbJInuMrlAXZ+CVzhf21Ei5X8So3Jcmj20=";
              };
              aarch64-linux = {
                suffix = "linux_aarch64";
                hash = "sha256-yPD4o5IOg5cYsTQ+Z4H9gKPpsQJPvNcHjrMPVOgGsCg=";
              };
            }
            .${pkgs.stdenv.hostPlatform.system};
          lean4 = pkgs.stdenv.mkDerivation {
            pname = "lean4";
            version = "4.35.0";
            src = pkgs.fetchurl {
              url = "https://releases.lean-lang.org/lean4/v4.35.0/lean-4.35.0-${leanRelease.suffix}.tar.zst";
              inherit (leanRelease) hash;
            };
            nativeBuildInputs = [
              pkgs.autoPatchelfHook
              pkgs.zstd
            ];
            buildInputs = [
              pkgs.stdenv.cc.cc.lib
              pkgs.zlib
            ];
            sourceRoot = "lean-4.35.0-${leanRelease.suffix}";
            unpackPhase = ''
              tar --zstd -xf $src
            '';
            dontStrip = true;
            installPhase = ''
              mkdir -p $out
              cp -a ./. $out/
            '';
          };
          # LeanIn's interpreter `@[extern]` declarations are supplied by its built
          # `libleanin_LeanIn.so`, which upstream loads with `lean --load-dynlib`. This package keeps
          # the official tarball under its real store path and exposes a `lean` entry in a separate
          # prefix (so Lake's `env` resolves it first) that loads the project-built library for a
          # plain `lake env lean <file>` elaboration once the library exists.
          lean4Project = pkgs.runCommand "lean4-4.35.0-project" { } ''
            mkdir -p $out/bin
            for p in ${lean4}/*; do
              name=$(basename "$p")
              [ "$name" = bin ] && continue
              ln -s "$p" "$out/$name"
            done
            for f in ${lean4}/bin/*; do
              name=$(basename "$f")
              case "$name" in
                lean|lake) ;;
                *) ln -s "$f" "$out/bin/$name" ;;
              esac
            done
            cp ${lean4}/bin/lake $out/bin/lake
            cat > $out/bin/lean <<'EOF'
            #!${pkgs.runtimeShell}
            real="${lean4}/bin/lean"
            dyn="$PWD/.lake/packages/leanin/.lake/build/lib/libleanin_LeanIn.so"
            if [ "$#" -eq 1 ] && [ -f "$dyn" ]; then
              case "$1" in
                -*) ;;
                *) exec "$real" --load-dynlib="$dyn" "$1" ;;
              esac
            fi
            exec "$real" "$@"
            EOF
            chmod +x $out/bin/lean
          '';
        in
        {
          treefmt = {
            projectRootFile = "flake.nix";

            programs = {
              deadnix.enable = true;
              mdformat.enable = true;
              nixfmt.enable = true;
              shellcheck.enable = true;
              shfmt.enable = true;
              statix.enable = true;
              taplo.enable = true;
            };
          };

          # The dev shell carries what a build and a generated-code check need: the pinned
          # Lean toolchain, protoc, Go, Python, a C compiler, and OpenSSL's and libuv's headers
          # and libraries for the LeanIn carrier and the TLS session the dependency packages
          # build their FFI archives against. Lake compiles no C source for this root package
          # today, so no store path appears in a build flag.
          devShells.default = pkgs.mkShell {
            name = "leanin-grpc";

            packages = [
              lean4Project
              pkgs.stdenv.cc
              pkgs.protobuf
              pkgs.go
              pkgs.python3
              pkgs.git
              pkgs.bash
              pkgs.coreutils
              config.treefmt.build.wrapper
            ];

            buildInputs = [
              pkgs.openssl
              pkgs.openssl.dev
              pkgs.libuv
              pkgs.libuv.dev
              pkgs.pkg-config
            ];

            shellHook = ''
              printf 'leanin-grpc: %s\n' "$(lean --version)"
            '';
          };
        };
    };
}
