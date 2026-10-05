{
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
    nixpkgs-unstable.url = "github:NixOS/nixpkgs/nixos-unstable";
    gitignore = {
      url = "github:hercules-ci/gitignore.nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    version = {
      url = "github:a-h/version";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      nixpkgs-unstable,
      gitignore,
      version,
    }:
    let
      allSystems = [
        "x86_64-linux" # 64-bit Intel/AMD Linux
        "aarch64-linux" # 64-bit ARM Linux
        "x86_64-darwin" # 64-bit Intel macOS
        "aarch64-darwin" # 64-bit ARM macOS
      ];

      forAllSystems =
        f:
        nixpkgs.lib.genAttrs allSystems (
          system:
          f {
            system = system;
            pkgs =
              let
                pkgs-unstable = import nixpkgs-unstable { inherit system; };
              in
              import nixpkgs {
                inherit system;
                overlays = [
                  (final: prev: {
                    golangci-lint = pkgs-unstable.golangci-lint;
                    gopls = pkgs-unstable.gopls;
                    version = version.packages.${system}.default;
                  })
                ];
              };
          }
        );

      # Build app.
      app =
        {
          name,
          pkgs,
          system,
        }:
        (pkgs.buildGoModule.override {
          go = pkgs.go_1_27;
        }) {
          name = name;
          pname = name;
          src = gitignore.lib.gitignoreSource ./.;
          subPackages = [ "cmd/kv" ];
          vendorHash = "sha256-bIox3vT4qyp1B5/63CiWZ2Xz54LJxfsfMvUbdYQY5Wc=";
          env = {
            CGO_ENABLED = 0;
          };
          flags = [
            "-trimpath"
          ];
          ldflags = [
            "-s"
            "-w"
            "-extldflags -static"
          ];
        };

      # Build Docker containers.
      dockerUser =
        pkgs:
        pkgs.runCommand "user" { } ''
          mkdir -p $out/etc
          echo "user:x:1000:1000:user:/home/user:/bin/false" > $out/etc/passwd
          echo "user:x:1000:" > $out/etc/group
          echo "user:!:1::::::" > $out/etc/shadow
        '';
      dockerImage =
        {
          name,
          pkgs,
          system,
        }:
        let
          versionNumber = builtins.readFile ./.version;
        in
        pkgs.dockerTools.buildImage {
          name = "ghcr.io/a-h/kv";
          tag = versionNumber;

          copyToRoot = [
            # Remove coreutils and bash for a smaller container.
            pkgs.coreutils
            pkgs.bash
            (dockerUser pkgs)
            (app { inherit name pkgs system; })
          ];
          config = {
            Cmd = [ "kv" ];
            User = "user:user";
          };
        };

      # Development tools used.
      devTools =
        { system, pkgs }:
        let
          buildGo127Module = pkgs.buildGoModule.override {
            go = pkgs.go_1_27;
          };
        in
        [
          pkgs.sqlite
          pkgs.crane
          pkgs.gh
          pkgs.git
          # To visualize graph output.
          pkgs.graphviz
          # Go tooling.
          pkgs.go_1_27
          pkgs.gopls
          pkgs.golangci-lint
          pkgs.gosec
          # Task runner.
          pkgs.xc
          pkgs.version
          # Database tools.
          pkgs.rqlite # Distributed sqlite.
          pkgs.postgresql # PostgreSQL. Comes with `psql -h localhost -u postgres` and password `secret` as per the README.md file.
          pkgs.nats-server # NATS server for JetStream.
          pkgs.natscli # NATS CLI for testing and monitoring NATS server.
          pkgs.process-compose # Process orchestrator for local development services.
        ];

      name = "kv";
    in
    {
      # `nix build .#rqlite-docker-image` builds the Docker container.
      packages = forAllSystems (
        { system, pkgs }: {
          default = app {
            name = name;
            pkgs = pkgs;
            system = system;
          };
          docker-image = dockerImage {
            pkgs = pkgs;
            system = system;
            name = name;
          };
        }
      );
      # `nix develop` provides a shell containing required tools.
      devShells = forAllSystems (
        { system, pkgs }: {
          default = pkgs.mkShell {
            buildInputs = (
              devTools {
                system = system;
                pkgs = pkgs;
              }
            );
          };
        }
      );
    };
}
