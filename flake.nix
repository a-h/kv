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
        })
          {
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

      goPackages = pkgs: [
        pkgs.go_1_27
      ];

      lintPackages =
        pkgs:
        [
          pkgs.golangci-lint
        ]
        ++ (goPackages pkgs);

      testPackages = goPackages;

      developmentPackages =
        pkgs:
        pkgs.lib.unique (
          [
            pkgs.sqlite
            pkgs.crane
            pkgs.gh
            pkgs.git
            # To visualize graph output.
            pkgs.graphviz
            pkgs.gopls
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
          ]
          ++ (lintPackages pkgs)
          ++ (testPackages pkgs)
        );

      goCheck =
        {
          name,
          packages,
          command,
          pkgs,
        }:
        (pkgs.buildGoModule.override {
          go = pkgs.go_1_27;
        })
          {
            pname = name;
            version = "0";
            src = gitignore.lib.gitignoreSource ./.;
            vendorHash = "sha256-bIox3vT4qyp1B5/63CiWZ2Xz54LJxfsfMvUbdYQY5Wc=";
            nativeBuildInputs = packages pkgs;
            buildPhase = ":";
            doCheck = true;
            checkPhase = ''
              export HOME="$TMPDIR"
              export XDG_CACHE_HOME="$TMPDIR/cache"
              export GOCACHE="$TMPDIR/go-cache"
              export GOFLAGS="-mod=vendor"
              ${command}
            '';
            installPhase = "touch $out";
          };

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
      checks = forAllSystems (
        { pkgs, ... }: {
          build = app {
            name = name;
            inherit pkgs;
            system = pkgs.stdenv.hostPlatform.system;
          };
          lint = goCheck {
            name = "kv-lint";
            packages = lintPackages;
            command = "golangci-lint run --modules-download-mode=vendor";
            inherit pkgs;
          };
          test = goCheck {
            name = "kv-test";
            packages = testPackages;
            command = "go test -short $(go list ./... | grep -Ev '/(postgreskv|rqlitekv)$')";
            inherit pkgs;
          };
        }
      );
      # `nix develop` provides all local development tools.
      devShells = forAllSystems (
        { system, pkgs }: {
          default = pkgs.mkShell {
            buildInputs = developmentPackages pkgs;
          };
          test = pkgs.mkShell {
            buildInputs = testPackages pkgs;
          };
        }
      );
    };
}
