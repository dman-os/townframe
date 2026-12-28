{ pkgs }:
let
  quintVersion = "0.35.0";
  evaluatorVersion = "0.8.0";
  # Matches quint 0.35.0's compiled-in DEFAULT_APALACHE_VERSION_TAG (0.62.4,
  # which includes apalache-mc/apalache#3494 raising Jackson's JSON limit from
  # 20 MB to 1 GB so the flattened model passes JSON-RPC).
  apalacheVersion = "0.62.4";

  source = pkgs.fetchFromGitHub {
    owner = "quint-co";
    repo = "quint";
    rev = "v${quintVersion}";
    hash = "sha256-JUddMFMHoCHRcADCbGKNLz5FdfNpNVm8B9vx1UgNJaI=";
  };

  evaluator = pkgs.rustPlatform.buildRustPackage {
    pname = "quint-evaluator";
    version = evaluatorVersion;
    src = source;
    sourceRoot = "source/evaluator";
    cargoHash = "sha256-aGVs/J+lAPHOsi01xShfZHBeUjd6eONpraNuMkaVfO8=";
    doCheck = false;
  };

  apalache = pkgs.fetchzip {
    url = "https://github.com/apalache-mc/apalache/releases/download/v${apalacheVersion}/apalache.tgz";
    hash = "sha256-N5+OWsL+x37q8QsJRSeHlZk+Hfs9wQNixy2PZOea6Hg=";
  };
in
assert pkgs.quint."quint-cli".version == quintVersion;
pkgs.stdenvNoCC.mkDerivation {
  pname = "quint";
  version = quintVersion;
  dontUnpack = true;
  nativeBuildInputs = [ pkgs.makeWrapper ];

  installPhase = ''
    runHook preInstall

    mkdir -p $out/bin
    makeWrapper ${pkgs.nodejs_24}/bin/node $out/bin/quint \
      --add-flags "${pkgs.quint."quint-cli"}/share/quint/dist/src/cli.js" \
      --set QUINT_HOME "$out/share/quint" \
      --prefix PATH : ${pkgs.lib.makeBinPath [ pkgs.openjdk21 ]}

    install -Dm755 ${evaluator}/bin/quint_evaluator -t $out/share/quint/rust-evaluator-v${evaluatorVersion}/

    mkdir -p $out/share/quint/apalache-dist-${apalacheVersion}
    cp -r ${apalache} $out/share/quint/apalache-dist-${apalacheVersion}/apalache
    chmod +x $out/share/quint/apalache-dist-${apalacheVersion}/apalache/bin/apalache-mc

    runHook postInstall
  '';

  passthru = {
    inherit apalache evaluator;
  };

  meta = {
    description = "Quint with pre-provisioned Apalache and Rust evaluator";
    mainProgram = "quint";
  };
}
