#!/usr/bin/env bash
set -euo pipefail

version=$(sed -n 's/^sqlitenow.version=//p' gradle.properties)
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.-]+)?$ && "$version" != *SNAPSHOT* ]]
packet="$RUNNER_TEMP/release-packet"
mkdir -p "$packet"
base="https://github.com/$GITHUB_REPOSITORY/releases/download/v$version"
export SQLITENOW_MAVEN_STAGING="$PWD/build/qualified-maven"

# The cutover's existing package was built and consumer-tested before integration.
# Bind every product/build input as well as both independently verified files.
inputs=$(git ls-tree -rz HEAD -- gradle gradlew gradle.properties settings.gradle.kts build.gradle.kts library-core library-oversqlite sqlitenow-compiler sqlitenow-gradle-plugin swift scripts tools/release_artifacts.py | shasum -a 256 | cut -d' ' -f1)
host=macos-26
if [[ "$version" == 0.21.0 && "$inputs" == 615c3a4618f603d33600beb5283572adf75dde73b28ca15e3b7c2f798e0a2f18 ]]; then
  host=ubuntu-latest
fi
if [[ "${1:-}" == --runner ]]; then
  echo "$host"
  exit 0
fi
if [[ "$host" == ubuntu-latest ]]; then
  gh release download prepared-v0.21.0 -p release.tar -p qualification.json -D "$packet"
  (cd "$packet" && shasum -a 256 -c <<'DIGESTS'
0502d69ea9785a9438b155c22accaa3372940724a432b19f5b0a732b201536d9  release.tar
9509f183f1038bfaefe27ce15012f9b7d520a0e908cb856cc8d2a2e3843c5203  qualification.json
DIGESTS
  )
  tree=$(git rev-parse 'HEAD^{tree}')
  jq --arg tree "$tree" '. + {producer_tree: .tree, tree: $tree}' "$packet/qualification.json" > "$packet/receipt.json"
  rm "$packet/qualification.json"
  python3 -m tools.release_artifacts restore --version "$version" --bundle "$packet/release.tar" --receipt "$packet/receipt.json"
else
  ./gradlew swiftRuntimeReleaseArtifactManifestDefaults inspectSwiftPmPluginDistribution \
    "-Psqlitenow.swiftRuntimeArtifactBaseUrl=$base" "-Psqlitenow.swiftPmCompilerArtifactBaseUrl=$base"
  ./gradlew --init-script gradle/release-staging.init.gradle \
    :sqlitenow-compiler:publishAllPublicationsToReleaseStagingRepository \
    :sqlitenow-gradle-plugin:publishAllPublicationsToReleaseStagingRepository \
    :library-core:publishAllPublicationsToReleaseStagingRepository \
    :library-oversqlite:publishAllPublicationsToReleaseStagingRepository
  python3 -m tools.release_artifacts seal --version "$version" --bundle "$packet/release.tar" --receipt "$packet/receipt.json"
  python3 -m tools.release_artifacts maven-consumer --version "$version"
  ./gradlew swiftPmPluginCleanConsumerProof "-Psqlitenow.swiftPmCleanConsumerRoot=$RUNNER_TEMP/swift-consumer" \
    "-Psqlitenow.swiftRuntimeArtifactBaseUrl=$base" "-Psqlitenow.swiftPmCompilerArtifactBaseUrl=$base"
  python3 -m tools.release_artifacts verify --version "$version" --bundle "$packet/release.tar" --receipt "$packet/receipt.json"
fi
