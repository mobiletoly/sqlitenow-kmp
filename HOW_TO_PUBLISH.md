# Publishing SQLiteNow

Set `sqlitenow.version` in `gradle.properties` to the intended release version before merging to main. Main CI checks the compiler and Gradle plugin separately, runs the platform and Swift suites, and prepares the Maven and Swift packages. The paired job checks the pinned Go contract. Unpublished stable versions receive a signed GitHub Actions artifact bound to the exact commit. Snapshot and already published versions skip package preparation.

For a wire-format, synchronized-schema or recovery change, run the affected compatibility checks before shipping. The 0.21.0 cutover includes all 24 PostgreSQL 17.11 mixed-generation cases and the three returning-device journeys against Go-Oversync v0.5.0. Matching previously verified inputs and results can carry forward. Record and fix any known failure in shipped behavior. The full qualification campaign, its execution-time studies and the remaining historical evidence reconciliation are engineering work outside the ordinary publication gate.

## Release

Select **Publish SQLiteNow Release** in GitHub Actions, choose **main**, enter the version and run it. The CLI equivalent is:

```sh
gh workflow run publish.yml --ref main -f release_version=0.21.0
```

Delivery requires passing main CI and paired conformance for that commit, plus the signed package from that CI run. It verifies the payload and signatures, creates the source tag and GitHub release, verifies the SwiftPM distribution and public Xcode consumer, submits the signed ZIP to Central, and checks the public Maven files. A version-tag push on the prepared commit also triggers delivery. The workflow summary measures from the original run creation through public verification, including queue and retry time. If you request an unready version, the release fails with the missing prerequisite.

Rerun the same delivery run after a recoverable failure. Existing GitHub assets and tags must match the candidate. A GitHub deployment records the Central upload intent before the first POST and retains the returned ID. An ambiguous response requires reconciling the original upload in the Central Portal before any further POST. A propagation delay can be verified by rerunning the job against the same deployment. The 15-minute target includes public availability. A provider delay is a missed target.

Signing uses the existing repository secrets `GPG_KEY_CONTENTS`, `SIGNING_KEY_ID`, and `SIGNING_PASSWORD`. Only the main preparation job receives them. Delivery uses `MAVEN_CENTRAL_USERNAME` and `MAVEN_CENTRAL_PASSWORD` for the automatic Central submission. No signing key is stored in the artifact.
