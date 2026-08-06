#!/usr/bin/env bash
set -euxo pipefail

# accept all Android SDK licenses non-interactively
yes | sdkmanager --licenses >/dev/null || true

# install exact SDK components Mythara wants
sdkmanager \
  "platform-tools" \
  "platforms;android-36" \
  "build-tools;36.0.0" \
  "cmdline-tools;latest"

# prewarm Gradle so first build doesn't time out the terminal
./gradlew --version

echo ">>> Mythara devcontainer ready. Build with: ./gradlew :app:assembleDebug"
