#!/usr/bin/env bash
# Containerised build: needs only Docker. To build directly instead (needs the .NET SDK from
# global.json), run: dotnet run --project build -- <target>
set -e

docker build --tag sss-build .

# The tests start PostgreSQL through the host's Docker daemon (the mounted socket), so the database
# is a sibling of this container. TESTCONTAINERS_HOST_OVERRIDE tells Testcontainers to reach it
# through the host instead of through localhost.
docker run --rm --name sss-build \
 -v /var/run/docker.sock:/var/run/docker.sock \
 -v "$PWD/artifacts:/repo/artifacts" \
 -v "$PWD/.git:/repo/.git" \
 --add-host=host.docker.internal:host-gateway \
 -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal \
 -e FEEDZ_SSS_API_KEY="$FEEDZ_SSS_API_KEY" \
 sss-build \
 dotnet run --project /repo/build/build.csproj -- "$@"
