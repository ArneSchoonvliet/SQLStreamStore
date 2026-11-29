@ECHO OFF
REM Containerised build: needs only Docker. To build directly instead (needs the .NET SDK from
REM global.json), run build-local.cmd.

docker build --tag sss-build . || EXIT /B 1

REM The tests start PostgreSQL through the host's Docker daemon (the mounted socket), so the database
REM is a sibling of this container. TESTCONTAINERS_HOST_OVERRIDE tells Testcontainers to reach it
REM through the host instead of through localhost.
docker run --rm -it --name sss-build ^
 -v /var/run/docker.sock:/var/run/docker.sock ^
 -v "%cd%/artifacts:/repo/artifacts" ^
 -v "%cd%/.git:/repo/.git" ^
 --add-host=host.docker.internal:host-gateway ^
 -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal ^
 -e FEEDZ_SSS_API_KEY=%FEEDZ_SSS_API_KEY% ^
 sss-build ^
 dotnet run --project /repo/build/build.csproj -- %*
