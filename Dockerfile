# Optional containerised build: everything except Docker itself comes from this image.
# CI and day to day development run the build directly, see README.
FROM mcr.microsoft.com/dotnet/sdk:10.0-noble

# git: MinVer derives the package version from the tags.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /repo

# https://stackoverflow.com/questions/73485958/how-to-correct-git-reporting-detected-dubious-ownership-in-repository-withou
# https://stackoverflow.com/questions/72967326/visual-studio-2022-warningminver1001not-a-valid-git-working-directory-using
RUN git config --global safe.directory '*'

# Restore first, from only the files that decide what gets restored, so this layer stays cached
# until a dependency changes.
COPY ./*.sln ./global.json ./Directory.Packages.props ./

COPY ./build/build.csproj ./build/

# https://github.com/moby/moby/issues/15858
# Docker will flatten out the file structure on COPY
# We don't want to specify each csproj either - it creates pointless layers and it looks ugly
# https://code-maze.com/aspnetcore-app-dockerfiles/
COPY ./src/*/*.csproj ./src/
RUN for file in $(ls src/*.csproj); do mkdir -p ./${file%.*}/ && mv $file ./${file%.*}/; done
COPY ./src/Directory.Build.props ./src/

COPY ./tests/*/*.csproj ./tests/
RUN for file in $(ls tests/*.csproj); do mkdir -p ./${file%.*}/ && mv $file ./${file%.*}/; done
COPY ./tests/Directory.Build.props ./tests/

RUN dotnet restore && dotnet restore ./build/build.csproj

COPY ./assets ./assets/

COPY ./build ./build/

COPY ./src ./src/

COPY ./tests ./tests/
