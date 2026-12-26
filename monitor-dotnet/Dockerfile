# Build context: this folder.   docker build -t indusense-monitor monitor-dotnet
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Indusense.Monitor/Indusense.Monitor.csproj Indusense.Monitor/
RUN dotnet restore Indusense.Monitor/Indusense.Monitor.csproj
COPY Indusense.Monitor/ Indusense.Monitor/
RUN dotnet publish Indusense.Monitor/Indusense.Monitor.csproj -c Release -o /out --no-restore

# A console app: the plain .NET runtime is enough (no ASP.NET). Runs as the image's non-root "app" user.
FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /out .
USER $APP_UID
ENTRYPOINT ["dotnet", "indusense-monitor.dll"]
