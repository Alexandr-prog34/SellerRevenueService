FROM mcr.microsoft.com/dotnet/aspnet:10.0.15-noble AS base
WORKDIR /app
USER $APP_UID
EXPOSE 8080 8081

FROM mcr.microsoft.com/dotnet/sdk:10.0.404-noble AS build
ARG BUILD_CONFIGURATION=Release
WORKDIR /src

COPY ["Directory.Build.props", "Directory.Packages.props", "./"]
COPY ["src/Domain/Domain.csproj", "src/Domain/"]
COPY ["src/Application/Application.csproj", "src/Application/"]
COPY ["src/Infrastructure/Infrastructure.csproj", "src/Infrastructure/"]
COPY ["src/Presentation/Presentation.csproj", "src/Presentation/"]
RUN dotnet restore "src/Presentation/Presentation.csproj"

COPY src/ src/
RUN dotnet publish "src/Presentation/Presentation.csproj" -c "$BUILD_CONFIGURATION" --no-restore -o /app/publish /p:UseAppHost=false

FROM base AS final
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "Presentation.dll"]
