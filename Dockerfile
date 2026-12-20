# syntax=docker/dockerfile:1.7

# ---- build API ----
# global.json pins SDK 10.0.100 (rollForward: latestFeature); use that exact feature band.
FROM mcr.microsoft.com/dotnet/sdk:10.0.100-noble AS build-api
WORKDIR /src
COPY global.json Directory.Build.props Directory.Packages.props HealthcarePayments.sln ./
COPY src/Payments.Api/Payments.Api.csproj src/Payments.Api/
COPY tests/Payments.Tests/Payments.Tests.csproj tests/Payments.Tests/
# Lockfiles must be in the restore layer so --locked-mode can verify them.
COPY src/Payments.Api/packages.lock.json src/Payments.Api/packages.lock.json
COPY tests/Payments.Tests/packages.lock.json tests/Payments.Tests/packages.lock.json
RUN dotnet restore HealthcarePayments.sln --locked-mode
COPY src/ src/
COPY tests/ tests/
RUN dotnet publish src/Payments.Api/Payments.Api.csproj -c Release -o /app/publish --no-restore

# ---- build frontend ----
# Angular 20 supports Node 24 LTS (also used by CI). Output: dist/healthcare-payments-frontend/browser.
FROM node:24-bookworm-slim AS build-frontend
WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npx ng build --configuration production

# ---- runtime (chiseled, non-root) ----
# chiseled-extra includes ICU/globalization data required by Microsoft.Data.SqlClient.
FROM mcr.microsoft.com/dotnet/aspnet:10.0-noble-chiseled-extra AS runtime
WORKDIR /app
ENV ASPNETCORE_URLS=http://+:8080 \
    ASPNETCORE_ENVIRONMENT=Production \
    DOTNET_EnableDiagnostics=0 \
    DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=false
COPY --from=build-api /app/publish .
# Static Angular assets are served by NGINX in docker-compose.demo.yml; included here
# as well so the image can serve the SPA directly if needed.
COPY --from=build-frontend /app/frontend/dist/healthcare-payments-frontend/browser /app/wwwroot
EXPOSE 8080
USER $APP_UID
ENTRYPOINT ["dotnet", "Payments.Api.dll"]
