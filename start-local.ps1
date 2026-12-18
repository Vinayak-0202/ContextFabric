param(
    [ValidateRange(1, 65535)]
    [int]$Port = 8081
)

$ErrorActionPreference = 'Stop'
$containerName = 'contextfabric-postgres'
$previousPassword = $env:CF_DB_PASSWORD

Push-Location $PSScriptRoot
try {
    $container = docker ps -aq --filter "name=^/${containerName}$"
    if ($LASTEXITCODE -ne 0) {
        throw 'Could not reach Docker. Start Docker Desktop and retry.'
    }

    if ($container) {
        # Use the existing container credential even if .env has changed.
        $passwordEntry = docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' $containerName |
            Where-Object { $_.StartsWith('POSTGRES_PASSWORD=', [StringComparison]::Ordinal) }
        if ($LASTEXITCODE -ne 0 -or -not $passwordEntry) {
            throw 'Could not read the configured password from the existing PostgreSQL container.'
        }
        $env:CF_DB_PASSWORD = $passwordEntry.Substring('POSTGRES_PASSWORD='.Length)
    }

    docker compose up -d --wait --no-recreate postgres
    if ($LASTEXITCODE -ne 0) {
        throw 'PostgreSQL failed to start. For a new container, set CF_DB_PASSWORD in the local .env file or in PowerShell.'
    }

    $env:CF_DB_PASSWORD = docker exec $containerName printenv POSTGRES_PASSWORD
    if ($LASTEXITCODE -ne 0 -or -not $env:CF_DB_PASSWORD) {
        throw 'Could not load the database password from PostgreSQL.'
    }

    docker exec $containerName sh -c 'export PGPASSWORD=$POSTGRES_PASSWORD; exec psql -X -w -h 127.0.0.1 -U contextfabric -d contextfabric -Atc SELECT\ 1' | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw 'The PostgreSQL volume rejected the container password. Check the password assigned to the contextfabric database role.'
    }

    Write-Host "Starting ContextFabric at http://127.0.0.1:$Port"
    # spring-boot:run enters test-compile. Build only application classes for local startup.
    & .\mvnw.cmd '-Dmaven.test.skip=true' '-Dspring-boot.run.jvmArguments=-Duser.timezone=UTC' "-Dspring-boot.run.arguments=--server.port=$Port" spring-boot:run
    exit $LASTEXITCODE
} finally {
    $env:CF_DB_PASSWORD = $previousPassword
    Pop-Location
}
