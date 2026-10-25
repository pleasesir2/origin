mvn -q -pl common,transport,game -am test
Write-Host "EXIT_CODE=$LASTEXITCODE"
