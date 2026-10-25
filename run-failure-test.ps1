mvn -q -pl game -am test "-Dtest=EntityPersistManagerFailureTest" "-Dsurefire.failIfNoSpecifiedTests=false"
Write-Host "EXIT_CODE=$LASTEXITCODE"
