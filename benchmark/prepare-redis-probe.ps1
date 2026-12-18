$ErrorActionPreference = 'Stop'
$report = 'target/surefire-reports/TEST-com.hmdp.NormalTest.xml'
if (!(Test-Path $report)) {
    mvn -o '-Dtest=NormalTest' test
    if ($LASTEXITCODE -ne 0) { throw 'Could not obtain the application classpath' }
}
$testReport = [xml](Get-Content -Raw $report)
$classpath = ($testReport.testsuite.properties.property | Where-Object name -eq 'java.class.path').value
$histogram = (Resolve-Path "$env:USERPROFILE/.m2/repository/org/hdrhistogram/HdrHistogram/2.1.12/HdrHistogram-2.1.12.jar").Path
$latencyUtils = (Resolve-Path "$env:USERPROFILE/.m2/repository/org/latencyutils/LatencyUtils/2.0.3/LatencyUtils-2.0.3.jar").Path
$stage = New-Item -ItemType Directory -Force target/root-probe
$lib = New-Item -ItemType Directory -Force (Join-Path $stage.FullName 'lib')
$classes = New-Item -ItemType Directory -Force (Join-Path $stage.FullName 'classes')
$classpath.Split(';') | Where-Object { $_.EndsWith('.jar') -and (Test-Path $_) } |
    ForEach-Object { Copy-Item -LiteralPath $_ -Destination $lib.FullName }
Copy-Item -LiteralPath $histogram,$latencyUtils -Destination $lib.FullName
Copy-Item -LiteralPath src/main/resources/seckill.lua -Destination $classes.FullName
javac -cp "$($lib.FullName)/*" -d $classes.FullName benchmark/RedisPathProbe.java
if ($LASTEXITCODE -ne 0) { throw 'Could not compile the Redis probe' }
