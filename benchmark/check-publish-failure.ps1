$ErrorActionPreference = 'Stop'
$app = 'http://127.0.0.1:18081/voucher-order'
$voucher = '9000000001'
$user = '95000001'
$diagnostic = Invoke-RestMethod "$app/bench/root-rabbit"
$auth = 'Basic ' + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('benchmark:benchmark'))
$headers = @{ Authorization = $auth }
$connections = Invoke-RestMethod -Headers $headers 'http://127.0.0.1:15674/api/connections'
$connection = @($connections | Where-Object vhost -eq 'hmdp_bench')
if ($connection.Count -ne 1 -or $connection[0].channel_max -ne 1) {
    throw 'Start the isolated JVM with the one-channel fixture first'
}
for ($attempt = 0; $attempt -lt 5; $attempt++) {
    $reset = Invoke-RestMethod -Method Post "$app/bench/reset?consume=true&stock=2"
    if ($reset.success -ne $false) { break }
    Start-Sleep -Milliseconds 400
}
if ($reset.success -eq $false) { throw 'Unable to prepare isolated inventory' }
$identity = @{ 'X-Benchmark-User' = $user }
$first = Invoke-RestMethod -Method Post -Headers $identity "$app/seckill/$voucher"
$repeat = Invoke-RestMethod -Method Post -Headers $identity "$app/seckill/$voucher"
$after = Invoke-RestMethod "$app/bench/root-rabbit"
$redisStock = docker compose -f benchmark/compose.yaml exec -T redis redis-cli GET "seckill:stock:$voucher"
if ($LASTEXITCODE -ne 0) { throw 'Could not read Redis stock' }
$buyerMarked = docker compose -f benchmark/compose.yaml exec -T redis redis-cli SISMEMBER "seckill:order:$voucher" $user
if ($LASTEXITCODE -ne 0) { throw 'Could not read Redis purchase mark' }
$sql = "SELECT CONCAT(stock, ':', (SELECT COUNT(*) FROM tb_voucher_order WHERE voucher_id=$voucher AND user_id=$user)) FROM tb_seckill_voucher WHERE voucher_id=$voucher"
$mysql = docker compose -f benchmark/compose.yaml exec -T -e MYSQL_PWD=benchmark mysql mysql -uroot --batch --skip-column-names hmdp_bench -e $sql
if ($LASTEXITCODE -ne 0) { throw 'Could not verify order in MySQL' }
$summary = [PSCustomObject]@{
    channelMax = $connection[0].channel_max
    firstRequest = $first
    retry = $repeat
    redisStockBefore = 2
    redisStockAfter = [int]$redisStock
    redisBuyerMarked = [int]$buyerMarked
    mysqlStockAndOrderCount = $mysql
    channelMaxErrorsDelta = $after.channelMaxErrors - $diagnostic.channelMaxErrors
}
$summary | ConvertTo-Json -Depth 4 | Set-Content -Encoding utf8 target/root-rabbit-compensation.json
$summary
if ($first.success -ne $false -or $repeat.success -ne $false -or $summary.channelMaxErrorsDelta -ne 1 -or
    $redisStock -ne '1' -or $buyerMarked -ne '1' -or $mysql -ne '2:0') {
    throw 'The one-channel fixture did not reproduce the expected state'
}
