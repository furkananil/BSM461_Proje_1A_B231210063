# BSM461 - Sablon 2 deneyleri (Windows PowerShell). Deponun kokunde calistirin:
#   powershell -ExecutionPolicy Bypass -File .\deneyler.ps1 -Adim olcum
# Adimlar (sirasiyla): toplu, olcum, delta, akis, kirilma, servis   (ya da: hepsi)
# Butun ciktilar kanit\ altina yazilir. Bash karsiliklari README'de.
param([Parameter(Mandatory=$true)][string]$Adim, [string]$Grup = "B231210063")
$ErrorActionPreference = "Continue"
$Z = Get-Date -Format "yyyyMMdd-HHmmss"
New-Item -ItemType Directory -Force -Path kanit\akis, kanit\batch, kanit\kirilma-deneyi | Out-Null

function Spark([string]$cmd, [string]$log) {
    Write-Host ">> spark: $cmd  (log: $log)" -ForegroundColor Cyan
    docker compose exec -T spark bash -c "$cmd > /kit/$log 2>&1; echo CIKIS=`$? >> /kit/$log"
    Get-Content $log -Tail 25
}
function SparkArkada([string]$cmd, [string]$log) {
    Write-Host ">> spark (arka plan): $cmd  (log: $log)" -ForegroundColor Cyan
    docker compose exec -d spark bash -c "$cmd > /kit/$log 2>&1"
}
function Bekle-Log([string]$log, [string]$ifade, [int]$sn = 300) {
    for ($i = 0; $i -lt $sn; $i += 3) {
        if ((Test-Path $log) -and (Select-String -Path $log -Pattern $ifade -Quiet)) { return $true }
        Start-Sleep 3
    }
    Write-Host "!! $log icinde '$ifade' $sn sn icinde gorulmedi" -ForegroundColor Red; return $false
}
function Bekle-Bitis([string]$desen, [int]$sn = 600) {
    for ($i = 0; $i -lt $sn; $i += 5) {
        docker compose exec -T spark pgrep -f $desen | Out-Null
        if ($LASTEXITCODE -ne 0) { return }
        Start-Sleep 5
    }
}
function Uretici([string]$ek, [string]$log) {
    Write-Host ">> uretici: $ek  (log: $log)" -ForegroundColor Yellow
    docker compose exec -T araclar bash -c "python -u araclar/uretici.py --grup $Grup --sablon satis $ek > /kit/$log 2>&1"
    Get-Content $log -Tail 3
}
function Gonderilen([string]$log) {
    $m = Select-String -Path $log -Pattern "toplam ([\d\.]+) olay" | Select-Object -Last 1
    if ($m) { return [int]($m.Matches[0].Groups[1].Value -replace '\.', '') } else { return 0 }
}
function AkisDeneyi([string]$etiket, [string]$wm, [string]$uretEk, [int]$uretSure = 120) {
    $jl = "kanit/akis/$etiket-spark.log"
    SparkArkada "spark-submit is/akis_satis.py --etiket $etiket --watermark '$wm' --sure-sn $($uretSure + 90)" $jl
    if (-not (Bekle-Log $jl "AKIS_BASLADI" 300)) { return }
    Start-Sleep 15
    Uretici "--hiz 50 --sure $uretSure $uretEk" "kanit/akis/$etiket-uretici.log"
    Bekle-Bitis "akis_satis.py --etiket $etiket" 300
    $n = Gonderilen "kanit/akis/$etiket-uretici.log"
    Spark "spark-submit is/akis_dogrula.py --etiket $etiket --gonderilen $n" "kanit/akis/$etiket-dogrula-spark.log"
}
function Gateway {
    docker compose --profile servis --profile pano up -d | Out-Null
    docker compose exec -d araclar bash -c "pkill -f servis_sink_gateway.py; python -u araclar/servis_sink_gateway.py > /kit/kanit/akis/gateway.log 2>&1"
    Start-Sleep 5
}

if ($Adim -in "toplu", "hepsi") {
    # Toplu hat (Z5): ham -> karantina/Silver/Gold (Delta). Ortak tablolara yeni surum yazar (Z7 gecmisi).
    Spark "spark-submit is/toplu_is.py --input toplu" "kanit/batch/toplu-$Z.log"
}
if ($Adim -in "olcum", "hepsi") {
    # Z2/Z3/Z4/Z5/Z10 olcumleri. Son 150 sn Spark UI acik kalir: http://localhost:4040
    # O sirada Jobs, Stages ve bir asamanin "Summary Metrics" ekranini kanit\spark-ui-*.png olarak kaydedin.
    Spark "spark-submit is/olcum_toplu.py --ui-bekle 150" "kanit/batch/olcum-$Z.log"
}
if ($Adim -in "delta", "hepsi") {
    Spark "spark-submit is/delta_deney.py --mod hazirla" "kanit/batch/delta-hazirla-$Z.log"
    foreach ($m in "delta", "parquet") {
        $log = "kanit/batch/delta-kesme-$m-$Z.log"
        SparkArkada "spark-submit is/delta_deney.py --mod yaz-$m" $log
        if (Bekle-Log $log "YAZMA_BASLADI" 300) {
            Start-Sleep 12
            Write-Host ">> yazma yarida kesiliyor (kill -9)" -ForegroundColor Red
            docker compose exec -T spark pkill -9 -f "delta_deney.py --mod yaz-$m"
            Add-Content $log "KESILDI $(Get-Date -Format HH:mm:ss) (pkill -9)"
        }
        Start-Sleep 5
    }
    Spark "spark-submit is/delta_deney.py --mod incele" "kanit/batch/delta-incele-$Z.log"
}
if ($Adim -in "akis", "hepsi") {
    Gateway
    # Konu tasarimi (Z8): 3 bolum, anahtar urun_id (uretici anahtari)
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar 2>$null
    Start-Sleep 5
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 3 --replication-factor 1
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic satislar | Out-File -Encoding utf8 kanit/akis/konu-tanimi.txt
    # Watermark deneyi: 35 dk (senaryo) / 1 dk  x  kart orani (%5) / %30 gec veri
    AkisDeneyi "wm35-kart"  "35 minutes" ""
    AkisDeneyi "wm35-gec30" "35 minutes" "--gec-orani 0.3"
    AkisDeneyi "wm1-kart"   "1 minute"   ""
    AkisDeneyi "wm1-gec30"  "1 minute"   "--gec-orani 0.3"
    # Yeniden baslatma deneyi: is yarida kill -9, ayni checkpoint ile yeniden baslar
    $e = "yeniden"; $jl = "kanit/akis/$e-spark-1.log"
    SparkArkada "spark-submit is/akis_satis.py --etiket $e" $jl
    if (Bekle-Log $jl "AKIS_BASLADI" 300) {
        Start-Sleep 15
        $uj = Start-Job -ScriptBlock { param($d, $g) Set-Location $d
            docker compose exec -T araclar bash -c "python -u araclar/uretici.py --grup $g --sablon satis --hiz 50 --sure 180 > /kit/kanit/akis/yeniden-uretici.log 2>&1" } -ArgumentList (Get-Location).Path, $Grup
        Start-Sleep 60
        Write-Host ">> akis isi kill -9" -ForegroundColor Red
        docker compose exec -T spark pkill -9 -f "akis_satis.py --etiket $e"
        Add-Content kanit/akis/yeniden-olaylar.txt "kill -9: $(Get-Date -Format HH:mm:ss)"
        Start-Sleep 20
        SparkArkada "spark-submit is/akis_satis.py --etiket $e --sure-sn 220" "kanit/akis/$e-spark-2.log"
        Add-Content kanit/akis/yeniden-olaylar.txt "yeniden baslatma: $(Get-Date -Format HH:mm:ss)"
        Wait-Job $uj | Out-Null; Receive-Job $uj
        Bekle-Bitis "akis_satis.py --etiket $e" 400
        $n = Gonderilen "kanit/akis/yeniden-uretici.log"
        Spark "spark-submit is/akis_dogrula.py --etiket $e --gonderilen $n" "kanit/akis/$e-dogrula-spark.log"
    }
}
if ($Adim -in "servis", "hepsi") {
    # Z6/Z9: uzun calisan ana akis (pano icin) + servis olcumu
    Gateway
    $jl = "kanit/akis/ana-spark.log"
    SparkArkada "spark-submit is/akis_satis.py --etiket ana --sure-sn 420" $jl
    if (Bekle-Log $jl "AKIS_BASLADI" 300) {
        Start-Sleep 15
        Uretici "--hiz 50 --sure 360" "kanit/akis/ana-uretici.log"
        Bekle-Bitis "akis_satis.py --etiket ana" 200
        docker compose exec -T araclar bash -c "python -u araclar/servis_olcum.py --etiket ana > /kit/kanit/servis-olcum.log 2>&1"
        Get-Content kanit/servis-olcum.log -Tail 12
        Write-Host "Kibana: http://localhost:5601 -> pano ekran goruntusunu kanit\pano.png olarak kaydedin" -ForegroundColor Green
    }
}
if ($Adim -in "kirilma", "hepsi") {
    Gateway
    # K1: Kafka dugumu durur (akis + uretici calisirken)
    $e = "k-kafka"; $jl = "kanit/kirilma-deneyi/$e-spark.log"
    SparkArkada "spark-submit is/akis_satis.py --etiket $e --sure-sn 330" $jl
    if (Bekle-Log $jl "AKIS_BASLADI" 300) {
        Start-Sleep 15
        $uj = Start-Job -ScriptBlock { param($d, $g) Set-Location $d
            docker compose exec -T araclar bash -c "python -u araclar/uretici.py --grup $g --sablon satis --hiz 50 --sure 180 > /kit/kanit/kirilma-deneyi/k-kafka-uretici.log 2>&1" } -ArgumentList (Get-Location).Path, $Grup
        Start-Sleep 60
        Add-Content kanit/kirilma-deneyi/k-kafka-olaylar.txt "kafka stop: $(Get-Date -Format HH:mm:ss)"
        docker compose stop kafka
        Start-Sleep 60
        docker compose start kafka
        Add-Content kanit/kirilma-deneyi/k-kafka-olaylar.txt "kafka start: $(Get-Date -Format HH:mm:ss)"
        Wait-Job $uj | Out-Null
        Bekle-Bitis "akis_satis.py --etiket $e" 400
        $n = Gonderilen "kanit/kirilma-deneyi/k-kafka-uretici.log"
        Spark "spark-submit is/akis_dogrula.py --etiket $e --gonderilen $n" "kanit/kirilma-deneyi/$e-dogrula-spark.log"
    }
    # K2: tepe yuk = ortalama 40 x 8 = 320 olay/s
    $e = "k-tepe"; $jl = "kanit/kirilma-deneyi/$e-spark.log"
    SparkArkada "spark-submit is/akis_satis.py --etiket $e --sure-sn 200" $jl
    if (Bekle-Log $jl "AKIS_BASLADI" 300) {
        Start-Sleep 15
        Uretici "--hiz 320 --sure 120" "kanit/kirilma-deneyi/$e-uretici.log"
        Bekle-Bitis "akis_satis.py --etiket $e" 300
        $n = Gonderilen "kanit/kirilma-deneyi/$e-uretici.log"
        Spark "spark-submit is/akis_dogrula.py --etiket $e --gonderilen $n" "kanit/kirilma-deneyi/$e-dogrula-spark.log"
    }
}
Write-Host "Bitti: $Adim" -ForegroundColor Green
