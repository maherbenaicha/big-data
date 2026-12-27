# Régénère les PDF après une modification de rapport.html ou questions-reponses.html
$edge = "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
foreach ($f in @{"rapport" = "Rapport_BigData"; "questions-reponses" = "Questions_Reponses_Soutenance"}.GetEnumerator()) {
    $html = "file:///" + ("$PSScriptRoot\$($f.Key).html" -replace "\\", "/")
    $pdf = Join-Path (Split-Path $PSScriptRoot) "$($f.Value).pdf"
    $profil = Join-Path $env:TEMP "edge-pdf"
    Start-Process $edge -Wait -ArgumentList "--headless=new", "--disable-gpu", "--user-data-dir=`"$profil`"", "--no-pdf-header-footer", "--print-to-pdf=`"$pdf`"", "`"$html`""
    Get-Item $pdf | Select-Object Name, Length
}
