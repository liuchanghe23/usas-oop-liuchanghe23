param(
    [string]$PlantUmlJar = (Join-Path $PSScriptRoot '..\..\.local\uml-tools\plantuml-1.2025.2.jar'),
    [string]$Java = 'java'
)

$ErrorActionPreference = 'Stop'
if (-not (Test-Path -LiteralPath $PlantUmlJar -PathType Leaf)) {
    throw "PlantUML jar not found: $PlantUmlJar. See README.md for tool requirements."
}
$diagramSources = @(Get-ChildItem -LiteralPath $PSScriptRoot -Filter '0*.puml' | Sort-Object Name | ForEach-Object { $_.FullName })
if ($diagramSources.Count -eq 0) { throw 'No numbered UML sources found.' }

& $Java '-Dfile.encoding=UTF-8' '-DPLANTUML_LIMIT_SIZE=8192' -jar $PlantUmlJar -charset UTF-8 -checkonly @diagramSources
if ($LASTEXITCODE -ne 0) { throw 'UML syntax validation failed.' }
foreach ($diagramFormat in @('svg', 'png')) {
    & $Java '-Dfile.encoding=UTF-8' '-DPLANTUML_LIMIT_SIZE=8192' -jar $PlantUmlJar -charset UTF-8 "-t$diagramFormat" -o rendered @diagramSources
    if ($LASTEXITCODE -ne 0) { throw "UML $diagramFormat rendering failed." }
    foreach ($diagramSource in $diagramSources) {
        $diagramTarget = Join-Path $PSScriptRoot ("rendered/" + [IO.Path]::GetFileNameWithoutExtension($diagramSource) + ".$diagramFormat")
        if (-not (Test-Path -LiteralPath $diagramTarget -PathType Leaf)) { throw "Missing image: $diagramTarget" }
    }
}
Write-Output "Rendered $($diagramSources.Count) diagrams as SVG and PNG."
