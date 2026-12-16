using CNPJExporter.Configuration;

namespace CNPJExporter.Utils;

public static class LocalArtifactCleaner
{
    /// <summary>
    /// Remove os artefatos locais pesados do dataset (downloads, CSVs, Parquets e shards do release
    /// publicado). O release remoto já é a fonte de verdade, então nada disso é necessário depois do
    /// upload confirmado: com <c>--resume-existing-release</c> a próxima execução baixa de novo.
    /// </summary>
    public static async Task CleanupDatasetArtifactsAsync(string datasetKey, string releaseId)
    {
        if (!DatasetPathResolver.IsDatasetKey(datasetKey))
            throw new ArgumentException("Dataset inválido para cleanup.", nameof(datasetKey));

        if (string.IsNullOrWhiteSpace(releaseId))
            throw new ArgumentException("Release inválido para cleanup.", nameof(releaseId));

        var paths = AppConfig.Current.Paths;
        var datasetDirectories = new[]
        {
            DatasetPathResolver.GetDatasetPath(paths.DownloadDir, datasetKey),
            DatasetPathResolver.GetDatasetPath(paths.DataDir, datasetKey),
            DatasetPathResolver.GetDatasetPath(paths.ParquetDir, datasetKey),
            ResolveReleaseDirectory(paths.OutputDir, datasetKey, releaseId)
        };

        foreach (var directory in datasetDirectories.Distinct(StringComparer.Ordinal))
        {
            await DirectoryUtils.DeleteDirectoryIfExistsAsync(directory);
        }

        await CleanupIntegrationInputArtifactsAsync(paths.DataDir);

        if (!AppConfig.Current.DuckDb.UseInMemory)
        {
            var duckDbPath = Path.GetFullPath("cnpj.duckdb");
            if (File.Exists(duckDbPath))
                File.Delete(duckDbPath);
        }

        await DirectoryUtils.DeleteDirectoryIfExistsAsync(Path.GetFullPath("temp"));
    }

    // O release id vem de --release-id sem validação no publisher: recusar só o que escapa de
    // releases/ evita que uma chamada manual apague fora do dataset, sem rejeitar ids legítimos.
    private static string ResolveReleaseDirectory(string outputRootDir, string datasetKey, string releaseId)
    {
        var releasesRoot = Path.GetFullPath(Path.Combine(
            DatasetPathResolver.GetDatasetPath(outputRootDir, datasetKey),
            "releases"));
        var releaseDirectory = Path.GetFullPath(Path.Combine(releasesRoot, releaseId.Trim('/')));
        var relativePath = Path.GetRelativePath(releasesRoot, releaseDirectory);

        // Só um subdiretório real de releases/ pode ser apagado: ".", "..", "a/.." e caminhos
        // absolutos caem fora, então um --release-id manual não alcança nada além do próprio release.
        if (relativePath == "."
            || relativePath == ".."
            || relativePath.StartsWith($"..{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
            || Path.IsPathRooted(relativePath))
        {
            throw new ArgumentException("Release inválido para cleanup.", nameof(releaseId));
        }

        return releaseDirectory;
    }

    private static async Task CleanupIntegrationInputArtifactsAsync(string dataDir)
    {
        var integrationsDir = Path.Combine(dataDir, "integrations");
        if (!Directory.Exists(integrationsDir))
            return;

        foreach (var directory in Directory.EnumerateDirectories(integrationsDir))
        {
            if (string.Equals(Path.GetFileName(directory), "_state", StringComparison.Ordinal))
                continue;

            await DirectoryUtils.DeleteDirectoryIfExistsAsync(directory);
        }

        foreach (var file in Directory.EnumerateFiles(integrationsDir))
        {
            File.Delete(file);
        }
    }
}
