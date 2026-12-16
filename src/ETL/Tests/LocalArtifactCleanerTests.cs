using CNPJExporter.Configuration;
using CNPJExporter.Utils;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace ETL.Tests;

[TestClass]
public sealed class LocalArtifactCleanerTests
{
    [TestMethod]
    public async Task CleanupDatasetArtifactsAsync_ShouldRemove_InputDirectories_Parquet_AndPublishedRelease_KeepSmallArtifacts()
    {
        var root = Path.Combine(Path.GetTempPath(), $"opencnpj-cleanup-{Guid.NewGuid():N}");
        var processorDir = Path.Combine(root, "processor");
        Directory.CreateDirectory(processorDir);

        var configPath = Path.Combine(root, "config.json");
        var datasetKey = "2026-03";
        var releaseId = "23d6eadf2a582b96";

        try
        {
            var downloadDir = Path.Combine(processorDir, "downloads", datasetKey);
            var dataDir = Path.Combine(processorDir, "extracted_data", datasetKey);
            var parquetDir = Path.Combine(processorDir, "parquet_data", datasetKey);
            var outputDir = Path.Combine(processorDir, "cnpj_shards", datasetKey);
            var releaseDir = Path.Combine(outputDir, "releases", releaseId);
            var releaseShardDir = Path.Combine(releaseDir, "shards");
            var integrationInputDir = Path.Combine(processorDir, "extracted_data", "integrations", "cno");
            var integrationStateDir = Path.Combine(processorDir, "extracted_data", "integrations", "_state");
            var integrationParquetDir = Path.Combine(processorDir, "parquet_data", "integrations", "cno");
            var tempDir = Path.Combine(processorDir, "temp");
            var hashCacheDir = Path.Combine(processorDir, "hash_cache");
            var duckDbPath = Path.Combine(processorDir, "cnpj.duckdb");
            var workerAssetsDir = Path.Combine(root, "worker-assets");

            foreach (var directory in new[] { downloadDir, dataDir, parquetDir, releaseShardDir, integrationInputDir, integrationStateDir, integrationParquetDir, tempDir, hashCacheDir, workerAssetsDir })
            {
                Directory.CreateDirectory(directory);
                await File.WriteAllTextAsync(Path.Combine(directory, "marker.txt"), "x");
            }

            await File.WriteAllTextAsync(Path.Combine(releaseShardDir, "003.ndjson"), "{}");
            await File.WriteAllTextAsync(Path.Combine(releaseShardDir, "003.index.bin"), "oci1");
            await File.WriteAllTextAsync(Path.Combine(releaseDir, "info.json"), "{}");
            await File.WriteAllTextAsync(duckDbPath, "db");

            await File.WriteAllTextAsync(
                configPath,
                $$"""
                {
                  "Paths": {
                    "DownloadDir": "{{Path.Combine(processorDir, "downloads").Replace("\\", "\\\\")}}",
                    "DataDir": "{{Path.Combine(processorDir, "extracted_data").Replace("\\", "\\\\")}}",
                    "ParquetDir": "{{Path.Combine(processorDir, "parquet_data").Replace("\\", "\\\\")}}",
                    "OutputDir": "{{Path.Combine(processorDir, "cnpj_shards").Replace("\\", "\\\\")}}"
                  },
                  "DuckDb": {
                    "UseInMemory": false
                  }
                }
                """);

            AppConfig.Load(configPath);

            var originalCwd = Environment.CurrentDirectory;
            Environment.CurrentDirectory = processorDir;
            try
            {
                await LocalArtifactCleaner.CleanupDatasetArtifactsAsync(datasetKey, releaseId);
            }
            finally
            {
                Environment.CurrentDirectory = originalCwd;
            }

            Assert.IsFalse(Directory.Exists(downloadDir));
            Assert.IsFalse(Directory.Exists(dataDir));
            Assert.IsFalse(Directory.Exists(parquetDir), "Parquet é reproduzível a partir do download; não pode ocupar disco depois do release publicado.");
            Assert.IsFalse(Directory.Exists(releaseDir), "Shards locais do release já foram enviados ao storage e não podem sobrar em work/.");
            Assert.IsTrue(Directory.Exists(outputDir), "O diretório do dataset permanece, só sem os artefatos pesados.");
            Assert.IsFalse(Directory.Exists(integrationInputDir), "Insumos locais de módulos devem ser removidos após gerar os Parquets.");
            Assert.IsTrue(Directory.Exists(integrationStateDir), "Estado local da hashtable pode ser preservado; a fonte de verdade é o Rclone.");
            Assert.IsTrue(Directory.Exists(integrationParquetDir), "Parquet de módulos deve ser preservado para recomposição incremental dos shards.");
            Assert.IsFalse(Directory.Exists(tempDir));
            Assert.IsTrue(Directory.Exists(hashCacheDir), "Hashtables locais não devem ser removidas pelo cleanup de insumos.");
            Assert.IsFalse(File.Exists(duckDbPath));
            Assert.IsTrue(Directory.Exists(workerAssetsDir), "Assets do Worker não devem ser apagados pelo cleanup.");
        }
        finally
        {
            if (Directory.Exists(root))
                Directory.Delete(root, true);
        }
    }

    [DataTestMethod]
    [DataRow("..")]
    [DataRow(".")]
    [DataRow("../escape")]
    [DataRow("../../files")]
    [DataRow("a/..")]
    [DataRow("a/../../..")]
    public async Task CleanupDatasetArtifactsAsync_ShouldRejectReleaseIdThatEscapesReleasesDir(string releaseId)
    {
        var root = Path.Combine(Path.GetTempPath(), $"opencnpj-cleanup-{Guid.NewGuid():N}");
        Directory.CreateDirectory(root);
        var configPath = Path.Combine(root, "config.json");

        try
        {
            await File.WriteAllTextAsync(
                configPath,
                $$"""
                {
                  "Paths": {
                    "DownloadDir": "{{Path.Combine(root, "downloads").Replace("\\", "\\\\")}}",
                    "DataDir": "{{Path.Combine(root, "extracted_data").Replace("\\", "\\\\")}}",
                    "ParquetDir": "{{Path.Combine(root, "parquet_data").Replace("\\", "\\\\")}}",
                    "OutputDir": "{{Path.Combine(root, "cnpj_shards").Replace("\\", "\\\\")}}"
                  }
                }
                """);

            AppConfig.Load(configPath);

            await Assert.ThrowsExceptionAsync<ArgumentException>(
                () => LocalArtifactCleaner.CleanupDatasetArtifactsAsync("2026-03", releaseId));
        }
        finally
        {
            if (Directory.Exists(root))
                Directory.Delete(root, true);
        }
    }

    [DataTestMethod]
    [DataRow("hotfix 1")]
    [DataRow("a/b")]
    [DataRow("23d6eadf2a582b96")]
    public async Task CleanupDatasetArtifactsAsync_ShouldAcceptAnyReleaseIdInsideReleasesDir(string releaseId)
    {
        var root = Path.Combine(Path.GetTempPath(), $"opencnpj-cleanup-{Guid.NewGuid():N}");
        Directory.CreateDirectory(root);
        var configPath = Path.Combine(root, "config.json");

        try
        {
            var outputDir = Path.Combine(root, "cnpj_shards", "2026-03");
            var releaseShardDir = Path.Combine(outputDir, "releases", releaseId, "shards");
            Directory.CreateDirectory(releaseShardDir);
            await File.WriteAllTextAsync(Path.Combine(releaseShardDir, "003.ndjson"), "{}");

            await File.WriteAllTextAsync(
                configPath,
                $$"""
                {
                  "Paths": {
                    "DownloadDir": "{{Path.Combine(root, "downloads").Replace("\\", "\\\\")}}",
                    "DataDir": "{{Path.Combine(root, "extracted_data").Replace("\\", "\\\\")}}",
                    "ParquetDir": "{{Path.Combine(root, "parquet_data").Replace("\\", "\\\\")}}",
                    "OutputDir": "{{Path.Combine(root, "cnpj_shards").Replace("\\", "\\\\")}}"
                  }
                }
                """);

            AppConfig.Load(configPath);

            var originalCwd = Environment.CurrentDirectory;
            Environment.CurrentDirectory = root;
            try
            {
                await LocalArtifactCleaner.CleanupDatasetArtifactsAsync("2026-03", releaseId);
            }
            finally
            {
                Environment.CurrentDirectory = originalCwd;
            }

            Assert.IsFalse(Directory.Exists(Path.Combine(outputDir, "releases", releaseId)));
            Assert.IsTrue(Directory.Exists(Path.Combine(outputDir, "releases")), "O diretório releases/ do dataset permanece.");
        }
        finally
        {
            if (Directory.Exists(root))
                Directory.Delete(root, true);
        }
    }
}
