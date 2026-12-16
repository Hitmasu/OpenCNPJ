using System.ComponentModel;
using CNPJExporter.Configuration;
using CNPJExporter.Integrations;
using CNPJExporter.Modules.Receita;
using CNPJExporter.Modules.Receita.Downloaders;
using CNPJExporter.Modules.Receita.Processors;
using CNPJExporter.Processors.Models;
using CNPJExporter.Processors;
using CNPJExporter.Processors.BigQuery;
using CNPJExporter.Utils;
using System.Security.Cryptography;
using System.Text;
using Spectre.Console;
using Spectre.Console.Cli;
using CnoBigQueryParquetExporter = CNPJExporter.Modules.Cno.BigQueryParquetExporter;
using ReceitaBigQueryParquetExporter = CNPJExporter.Modules.Receita.BigQueryParquetExporter;
using RntrcBigQueryParquetExporter = CNPJExporter.Modules.Rntrc.BigQueryParquetExporter;

namespace CNPJExporter.Commands;

public class PipelineSettings : CommandSettings
{
    [CommandOption("--month|-m")]
    [Description("Mês (YYYY-MM). Se omitido, processa o mês atual quando ele já estiver disponível na Receita; sem info.json publicado (ou com --ignore-published-info), processa a competência mais recente disponível.")]
    public string? Month { get; init; }

    [CommandOption("--cleanup-on-success")]
    [Description("Remove artefatos locais do dataset após processamento concluído com sucesso: downloads, CSVs, Parquets, shards do release e temporários")]
    public bool CleanupOnSuccess { get; init; }

    [CommandOption("--release-id")]
    [Description("Identificador do release no storage. Se omitido, o ETL gera um hash curto automaticamente.")]
    public string? ReleaseId { get; init; }

    [CommandOption("--skip-zip")]
    [Description("Não gera nem publica data.zip. Útil para execuções locais de teste/performance.")]
    public bool SkipZip { get; init; }

    [CommandOption("--resume-existing-release")]
    [Description("Reutiliza artefatos locais e remotos já concluídos para o release informado")]
    public bool ResumeExistingRelease { get; init; }

    [CommandOption("--ignore-published-info")]
    [Description("Não lê o info.json publicado e refaz todos os módulos. Use só com o storage vazio.")]
    public bool IgnorePublishedInfo { get; init; }

}

public sealed class PipelineCommand : AsyncCommand<PipelineSettings>
{
    public override async Task<int> ExecuteAsync(CommandContext context, PipelineSettings settings)
    {
        var bigQueryEnabled = ShouldRunBigQuery(
            AppConfig.Current.BigQuery,
            message => AnsiConsole.MarkupLine($"[yellow]{message.EscapeMarkup()}[/]"));

        var totalSteps = 5 + (bigQueryEnabled ? 1 : 0) + (settings.CleanupOnSuccess ? 1 : 0);
        var currentMonth = DatasetPublicationPolicy.GetCurrentMonth();
        var lgpd = LgpdPolicy.LoadDefault();
        var receitaIntegration = new DataIntegration();
        receitaIntegration.Descriptor.Validate();
        var integrations = DataIntegrationRegistry.CreateDefault();
        string? publishedMonth = null;
        var publishedInfo = await LoadPublishedInfoAsync(settings, new PublishedInfoClient());
        var publishedLastUpdated = publishedInfo?.LastUpdated;
        var baseDatasetAlreadyCurrent = false;

        if (publishedInfo is not null && string.IsNullOrWhiteSpace(settings.Month))
        {
            baseDatasetAlreadyCurrent =
                DatasetPublicationPolicy.TryGetPublishedMonth(publishedInfo.ReceitaSourceSnapshotMonth, publishedLastUpdated, out publishedMonth)
                && string.Equals(publishedMonth, currentMonth, StringComparison.Ordinal);

            if (baseDatasetAlreadyCurrent && integrations.Count == 0)
                return NoWork(currentMonth);
        }

        string selectedMonth;
        var receitaChanged = !baseDatasetAlreadyCurrent || !string.IsNullOrWhiteSpace(settings.Month);

        if (receitaChanged)
        {
            AnsiConsole.MarkupLine($"[cyan]1/{totalSteps} Baixando dados da Receita...[/]");
            var downloader = new Downloader(
                AppConfig.Current.Paths.DownloadDir,
                AppConfig.Current.Paths.DataDir,
                AppConfig.Current.Downloader.PublicShareRoot,
                AppConfig.Current.Downloader.ParallelDownloads);
            var availableMonths = await downloader.GetAvailableMonthsAsync();

            if (!DatasetPublicationPolicy.TrySelectMonthToProcess(settings.Month, availableMonths, publishedInfo is not null, out var monthToProcess, out var latestAvailableMonth))
            {
                if (integrations.Count == 0)
                {
                    AnsiConsole.MarkupLine(
                        $"[yellow]ℹ️ Nenhuma base nova para publicar. Último mês disponível na Receita: {latestAvailableMonth}. Mês atual esperado: {currentMonth}[/]");
                    return DatasetPublicationPolicy.NoNewDatasetExitCode;
                }

                monthToProcess = ResolveLocalBaseDatasetKey(publishedMonth, currentMonth);
                receitaChanged = false;
            }

            if (string.IsNullOrWhiteSpace(monthToProcess))
                throw new InvalidOperationException("Não foi possível resolver o mês da Receita para processamento.");

            selectedMonth = receitaChanged
                ? await downloader.DownloadAndExtractAsync(monthToProcess, availableMonths)
                : monthToProcess;
        }
        else
        {
            selectedMonth = ResolveLocalBaseDatasetKey(publishedMonth, currentMonth);
        }

        var releaseId = ResolveReleaseId(settings.ReleaseId, selectedMonth);

        AnsiConsole.MarkupLine($"[grey]Release id:[/] [cyan]{releaseId.EscapeMarkup()}[/]");

        AnsiConsole.MarkupLine($"[cyan]2/{totalSteps} Executando integrações de dados...[/]");
        var integrationStateRoot = Path.Combine(AppConfig.Current.Paths.DataDir, "integrations", "_state");
        var integrationOrchestrator = new DataIntegrationOrchestrator(
            integrations,
            new RcloneDataIntegrationStateStore(integrationStateRoot),
            BuildPublishedIntegrationStates(publishedInfo));
        var integrationSummaries = await integrationOrchestrator.RunAsync(selectedMonth, BuildIntegrationPaths());
        var hasIntegrationPublicationChanges = integrationSummaries.Any(summary => summary.HasPublicationChanges);
        var requiresModuleShardBootstrap = RequiresModuleShardBootstrap(integrationSummaries, publishedInfo);

        if (!receitaChanged
            && !hasIntegrationPublicationChanges
            && !requiresModuleShardBootstrap)
            return NoWork(currentMonth);

        if (!receitaChanged
            && string.IsNullOrWhiteSpace(publishedInfo?.StorageReleaseId))
        {
            throw new InvalidOperationException("Publicação de módulos exige um release base anterior publicado no info.json.");
        }

        using (var ingestor = new ParquetIngestor(selectedMonth))
        {
            if (receitaChanged)
            {
                AnsiConsole.MarkupLine($"[cyan]3/{totalSteps} Convertendo CSVs de {selectedMonth} para Parquet...[/]");
                await ingestor.ConvertCsvsToParquet();
            }
            else
            {
                AnsiConsole.MarkupLine($"[cyan]3/{totalSteps} Base da Receita sem alteração; shards base serão reutilizados do release publicado.[/]");
            }

            if (receitaChanged)
            {
                AnsiConsole.MarkupLine($"[cyan]4/{totalSteps} Gerando shards base e enviando {selectedMonth} para Storage ({releaseId})...[/]");
                await ingestor.ExportAndUploadToStorage(AppConfig.Current.Paths.OutputDir, releaseId);
            }
            else
            {
                AnsiConsole.MarkupLine($"[cyan]4/{totalSteps} Publicando módulos alterados com shards completos ({releaseId})...[/]");
            }

            IShardZipPublisher zipPublisher = settings.SkipZip
                ? new NoopShardZipPublisher()
                : new ShardZipPublisher();

            var moduleShards = await new ModuleShardPublisher(zipPublisher: zipPublisher).PublishAsync(
                releaseId,
                integrationSummaries,
                publishedInfo,
                AppConfig.Current.Paths.OutputDir,
                settings.ResumeExistingRelease);

            var baseZip = receitaChanged
                ? await zipPublisher.PublishBaseAsync(
                    ingestor.DatasetKey ?? selectedMonth,
                    releaseId,
                    AppConfig.Current.Paths.OutputDir)
                : publishedInfo?.BaseZip.ToPublication() ?? ZipArtifactPublication.Missing;

            var releaseInfoStep = 5;
            if (bigQueryEnabled)
            {
                AnsiConsole.MarkupLine($"[cyan]{releaseInfoStep}/{totalSteps} Atualizando BigQuery...[/]");
                if (receitaChanged)
                {
                    var receitaParquetRoot = DatasetPathResolver.GetDatasetPath(
                        AppConfig.Current.Paths.ParquetDir,
                        selectedMonth);
                    await new ReceitaBigQueryParquetExporter(
                        receitaParquetRoot,
                        AppConfig.Current.Shards.PrefixLength,
                        lgpd)
                        .MaterializeAsync(selectedMonth);
                }

                var bigQueryPlan = BigQueryPublicationPlanner.Build(
                    AppConfig.Current.BigQuery,
                    releaseId,
                    await BuildBigQuerySourcesAsync(selectedMonth, receitaChanged, integrationSummaries));
                await new BigQueryPublisher().PublishAsync(bigQueryPlan);
                releaseInfoStep++;
            }

            AnsiConsole.MarkupLine($"[cyan]{releaseInfoStep}/{totalSteps} Gerando e enviando estatística final...[/]");
            var publication = BuildReleaseInfoPublication(
                ingestor,
                selectedMonth,
                receitaIntegration.Descriptor,
                releaseId,
                receitaChanged,
                publishedInfo,
                publishedLastUpdated,
                integrationSummaries,
                moduleShards,
                baseZip);
            await new ReleaseInfoPublisher().PublishAsync(publication, AppConfig.Current.Paths.OutputDir);
            await integrationOrchestrator.PersistStateAsync(integrationSummaries);
        }

        if (settings.CleanupOnSuccess)
        {
            AnsiConsole.MarkupLine($"[cyan]{totalSteps}/{totalSteps} Removendo artefatos locais de {selectedMonth} (inclui Parquet e shards do release)...[/]");
            await LocalArtifactCleaner.CleanupDatasetArtifactsAsync(selectedMonth, releaseId);
            AnsiConsole.MarkupLine($"[green]✓ Artefatos locais de {selectedMonth} removidos[/]");
        }

        AnsiConsole.MarkupLine("[green]✅ Pipeline completo concluído![/]");
        return 0;
    }

    internal static async Task<PublishedInfoSnapshot?> LoadPublishedInfoAsync(
        PipelineSettings settings,
        PublishedInfoClient client)
    {
        return settings.IgnorePublishedInfo ? null : await client.GetPublishedInfoAsync();
    }

    private static int NoWork(string currentMonth)
    {
        AnsiConsole.MarkupLine($"[yellow]ℹ️ A API publicada já está no mês atual ({currentMonth}) e nenhuma integração mudou; nada para fazer.[/]");
        return DatasetPublicationPolicy.NoNewDatasetExitCode;
    }

    internal static bool ShouldRunBigQuery(
        AppConfig.BigQuerySettings settings,
        Action<string> warningSink)
    {
        if (settings.Enabled)
            return true;

        warningSink("BigQuery não habilitado em config.json; atualização/publicação de tabelas no BigQuery será ignorada.");
        return false;
    }

    private static string ResolveLocalBaseDatasetKey(string? publishedMonth, string currentMonth)
    {
        return DatasetPathResolver.ResolveLatestLocalDatasetKey(AppConfig.Current.Paths)
               ?? publishedMonth
               ?? currentMonth;
    }

    private static DataIntegrationPaths BuildIntegrationPaths()
    {
        var paths = AppConfig.Current.Paths;
        return new DataIntegrationPaths(paths.DataDir, paths.ParquetDir, paths.OutputDir, paths.DownloadDir);
    }

    private static async Task<IReadOnlyList<BigQueryParquetSource>> BuildBigQuerySourcesAsync(
        string selectedMonth,
        bool receitaChanged,
        IReadOnlyList<DataIntegrationRunSummary> integrationSummaries)
    {
        var sources = new List<BigQueryParquetSource>();

        if (receitaChanged)
        {
            var receitaParquetRoot = DatasetPathResolver.GetDatasetPath(
                AppConfig.Current.Paths.ParquetDir,
                selectedMonth);
            sources.Add(ReceitaBigQueryParquetExporter.GetSource(receitaParquetRoot));
        }

        foreach (var source in DataIntegrationShardSource.FromRunSummaries(integrationSummaries))
        {
            var parquetPaths = source.EffectiveSegments.Count > 0
                ? source.EffectiveSegments
                    .Select(segment => segment.ParquetGlob)
                    .ToArray()
                : [source.ParquetGlob
                   ?? throw new InvalidOperationException(
                       $"O módulo {source.Key} não informou Parquet.")];
            var bigQuerySource = source.Key switch
            {
                CnoBigQueryParquetExporter.TableName => await new CnoBigQueryParquetExporter(parquetPaths.Single())
                    .MaterializeAsync(),
                RntrcBigQueryParquetExporter.TableName => await new RntrcBigQueryParquetExporter(parquetPaths.Single())
                    .MaterializeAsync(),
                _ => new BigQueryParquetSource(
                    source.Key,
                    await BigQueryParquetCompactor.MaterializeAsync(
                        source.Key,
                        parquetPaths,
                        AppConfig.Current.Paths.ParquetDir,
                        BigQueryParquetCompactor.ResolveSettings(
                            AppConfig.Current)))
            };

            sources.Add(bigQuerySource);
        }

        return sources;
    }

    private static bool RequiresModuleShardBootstrap(
        IReadOnlyList<DataIntegrationRunSummary> integrationSummaries,
        PublishedInfoSnapshot? publishedInfo)
    {
        return DataIntegrationShardSource.FromRunSummaries(integrationSummaries)
            .Any(source => publishedInfo?.ModuleShards.ContainsKey(source.Key) != true);
    }

    private static IReadOnlyDictionary<string, DataIntegrationPublishedState> BuildPublishedIntegrationStates(
        PublishedInfoSnapshot? publishedInfo)
    {
        if (publishedInfo is null)
            return new Dictionary<string, DataIntegrationPublishedState>(StringComparer.Ordinal);

        return publishedInfo.ModuleShards.ToDictionary(
            module => module.Key,
            module => new DataIntegrationPublishedState(
                module.Value.SourceVersion,
                module.Value.UpdatedAt,
                module.Value.SchemaVersion),
            StringComparer.Ordinal);
    }

    private static string ResolveReleaseId(string? requestedReleaseId, string datasetKey)
    {
        if (!string.IsNullOrWhiteSpace(requestedReleaseId))
            return requestedReleaseId.Trim();

        return GenerateReleaseId(datasetKey);
    }

    private static ReleaseInfoPublication BuildReleaseInfoPublication(
        ParquetIngestor ingestor,
        string selectedMonth,
        DataIntegrationDescriptor receitaDescriptor,
        string releaseId,
        bool receitaChanged,
        PublishedInfoSnapshot? publishedInfo,
        string? publishedLastUpdated,
        IReadOnlyList<DataIntegrationRunSummary> integrationSummaries,
        IReadOnlyDictionary<string, ModuleShardPublication> moduleShards,
        ZipArtifactPublication baseZip)
    {
        if (receitaChanged)
        {
            return new ReleaseInfoPublication(
                ingestor.DatasetKey ?? selectedMonth,
                receitaDescriptor.Key,
                ingestor.CountShardRecordsFromIndexesForPublication(AppConfig.Current.Paths.OutputDir, releaseId),
                ingestor.GetShardCountFromFilesystemForPublication(),
                DateTime.UtcNow.ToString("o"),
                AppConfig.Current.Shards.PrefixLength,
                releaseId,
                releaseId,
                baseZip,
                integrationSummaries,
                moduleShards,
                ingestor.DatasetKey ?? selectedMonth);
        }

        var storageReleaseId = publishedInfo?.StorageReleaseId;
        if (string.IsNullOrWhiteSpace(storageReleaseId)
            || publishedInfo?.Total is null
            || publishedInfo.ShardCount is null)
        {
            throw new InvalidOperationException("Publicação de módulos exige total, shard_count e release base anterior no info.json.");
        }

        // Release só de módulos reaproveita a base publicada: selectedMonth aqui é só a pasta local
        // ou o mês corrente, então a competência vem do info.json anterior.
        return new ReleaseInfoPublication(
            ingestor.DatasetKey ?? selectedMonth,
            receitaDescriptor.Key,
            publishedInfo.Total.Value,
            publishedInfo.ShardCount.Value,
            publishedLastUpdated ?? DateTime.UtcNow.ToString("o"),
            AppConfig.Current.Shards.PrefixLength,
            storageReleaseId,
            releaseId,
            baseZip,
            integrationSummaries,
            moduleShards,
            publishedInfo.ReceitaSourceSnapshotMonth);
    }

    private static string GenerateReleaseId(string datasetKey)
    {
        var seed = $"{datasetKey}|{DateTimeOffset.UtcNow:O}|{Guid.NewGuid():N}";
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(seed));
        return Convert.ToHexString(bytes).ToLowerInvariant()[..16];
    }
}
