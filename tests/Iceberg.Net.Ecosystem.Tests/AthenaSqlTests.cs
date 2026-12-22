using Amazon;
using Amazon.Athena;
using Amazon.Athena.Model;
using Amazon.Runtime;
using Iceberg.Net.Athena;
using Iceberg.Net.Partitioning;
using Iceberg.Net.Types;

namespace Iceberg.Net.Ecosystem.Tests;

/// <summary>
/// Athena SQL generation, and the query runner against an overridden SDK client. Real Athena runs are the AWS-only
/// <c>AthenaTests</c> in the regression suite (skipped without an AWS target).
/// </summary>
public sealed class AthenaSqlTests
{
    private static readonly AthenaTable Events = new("analytics", "events");

    private static readonly Schema Schema = new(0,
    [
        NestedField.Require(1, "id", PrimitiveType.Long),
        NestedField.Optional(2, "name", PrimitiveType.String, "display name"),
        NestedField.Optional(3, "event_ts", PrimitiveType.Timestamp),
        NestedField.Optional(4, "amount", new DecimalType(38, 2)),
        NestedField.Optional(5, "tags", new ListType(8, PrimitiveType.String, false)),
        NestedField.Optional(6, "attrs", new MapType(9, PrimitiveType.String, 10, PrimitiveType.Int, false)),
        NestedField.Optional(7, "loc", new StructType(NestedField.Optional(11, "lat", PrimitiveType.Double), NestedField.Optional(12, "lon", PrimitiveType.Double))),
    ]);

    [Fact]
    public void Identifiers_and_literals_are_quoted_for_trino_and_hive()
    {
        Assert.Equal("\"analytics\".\"events\"", Events.Dml);
        Assert.Equal("\"AwsDataCatalog\".\"analytics\".\"events\"", (Events with { Catalog = "AwsDataCatalog" }).Dml);
        Assert.Equal("`analytics`.`events`", Events.Ddl);
        Assert.Equal("\"we\"\"ird\"", AthenaSql.Identifier("we\"ird"));
        Assert.Equal("'it''s'", AthenaSql.String("it's"));
        Assert.Throws<ArgumentException>(() => AthenaSql.DdlIdentifier("a`b"));
        Assert.Throws<ArgumentException>(() => AthenaSql.DdlString("s3://b/it's"));
        Assert.Throws<ArgumentException>(() => AthenaSql.DdlString(@"a\b"));
    }

    [Fact]
    public void Create_table_from_an_iceberg_schema_and_partition_spec()
    {
        var spec = PartitionSpec.BuilderFor(Schema).Day("event_ts").Bucket("id", 16).Truncate("name", 4).Build();
        var sql = AthenaSql.CreateTable(Events, Schema, "s3://lake/analytics/events", spec, new AthenaIcebergProperties
        {
            VacuumMaxSnapshotAgeSeconds = 86400,
            OptimizeRewriteDeleteFileThreshold = 10,
            WriteCompression = "zstd",
        });
        Assert.Equal("""
            CREATE TABLE `analytics`.`events` (
              `id` bigint,
              `name` string COMMENT 'display name',
              `event_ts` timestamp,
              `amount` decimal(38,2),
              `tags` array<string>,
              `attrs` map<string,int>,
              `loc` struct<lat:double,lon:double>)
            PARTITIONED BY (day(`event_ts`), bucket(16, `id`), truncate(4, `name`))
            LOCATION 's3://lake/analytics/events'
            TBLPROPERTIES ('table_type'='ICEBERG', 'optimize_rewrite_delete_file_threshold'='10', 'vacuum_max_snapshot_age_seconds'='86400', 'write_compression'='zstd')
            """.ReplaceLineEndings("\n"), sql);
    }

    [Fact]
    public void Types_athena_cannot_declare_are_refused()
    {
        foreach (var type in new IcebergType[] { PrimitiveType.TimestampTz, PrimitiveType.Uuid, PrimitiveType.Time, new FixedType(16), PrimitiveType.TimestampNs })
            Assert.Throws<NotSupportedException>(() => AthenaSql.DdlType(type));
        Assert.Equal("CREATE TABLE IF NOT EXISTS `analytics`.`events` (\n  `id` bigint)\nLOCATION 's3://x/'\nTBLPROPERTIES ('table_type'='ICEBERG')",
            AthenaSql.CreateTable(Events, new Schema(0, [NestedField.Require(1, "id", PrimitiveType.Long)]), "s3://x/", ifNotExists: true));
    }

    [Fact]
    public void Maintenance_statements()
    {
        Assert.Equal("OPTIMIZE \"analytics\".\"events\" REWRITE DATA USING BIN_PACK", AthenaSql.Optimize(Events));
        Assert.Equal("OPTIMIZE \"analytics\".\"events\" REWRITE DATA USING BIN_PACK WHERE event_date >= DATE '2026-10-01'",
            AthenaSql.Optimize(Events, "event_date >= DATE '2026-10-01'"));
        Assert.Equal("VACUUM \"analytics\".\"events\"", AthenaSql.Vacuum(Events));
        Assert.Equal("ALTER TABLE `analytics`.`events` SET TBLPROPERTIES ('vacuum_max_snapshot_age_seconds'='259200', 'vacuum_min_snapshots_to_keep'='3')",
            AthenaSql.SetTableProperties(Events, new AthenaIcebergProperties { VacuumMaxSnapshotAgeSeconds = 259200, VacuumMinSnapshotsToKeep = 3 }));
        Assert.Equal("ALTER TABLE `analytics`.`events` UNSET TBLPROPERTIES ('write_compression')", AthenaSql.UnsetTableProperties(Events, ["write_compression"]));
        Assert.Throws<ArgumentException>(() => AthenaSql.SetTableProperties(Events, new Dictionary<string, string>()));
    }

    [Fact]
    public void Time_travel_and_metadata_tables()
    {
        Assert.Equal("SELECT * FROM \"analytics\".\"events\" FOR TIMESTAMP AS OF TIMESTAMP '2026-10-01 11:00:00.000000 UTC'",
            AthenaSql.Select(Events, timeTravel: AthenaSql.AsOf(new DateTimeOffset(2026, 10, 1, 12, 0, 0, TimeSpan.FromHours(1)))));
        Assert.Equal("SELECT \"id\", \"name\" FROM \"analytics\".\"events\" FOR VERSION AS OF 949530903748831860 WHERE id > 5",
            AthenaSql.Select(Events, ["id", "name"], AthenaSql.AsOfVersion(949530903748831860), "id > 5"));
        Assert.Equal("\"analytics\".\"events$snapshots\"", AthenaSql.MetadataTable(Events, "snapshots"));
        Assert.Throws<ArgumentException>(() => AthenaSql.MetadataTable(Events, "secrets"));
    }

    [Fact]
    public void Trino_dialect_for_what_athena_says_its_own_way()
    {
        var t = Events with { Catalog = "iceberg" };
        var spec = PartitionSpec.BuilderFor(Schema).Day("event_ts").Bucket("id", 16).Truncate("name", 4).Build();
        Assert.Equal("""
            CREATE TABLE "iceberg"."analytics"."events" (
              "id" bigint,
              "name" varchar COMMENT 'display name',
              "event_ts" timestamp(6),
              "amount" decimal(38, 2),
              "tags" array(varchar),
              "attrs" map(varchar, integer),
              "loc" row("lat" double, "lon" double))
            WITH (format_version = 2, partitioning = ARRAY['day("event_ts")', 'bucket("id", 16)', 'truncate("name", 4)'], location = 's3://lake/it''s')
            """.ReplaceLineEndings("\n"), TrinoSql.CreateTable(t, Schema, spec, "s3://lake/it's", formatVersion: 2));
        Assert.Equal("timestamp(6) with time zone", TrinoSql.Type(PrimitiveType.TimestampTz));
        Assert.Equal("uuid", TrinoSql.Type(PrimitiveType.Uuid));
        Assert.Throws<NotSupportedException>(() => TrinoSql.Type(PrimitiveType.TimestampNs));
        Assert.Throws<ArgumentException>(() => TrinoSql.CreateTable(t, new Schema(0, [NestedField.Optional(1, "Id", PrimitiveType.Long)])));

        Assert.Equal("ALTER TABLE \"iceberg\".\"analytics\".\"events\" EXECUTE optimize", TrinoSql.Optimize(t));
        Assert.Equal("ALTER TABLE \"iceberg\".\"analytics\".\"events\" EXECUTE optimize(file_size_threshold => '134217728B') WHERE \"region\" = 'eu'",
            TrinoSql.Optimize(t, 128L << 20, "\"region\" = 'eu'"));
        Assert.Equal(
        [
            "ALTER TABLE \"iceberg\".\"analytics\".\"events\" EXECUTE expire_snapshots(retention_threshold => '432000000ms')",
            "ALTER TABLE \"iceberg\".\"analytics\".\"events\" EXECUTE remove_orphan_files(retention_threshold => '432000000ms')",
        ], TrinoSql.Vacuum(t, TimeSpan.FromDays(5)));
        Assert.Throws<ArgumentOutOfRangeException>(() => TrinoSql.Duration(TimeSpan.FromSeconds(-1)));
    }

    private sealed class FakeAthena() : AmazonAthenaClient(new BasicAWSCredentials("test", "test"), RegionEndpoint.EUWest1)
    {
        public FakeCalls Calls { get; } = new();
        public override Task<StartQueryExecutionResponse> StartQueryExecutionAsync(StartQueryExecutionRequest request, CancellationToken ct = default) =>
            Calls.Answer<StartQueryExecutionResponse>(request);
        public override Task<GetQueryExecutionResponse> GetQueryExecutionAsync(GetQueryExecutionRequest request, CancellationToken ct = default) =>
            Calls.Answer<GetQueryExecutionResponse>(request);
        public override Task<GetQueryResultsResponse> GetQueryResultsAsync(GetQueryResultsRequest request, CancellationToken ct = default) =>
            Calls.Answer<GetQueryResultsResponse>(request);
    }

    private static Row Row(params string?[] values) => new() { Data = values.Select(v => new Datum { VarCharValue = v }).ToList() };

    [Fact]
    public async Task Lost_submission_recovers_with_the_same_token_across_runner_instances()
    {
        using var client = new FakeAthena();
        var executions = new Dictionary<string, string>();
        var first = true;
        client.Calls.On<StartQueryExecutionRequest, StartQueryExecutionResponse>(request =>
        {
            executions.TryAdd(request.ClientRequestToken, "existing-execution");
            if (first) { first = false; throw new IOException("lost submission response"); }
            return new StartQueryExecutionResponse { QueryExecutionId = executions[request.ClientRequestToken] };
        });
        var token = Guid.NewGuid().ToString("N");
        var options = new AthenaQueryOptions { WorkGroup = "wg" };
        var error = await Assert.ThrowsAsync<AthenaSubmissionUnknownException>(() => new AthenaQueryRunner(client, options).StartAsync("INSERT INTO events VALUES (1)", token));
        Assert.Equal(token, error.ClientRequestToken);
        Assert.IsType<IOException>(error.InnerException);
        Assert.Equal("existing-execution", await new AthenaQueryRunner(client, options).StartAsync("INSERT INTO events VALUES (1)", error.ClientRequestToken));
        Assert.Single(executions);
        Assert.All(client.Calls.Sent<StartQueryExecutionRequest>(), request => Assert.Equal(token, request.ClientRequestToken));
    }

    [Fact]
    public async Task Generated_submission_token_is_available_even_when_the_response_is_lost()
    {
        using var client = new FakeAthena();
        client.Calls.On<StartQueryExecutionRequest, StartQueryExecutionResponse>(_ => throw new IOException("lost"));
        var error = await Assert.ThrowsAsync<AthenaSubmissionUnknownException>(() => new AthenaQueryRunner(client, new AthenaQueryOptions()).StartAsync("SELECT 1"));
        Assert.Equal(Assert.Single(client.Calls.Sent<StartQueryExecutionRequest>()).ClientRequestToken, error.ClientRequestToken);
    }

    [Fact]
    public async Task Unreadable_submission_response_preserves_the_generated_token_for_recovery()
    {
        using var client = new FakeAthena();
        var failure = new Amazon.Runtime.AmazonUnmarshallingException("request", "QueryExecutionId", new FormatException("unreadable response"));
        client.Calls.On<StartQueryExecutionRequest, StartQueryExecutionResponse>(_ => throw failure);
        var options = new AthenaQueryOptions { WorkGroup = "wg", Database = "db", OutputLocation = "s3://results/" };
        const string sql = "INSERT INTO events VALUES (1)";
        var error = await Assert.ThrowsAsync<AthenaSubmissionUnknownException>(() => new AthenaQueryRunner(client, options).StartAsync(sql));
        Assert.Same(failure, error.InnerException);
        var original = Assert.Single(client.Calls.Sent<StartQueryExecutionRequest>());
        Assert.Equal(original.ClientRequestToken, error.ClientRequestToken);
        // An explicit recovery reuses every request parameter rather than starting a new logical submission.
        client.Calls.On<StartQueryExecutionRequest, StartQueryExecutionResponse>(request =>
        {
            Assert.Equal(original.ClientRequestToken, request.ClientRequestToken);
            Assert.Equal(original.QueryString, request.QueryString);
            Assert.Equal(original.WorkGroup, request.WorkGroup);
            Assert.Equal(original.QueryExecutionContext.Database, request.QueryExecutionContext.Database);
            Assert.Equal(original.ResultConfiguration.OutputLocation, request.ResultConfiguration.OutputLocation);
            return new StartQueryExecutionResponse { QueryExecutionId = "accepted-execution" };
        });
        Assert.Equal("accepted-execution", await new AthenaQueryRunner(client, options).StartAsync(sql, error.ClientRequestToken));
        Assert.Equal(2, client.Calls.Sent<StartQueryExecutionRequest>().Count());
    }

    [Fact]
    public async Task Retryable_failed_execution_exposes_service_details_without_resubmitting()
    {
        using var client = new FakeAthena();
        client.Calls.On<StartQueryExecutionRequest, StartQueryExecutionResponse>(_ => new StartQueryExecutionResponse { QueryExecutionId = "failed" })
            .On<GetQueryExecutionRequest, GetQueryExecutionResponse>(_ => new GetQueryExecutionResponse
            {
                QueryExecution = new QueryExecution
                {
                    Status = new QueryExecutionStatus
                    {
                        State = QueryExecutionState.FAILED,
                        StateChangeReason = "ICEBERG_COMMIT_ERROR",
                        AthenaError = new AthenaError { ErrorCategory = 1, ErrorType = 1234, Retryable = true, ErrorMessage = "transient failure" },
                    },
                },
            });
        var error = await Assert.ThrowsAsync<AthenaQueryFailedException>(() => new AthenaQueryRunner(client, new AthenaQueryOptions()).RunAsync("INSERT INTO events VALUES (1)"));
        Assert.True(error.Retryable);
        Assert.Equal(1, error.ErrorCategory);
        Assert.Equal(1234, error.ErrorType);
        Assert.Equal("transient failure", error.ErrorMessage);
        Assert.Single(client.Calls.Sent<StartQueryExecutionRequest>());
        Assert.Empty(client.Calls.Sent<GetQueryResultsRequest>());
    }

    [Fact]
    public async Task Running_back_to_queued_is_the_same_execution()
    {
        using var client = new FakeAthena();
        var states = new Queue<QueryExecutionState>([QueryExecutionState.RUNNING, QueryExecutionState.QUEUED, QueryExecutionState.RUNNING, QueryExecutionState.SUCCEEDED]);
        client.Calls.On<GetQueryExecutionRequest, GetQueryExecutionResponse>(request =>
        {
            Assert.Equal("same-query", request.QueryExecutionId);
            return new GetQueryExecutionResponse { QueryExecution = new QueryExecution { Status = new QueryExecutionStatus { State = states.Dequeue() } } };
        });
        await new AthenaQueryRunner(client, new AthenaQueryOptions { PollInterval = TimeSpan.Zero }).WaitAsync("same-query");
        Assert.Empty(client.Calls.Sent<StartQueryExecutionRequest>());
        Assert.Equal(4, client.Calls.Sent<GetQueryExecutionRequest>().Count());
    }

    [Fact]
    public async Task Local_timeout_can_resume_the_existing_execution_without_starting_another_query()
    {
        using var client = new FakeAthena();
        var state = QueryExecutionState.RUNNING;
        client.Calls.On<GetQueryExecutionRequest, GetQueryExecutionResponse>(_ => new GetQueryExecutionResponse
        {
            QueryExecution = new QueryExecution { Status = new QueryExecutionStatus { State = state } },
        }).On<GetQueryResultsRequest, GetQueryResultsResponse>(_ => new GetQueryResultsResponse { ResultSet = new ResultSet { Rows = [] } });
        var runner = new AthenaQueryRunner(client, new AthenaQueryOptions { Timeout = TimeSpan.Zero });
        var error = await Assert.ThrowsAsync<AthenaQueryTimedOutException>(() => runner.WaitAsync("ongoing"));
        state = QueryExecutionState.SUCCEEDED;
        Assert.Equal("ongoing", (await runner.ResumeAsync(error.QueryExecutionId)).QueryExecutionId);
        Assert.Empty(client.Calls.Sent<StartQueryExecutionRequest>());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(31)]
    [InlineData(129)]
    public async Task Invalid_submission_token_is_rejected_before_calling_Athena(int length)
    {
        using var client = new FakeAthena();
        await Assert.ThrowsAsync<ArgumentException>(() => new AthenaQueryRunner(client, new AthenaQueryOptions()).StartAsync("SELECT 1", new string('a', length)));
        Assert.Empty(client.Calls.Sent<StartQueryExecutionRequest>());
    }

    [Fact]
    public async Task Definite_service_rejection_preserves_its_type()
    {
        using var client = new FakeAthena();
        client.Calls.On<StartQueryExecutionRequest, StartQueryExecutionResponse>(_ => throw new InvalidRequestException("bad SQL") { StatusCode = System.Net.HttpStatusCode.BadRequest });
        await Assert.ThrowsAsync<InvalidRequestException>(() => new AthenaQueryRunner(client, new AthenaQueryOptions()).StartAsync("bad"));
    }

    [Fact]
    public async Task Invalid_local_polling_configuration_does_not_submit_SQL()
    {
        using var client = new FakeAthena();
        var runner = new AthenaQueryRunner(client, new AthenaQueryOptions { PollInterval = TimeSpan.FromSeconds(10), MaxPollInterval = TimeSpan.FromSeconds(1) });
        await Assert.ThrowsAsync<ArgumentException>(() => runner.RunAsync("INSERT INTO events VALUES (1)"));
        Assert.Empty(client.Calls.Sent<StartQueryExecutionRequest>());
    }

    [Fact]
    public async Task Cancellation_before_submission_never_calls_Athena()
    {
        using var client = new FakeAthena();
        using var cancel = new CancellationTokenSource();
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => new AthenaQueryRunner(client, new AthenaQueryOptions()).StartAsync("INSERT INTO events VALUES (1)", cancel.Token));
        Assert.Empty(client.Calls.Sent<StartQueryExecutionRequest>());
    }

    [Fact]
    public async Task Runner_polls_until_done_and_reads_every_page_without_the_header()
    {
        var athena = new FakeAthena();
        var id = Guid.NewGuid().ToString();
        var states = new Queue<QueryExecutionState>([QueryExecutionState.QUEUED, QueryExecutionState.RUNNING, QueryExecutionState.SUCCEEDED]);
        var columns = new ResultSetMetadata { ColumnInfo = [new ColumnInfo { Name = "id" }, new ColumnInfo { Name = "name" }] };
        athena.Calls
            .On<StartQueryExecutionRequest, StartQueryExecutionResponse>(_ => new StartQueryExecutionResponse { QueryExecutionId = id })
            .On<GetQueryExecutionRequest, GetQueryExecutionResponse>(_ => new GetQueryExecutionResponse
            {
                QueryExecution = new QueryExecution
                {
                    Status = new QueryExecutionStatus { State = states.Dequeue() },
                    Statistics = new QueryExecutionStatistics { DataScannedInBytes = 1234, EngineExecutionTimeInMillis = 56 },
                },
            })
            .On<GetQueryResultsRequest, GetQueryResultsResponse>(r => r.NextToken is null
                ? new GetQueryResultsResponse { NextToken = "p2", ResultSet = new ResultSet { ResultSetMetadata = columns, Rows = [Row("id", "name"), Row("1", "a")] } }
                : new GetQueryResultsResponse { ResultSet = new ResultSet { ResultSetMetadata = columns, Rows = [Row("2", null)] } });
        var runner = new AthenaQueryRunner(athena, new AthenaQueryOptions
        {
            WorkGroup = "wg",
            OutputLocation = "s3://results/",
            Database = "analytics",
            PollInterval = TimeSpan.FromMilliseconds(1),
        });

        var result = await runner.RunAsync(AthenaSql.Select(Events, ["id", "name"]));

        Assert.Equal(["id", "name"], result.Columns);
        Assert.Equal(2, result.Rows.Count);
        Assert.Equal(["1", "a"], result.Rows[0]);
        Assert.Equal(["2", null], result.Rows[1]);
        Assert.Equal(1234, result.DataScannedBytes);
        var start = Assert.Single(athena.Calls.Sent<StartQueryExecutionRequest>());
        Assert.Equal("wg", start.WorkGroup);
        Assert.Equal("s3://results/", start.ResultConfiguration.OutputLocation);
        Assert.Equal("analytics", start.QueryExecutionContext.Database);
        Assert.Equal(3, athena.Calls.Sent<GetQueryExecutionRequest>().Count());
    }

    [Fact]
    public async Task Utility_results_have_no_header_row_to_drop()
    {
        // SHOW TABLES returns one column, tab_name, and no header row: a table named tab_name is data.
        var athena = new FakeAthena();
        athena.Calls
            .On<StartQueryExecutionRequest, StartQueryExecutionResponse>(_ => new StartQueryExecutionResponse { QueryExecutionId = "q" })
            .On<GetQueryExecutionRequest, GetQueryExecutionResponse>(_ => new GetQueryExecutionResponse
            {
                QueryExecution = new QueryExecution { StatementType = StatementType.UTILITY, Status = new QueryExecutionStatus { State = QueryExecutionState.SUCCEEDED } },
            })
            .On<GetQueryResultsRequest, GetQueryResultsResponse>(_ => new GetQueryResultsResponse
            {
                ResultSet = new ResultSet
                {
                    ResultSetMetadata = new ResultSetMetadata { ColumnInfo = [new ColumnInfo { Name = "tab_name" }] },
                    Rows = [Row("tab_name"), Row("events"), new Row()],
                },
            });
        var result = await new AthenaQueryRunner(athena, new AthenaQueryOptions { WorkGroup = "wg" }).RunAsync("SHOW TABLES IN analytics");
        Assert.Equal([["tab_name"], ["events"], []], result.Rows.Select(r => r.ToArray()));
    }

    [Fact]
    public async Task Runner_raises_on_a_failed_query()
    {
        var athena = new FakeAthena();
        athena.Calls
            .On<StartQueryExecutionRequest, StartQueryExecutionResponse>(_ => new StartQueryExecutionResponse { QueryExecutionId = Guid.NewGuid().ToString() })
            .On<GetQueryExecutionRequest, GetQueryExecutionResponse>(_ => new GetQueryExecutionResponse
            {
                QueryExecution = new QueryExecution { Status = new QueryExecutionStatus { State = QueryExecutionState.FAILED, StateChangeReason = "ICEBERG_COMMIT_ERROR" } },
            });
        var runner = new AthenaQueryRunner(athena, new AthenaQueryOptions { WorkGroup = "wg", PollInterval = TimeSpan.FromMilliseconds(1) });
        var e = await Assert.ThrowsAsync<AthenaQueryFailedException>(() => runner.RunAsync(AthenaSql.Vacuum(Events)));
        Assert.Equal("FAILED", e.State);
        Assert.Contains("ICEBERG_COMMIT_ERROR", e.Message);
        Assert.Contains("VACUUM", e.Message);
    }
}
