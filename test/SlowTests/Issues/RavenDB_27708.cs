using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Parquet;
using Raven.Client.Documents;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.Documents.Queries;
using Raven.Client.Http;
using Raven.Client.Json;
using Raven.Client.Json.Serialization;
using Raven.Client.ServerWide;
using Raven.Client.Util;
using Raven.Server.Config;
using Raven.Server.Documents.ETL;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues
{
    public class RavenDB_27708 : ClusterTestBase
    {
        public RavenDB_27708(ITestOutputHelper output) : base(output)
        {
        }

        private const int NumberOfDocs = 5_000;
        private const int NumberOfModifiedDocs = 10;
        private const int BatchSize = 100; // many small batches, so the new node is still processing when the reset is applied
        private const string EtlName = "Orders27708";
        private const string TransformationName = "Script_1";

        [RavenTheory(RavenTestCategory.Etl)]
        [InlineData(EtlType.Olap, true, true)]
        [InlineData(EtlType.Olap, false, true)]
        [InlineData(EtlType.Olap, true, false)]
        [InlineData(EtlType.Olap, false, false)]
        [InlineData(EtlType.Raven, true, true)]
        [InlineData(EtlType.Raven, false, true)]
        [InlineData(EtlType.Raven, true, false)]
        [InlineData(EtlType.Raven, false, false)]
        public async Task EtlResetMustTakeEffectWhenSavedTogetherWithMentorNodeChange(EtlType etlType, bool changeMentorNode, bool singleRequest)
        {
            var (nodes, leader) = await CreateRaftCluster(3);
            var dbName = GetDatabaseName();
            await CreateDatabaseInCluster(new DatabaseRecord(dbName)
            {
                Settings =
                {
                    [RavenConfiguration.GetKey(x => x.Etl.OlapMaxNumberOfExtractedDocuments)] = BatchSize.ToString(),
                    [RavenConfiguration.GetKey(x => x.Etl.MaxNumberOfExtractedDocuments)] = BatchSize.ToString(),
                    [RavenConfiguration.GetKey(x => x.Etl.MaxNumberOfExtractedItems)] = BatchSize.ToString()
                }
            }, 3, leader.WebUrl);

            using var store = new DocumentStore { Database = dbName, Urls = new[] { leader.WebUrl } }.Initialize();

            await using (var bulk = store.BulkInsert())
            {
                for (int i = 0; i < NumberOfDocs; i++)
                    await bulk.StoreAsync(new Order { Name = $"order-{i}", Version = 1 }, $"orders/{i}");
            }

            // replication is etag-ordered, so once this marker reached every node, all the orders did too
            using (var session = store.OpenAsyncSession())
            {
                session.Advanced.WaitForReplicationAfterSaveChanges(replicas: 2);
                await session.StoreAsync(new { }, "marker");
                await session.SaveChangesAsync();
            }

            var firstNode = nodes[0];
            var nodeAfterSave = changeMentorNode ? nodes[1] : firstNode;

            using var destination = etlType == EtlType.Raven ? GetDocumentStore(new Options { Server = leader, ReplicationFactor = 1 }) : null;
            var target = etlType == EtlType.Olap
                ? AddOlapEtl(store, NewDataPath(forceCreateDir: true), firstNode.ServerStore.NodeTag)
                : AddRavenEtl(store, destination, firstNode.ServerStore.NodeTag);

            Assert.Equal(NumberOfDocs, await WaitForValueAsync(target.CountLoaded, NumberOfDocs, timeout: 60_000));

            // modify some docs so an incremental run is distinguishable from a full one
            using (var session = store.OpenAsyncSession())
            {
                session.Advanced.WaitForReplicationAfterSaveChanges(replicas: 2);
                for (int i = 0; i < NumberOfModifiedDocs; i++)
                {
                    var order = await session.LoadAsync<Order>($"orders/{i}");
                    order.Version = 2;
                }
                await session.SaveChangesAsync();
            }

            await target.ClearLoaded();

            // Studio "Save": optional mentor change + Reset of the script
            target.SetMentorNode(nodeAfterSave.ServerStore.NodeTag);

            // When the update and the reset are separate commands, the update starts the ETL process on the new node,
            // and the reset lands while that process is still going over the documents with the previous node's state
            // (the ticket's run took several batches). Here we make that ordering explicit: the config change notification on the
            // new node - which the update waits for - is held until the new process completed its first batch.
            var database = await GetDatabase(nodeAfterSave, dbName);
            using var firstBatchCompleted = new ManualResetEventSlim();
            var held = 0;

            Action<(string ConfigurationName, string TransformationName, EtlProcessStatistics Statistics)> onBatchCompleted = _ => firstBatchCompleted.Set();
            Action<DatabaseRecord> onRecordChanged = record =>
            {
                if (target.MentorNodeIn(record) == nodeAfterSave.ServerStore.NodeTag && Interlocked.Exchange(ref held, 1) == 0)
                    firstBatchCompleted.Wait(TimeSpan.FromSeconds(30));
            };

            if (changeMentorNode)
            {
                database.EtlLoader.BatchCompleted += onBatchCompleted;
                database.DatabaseRecordChanged += onRecordChanged;
            }

            try
            {
                // sent to the node that becomes responsible
                using (var storeOnNodeAfterSave = new DocumentStore
                       {
                           Database = dbName,
                           Urls = new[] { nodeAfterSave.WebUrl },
                           Conventions = new DocumentConventions { DisableTopologyUpdates = true }
                       }.Initialize())
                {
                    if (singleRequest)
                    {
                        // the Studio's Save: one request that updates the configuration and resets the script in the same command
                        var requestExecutor = storeOnNodeAfterSave.GetRequestExecutor();
                        using (requestExecutor.ContextPool.AllocateOperationContext(out JsonOperationContext context))
                            await requestExecutor.ExecuteAsync(new UpdateEtlWithResetCommand(target.TaskId, target.Configuration, TransformationName), context);
                    }
                    else
                    {
                        await storeOnNodeAfterSave.Maintenance.SendAsync(target.UpdateOperation());
                        await storeOnNodeAfterSave.Maintenance.SendAsync(new ResetEtlOperation(EtlName, TransformationName));
                    }
                }

                var loaded = await WaitForValueAsync(target.CountLoaded, NumberOfDocs, timeout: 60_000);
                Assert.True(loaded == NumberOfDocs,
                    $"Reset should re-export all {NumberOfDocs} documents, but {loaded} were loaded " +
                    $"({etlType} ETL, mentor changed: {changeMentorNode}, single request: {singleRequest}, " +
                    $"{firstNode.ServerStore.NodeTag} -> {nodeAfterSave.ServerStore.NodeTag})");
            }
            finally
            {
                database.EtlLoader.BatchCompleted -= onBatchCompleted;
                database.DatabaseRecordChanged -= onRecordChanged;
            }
        }

        private EtlTarget AddOlapEtl(IDocumentStore store, string path, string mentorNode)
        {
            var configuration = new OlapEtlConfiguration
            {
                Name = EtlName,
                ConnectionStringName = "local",
                RunFrequency = "0 * * * *", // hourly, so only a save triggers a run (as in the ticket)
                MentorNode = mentorNode,
                Transforms =
                {
                    new Transformation
                    {
                        Name = TransformationName,
                        Collections = new List<string> { "Orders" },
                        Script = @"
loadToOrders(noPartition(), {
    OrderId: id(this),
    Name: this.Name,
    Version: this.Version
});"
                    }
                }
            };

            var taskId = Etl.AddEtl(store, configuration, new OlapConnectionString
            {
                Name = configuration.ConnectionStringName,
                LocalSettings = new LocalSettings { FolderPath = path }
            }).TaskId;

            return new EtlTarget
            {
                TaskId = taskId,
                Configuration = configuration,
                SetMentorNode = tag => configuration.MentorNode = tag,
                MentorNodeIn = record => record.OlapEtls.Count == 1 ? record.OlapEtls[0].MentorNode : null,
                UpdateOperation = () => new UpdateEtlOperation<OlapConnectionString>(taskId, configuration),
                CountLoaded = () => CountRows(path),
                ClearLoaded = () =>
                {
                    foreach (var file in Directory.GetFiles(path, "*", SearchOption.AllDirectories))
                        File.Delete(file);

                    return Task.CompletedTask;
                }
            };
        }

        private EtlTarget AddRavenEtl(IDocumentStore store, IDocumentStore destination, string mentorNode)
        {
            var configuration = new RavenEtlConfiguration
            {
                Name = EtlName,
                ConnectionStringName = "destination",
                MentorNode = mentorNode,
                Transforms =
                {
                    new Transformation
                    {
                        Name = TransformationName,
                        Collections = new List<string> { "Orders" }
                    }
                }
            };

            var taskId = Etl.AddEtl(store, configuration, new RavenConnectionString
            {
                Name = configuration.ConnectionStringName,
                Database = destination.Database,
                TopologyDiscoveryUrls = destination.Urls
            }).TaskId;

            return new EtlTarget
            {
                TaskId = taskId,
                Configuration = configuration,
                SetMentorNode = tag => configuration.MentorNode = tag,
                MentorNodeIn = record => record.RavenEtls.Count == 1 ? record.RavenEtls[0].MentorNode : null,
                UpdateOperation = () => new UpdateEtlOperation<RavenConnectionString>(taskId, configuration),
                CountLoaded = async () =>
                {
                    var stats = await destination.Maintenance.SendAsync(new GetCollectionStatisticsOperation());
                    return stats.Collections.TryGetValue("Orders", out var count) ? count : 0;
                },
                ClearLoaded = async () =>
                {
                    // the destination only receives what the ETL sends, so its documents are deleted as a reset precondition (e.g. a wiped destination)
                    var operation = await destination.Operations.SendAsync(new DeleteByQueryOperation(new IndexQuery { Query = "from Orders" }));
                    await operation.WaitForCompletionAsync(TimeSpan.FromMinutes(1));
                }
            };
        }

        public static async Task<long> CountRows(string path)
        {
            long rows = 0;

            foreach (var file in Directory.GetFiles(path, "*.parquet", SearchOption.AllDirectories))
            {
                await using var fs = File.OpenRead(file);
                using var reader = await ParquetReader.CreateAsync(fs);

                for (int i = 0; i < reader.RowGroupCount; i++)
                {
                    using var rowGroupReader = reader.OpenRowGroupReader(i);
                    rows += rowGroupReader.RowCount;
                }
            }

            return rows;
        }

        private sealed class EtlTarget
        {
            public long TaskId;
            public object Configuration;
            public Action<string> SetMentorNode;
            public Func<DatabaseRecord, string> MentorNodeIn;
            public Func<IMaintenanceOperation<UpdateEtlOperationResult>> UpdateOperation;
            public Func<Task<long>> CountLoaded;
            public Func<Task> ClearLoaded;
        }

        // the request the Studio sends on Save: PUT admin/etl?id=..&reset=..; the client has no operation for it
        public sealed class UpdateEtlWithResetCommand : RavenCommand<UpdateEtlOperationResult>, IRaftCommand
        {
            private readonly long _taskId;
            private readonly object _configuration;
            private readonly string _transformationToReset;

            public UpdateEtlWithResetCommand(long taskId, object configuration, string transformationToReset)
            {
                _taskId = taskId;
                _configuration = configuration;
                _transformationToReset = transformationToReset;
            }

            public override bool IsReadRequest => false;

            public string RaftUniqueRequestId { get; } = RaftIdGenerator.NewId();

            public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
            {
                url = $"{node.Url}/databases/{node.Database}/admin/etl?id={_taskId}&reset={Uri.EscapeDataString(_transformationToReset)}";

                return new HttpRequestMessage
                {
                    Method = HttpMethod.Put,
                    Content = new BlittableJsonContent(async stream =>
                        await ctx.WriteAsync(stream, DocumentConventions.Default.Serialization.DefaultConverter.ToBlittable(_configuration, ctx)), DocumentConventions.Default)
                };
            }

            public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
            {
                Result = JsonDeserializationClient.UpdateEtlOperationResult(response);
            }
        }

        private class Order
        {
            public string Name { get; set; }
            public int Version { get; set; }
        }
    }
}
