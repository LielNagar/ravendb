using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Parquet;
using Raven.Client.Documents;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.ServerWide;
using Raven.Server.Config;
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
        private const string TransformationName = "Script_1";

        [RavenTheory(RavenTestCategory.Etl)]
        [InlineData(true)]
        [InlineData(false)]
        public async Task OlapEtlResetMustTakeEffectWhenSavedTogetherWithMentorNodeChange(bool changeMentorNode)
        {
            var (nodes, leader) = await CreateRaftCluster(3);
            var dbName = GetDatabaseName();
            await CreateDatabaseInCluster(new DatabaseRecord(dbName)
            {
                Settings =
                {
                    [RavenConfiguration.GetKey(x => x.Etl.OlapMaxNumberOfExtractedDocuments)] = BatchSize.ToString(),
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
            var secondNode = nodes[1];
            var path = NewDataPath(forceCreateDir: true);
            var connectionStringName = "local";

            var configuration = new OlapEtlConfiguration
            {
                Name = "Orders27708",
                ConnectionStringName = connectionStringName,
                RunFrequency = "0 * * * *", // hourly, so only a save triggers a run (as in the ticket)
                MentorNode = firstNode.ServerStore.NodeTag,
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

            var task = Etl.AddEtl(store, configuration, new OlapConnectionString
            {
                Name = connectionStringName,
                LocalSettings = new LocalSettings { FolderPath = path }
            });

            Assert.Equal(NumberOfDocs, await WaitForValueAsync(() => CountRows(path), NumberOfDocs, timeout: 60_000));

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

            ClearDirectory(path);

            // Studio "Save": optional mentor change + Reset of the script
            var nodeAfterSave = changeMentorNode ? secondNode : firstNode;
            configuration.MentorNode = nodeAfterSave.ServerStore.NodeTag;

            // The save first updates the ETL configuration, waits for the node that got the request to apply it
            // (which starts the ETL process there), and only then removes the ETL state.
            // On a real cluster the removal lands while the new node is still going over the documents with the previous node's state
            // (the ticket's run took several batches). Here we make that ordering explicit: the config change notification on the
            // new node - which the save waits for before removing the state - is held until the new process completed its first batch.
            if (changeMentorNode)
            {
                var database = await GetDatabase(nodeAfterSave, dbName);
                var firstBatchCompleted = new ManualResetEventSlim();
                var held = 0;

                database.EtlLoader.BatchCompleted += _ => firstBatchCompleted.Set();
                database.DatabaseRecordChanged += record =>
                {
                    if (record.OlapEtls.Count == 1 && record.OlapEtls[0].MentorNode == nodeAfterSave.ServerStore.NodeTag &&
                        Interlocked.Exchange(ref held, 1) == 0)
                    {
                        firstBatchCompleted.Wait(TimeSpan.FromSeconds(30));
                    }
                };
            }

            // the Studio's Save (PUT admin/etl?id=..&reset=..) does the same two steps on the server: update the configuration,
            // then remove the state of the reset script; here they are sent to the node that becomes responsible
            using (var storeOnNodeAfterSave = new DocumentStore
                   {
                       Database = dbName,
                       Urls = new[] { nodeAfterSave.WebUrl },
                       Conventions = new DocumentConventions { DisableTopologyUpdates = true }
                   }.Initialize())
            {
                await storeOnNodeAfterSave.Maintenance.SendAsync(new UpdateEtlOperation<OlapConnectionString>(task.TaskId, configuration));
                await storeOnNodeAfterSave.Maintenance.SendAsync(new ResetEtlOperation(configuration.Name, TransformationName));
            }

            var rows = await WaitForValueAsync(() => CountRows(path), NumberOfDocs, timeout: 60_000);
            Assert.True(rows == NumberOfDocs,
                $"Reset should re-export all {NumberOfDocs} documents, but {rows} rows were written " +
                $"(mentor changed: {changeMentorNode}, {firstNode.ServerStore.NodeTag} -> {nodeAfterSave.ServerStore.NodeTag})");
        }

        private static async Task<long> CountRows(string path)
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

        private static void ClearDirectory(string path)
        {
            foreach (var file in Directory.GetFiles(path, "*", SearchOption.AllDirectories))
                File.Delete(file);
        }

        private class Order
        {
            public string Name { get; set; }
            public int Version { get; set; }
        }
    }
}
