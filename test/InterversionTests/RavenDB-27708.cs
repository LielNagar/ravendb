using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands.ETL;
using Sparrow.Json;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;
using SlowTest = SlowTests.Issues.RavenDB_27708;

namespace InterversionTests
{
    public class RavenDB_27708 : MixedClusterTestBase
    {
        public RavenDB_27708(ITestOutputHelper output) : base(output)
        {
        }

        private const int NumberOfDocs = 100;
        private const string TransformationName = "Script_1";

        [RavenMultiplatformFact(RavenTestCategory.Interversion | RavenTestCategory.Etl, RavenPlatform.Windows)]
        public async Task EtlSaveWithResetInMixedClusterResetsWithSeparateCommand()
        {
            var (leader, _, _) = await CreateMixedCluster(["6.2.14"]);

            // the 6.2.14 node keeps the cluster below the version that resets inside the ETL update,
            // so the save must fall back to updating the ETL and then removing its state with a separate command
            var clusterVersion = await WaitForValueAsync(() => leader.ServerStore.Engine.CommandsVersionManager.CurrentClusterMinimalVersion,
                expectedVal: ClusterCommandsVersionManager.EtlProcessStateResetVersion - 1,
                timeout: 30_000);
            Assert.True(clusterVersion < ClusterCommandsVersionManager.EtlProcessStateResetVersion, $"cluster version is {clusterVersion}");

            var dbName = GetDatabaseName();
            using var store = new DocumentStore { Database = dbName, Urls = [leader.WebUrl], Conventions = { DisableTopologyUpdates = true } }.Initialize(); // the save must reach the current-version node
            await store.Maintenance.Server.SendAsync(new CreateDatabaseOperation(new DatabaseRecord(dbName), replicationFactor: 2));

            using (var session = store.OpenAsyncSession())
            {
                for (int i = 0; i < NumberOfDocs; i++)
                    await session.StoreAsync(new Order { Name = $"order-{i}" }, $"orders/{i}");
                await session.SaveChangesAsync();
            }

            var path = NewDataPath(forceCreateDir: true);
            var configuration = new OlapEtlConfiguration
            {
                Name = "Orders27708",
                ConnectionStringName = "local",
                RunFrequency = "0 * * * *", // hourly, so only the save triggers a run
                MentorNode = leader.ServerStore.NodeTag, // the current version handles the ETL and the save
                Transforms =
                {
                    new Transformation
                    {
                        Name = TransformationName,
                        Collections = new List<string> { "Orders" },
                        Script = "loadToOrders(noPartition(), { OrderId: id(this), Name: this.Name });"
                    }
                }
            };

            var task = Etl.AddEtl(store, configuration, new OlapConnectionString
            {
                Name = configuration.ConnectionStringName,
                LocalSettings = new LocalSettings { FolderPath = path }
            });

            Assert.Equal(NumberOfDocs, await WaitForValueAsync(() => SlowTest.CountRows(path), NumberOfDocs, timeout: 60_000));

            foreach (var file in System.IO.Directory.GetFiles(path, "*", System.IO.SearchOption.AllDirectories))
                System.IO.File.Delete(file);

            var appliedCommands = new ConcurrentQueue<string>();
            ClusterChanges.DatabaseChangedDelegate onDatabaseChanged = (databaseName, _, type, _, _) =>
            {
                if (databaseName == dbName)
                    appliedCommands.Enqueue(type);

                return Task.CompletedTask;
            };

            leader.ServerStore.Engine.StateMachine.Changes.DatabaseChanged += onDatabaseChanged;
            try
            {
                // the Studio's Save with Reset, sent to the current-version node
                var requestExecutor = store.GetRequestExecutor();
                using (requestExecutor.ContextPool.AllocateOperationContext(out JsonOperationContext context))
                    await requestExecutor.ExecuteAsync(new SlowTest.UpdateEtlWithResetCommand(task.TaskId, configuration, TransformationName), context);

                Assert.Equal(NumberOfDocs, await WaitForValueAsync(() => SlowTest.CountRows(path), NumberOfDocs, timeout: 60_000));
            }
            finally
            {
                leader.ServerStore.Engine.StateMachine.Changes.DatabaseChanged -= onDatabaseChanged;
            }

            // the reset went in its own command, which the 6.2.14 node applies too, and not inside the ETL update, which it would ignore
            Assert.Contains(nameof(RemoveEtlProcessStateCommand), appliedCommands);
        }

        private class Order
        {
            public string Name { get; set; }
        }
    }
}
