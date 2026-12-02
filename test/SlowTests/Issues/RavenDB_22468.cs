using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Server;
using Raven.Server.Documents;
using Raven.Server.Documents.Operations;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.ServerWide;
using Raven.Tests.Core.Utils.Entities;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues
{
    public class RavenDB_22468 : RavenTestBase
    {
        public RavenDB_22468(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldBeUnloadedAfterBackupWhenIdle()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            UnloadWithBackupWakeupDueNow(server, store.Database);
            await AssertBackupRanAsync(server, store.Database, taskId);

            await AssertUnloadedAsync(server, store.Database);
            Assert.True(server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly().HasWakeupTimer(store.Database),
                "The database was unloaded without a wakeup timer for its next backup");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedIfAccessedDuringBackup()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            using var holdBackup = new ManualResetEvent(false);
            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.HoldBackupFromFinishing = holdBackup);

            try
            {
                UnloadWithBackupWakeupDueNow(server, store.Database);
                await WaitForHeldBackupAsync(getWokenUpDatabase);

                using (var session = store.OpenAsyncSession())
                {
                    var user = await session.LoadAsync<User>("users/1");
                    Assert.NotNull(user);
                }
            }
            finally
            {
                holdBackup.Set();
            }

            await AssertBackupRanAsync(server, store.Database, taskId);

            await AssertStaysLoadedAsync(server, store.Database, getWokenUpDatabase(), "it was accessed during the backup");
            Assert.True(getWokenUpDatabase().HasActivitySinceWokenUpForBackup(), "The access during the backup wasn't recorded as an activity");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseLoadedByRequestShouldStayLoadedAfterBackup()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            var database = await server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);
            Assert.False(database.IsWokenUpForBackup, "The database was loaded by a request, not woken up for a backup");

            await Backup.RunBackupAsync(server, taskId, store);

            await AssertStaysLoadedAsync(server, store.Database, database, "it was loaded by a request");
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldStayLoadedIfOperationIsActiveAfterBackup()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            using var holdBackup = new ManualResetEvent(false);
            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.HoldBackupFromFinishing = holdBackup);
            var completeOperation = new TaskCompletionSource<IOperationResult>(TaskCreationOptions.RunContinuationsAsynchronously);

            try
            {
                try
                {
                    UnloadWithBackupWakeupDueNow(server, store.Database);
                    var database = await WaitForHeldBackupAsync(getWokenUpDatabase);

                    // registered on the server side, so unlike a request it doesn't touch the activity markers
                    var token = new OperationCancelToken(database.DatabaseShutdown, CancellationToken.None);
                    _ = database.Operations.AddLocalOperation(database.Operations.GetNextOperationId(), OperationType.DumpRawIndexData, "RavenDB-22468 active operation",
                        detailedDescription: null, _ => completeOperation.Task, token: token);
                }
                finally
                {
                    holdBackup.Set();
                }

                await AssertBackupRanAsync(server, store.Database, taskId);

                await AssertStaysLoadedAsync(server, store.Database, getWokenUpDatabase(), "it had an active operation");
                Assert.False(getWokenUpDatabase().HasActivitySinceWokenUpForBackup(), "The operation should be the only reason the database stayed loaded");
            }
            finally
            {
                completeOperation.TrySetResult(null);
            }
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldBeUnloadedOnlyAfterAllBackupsCompleted()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var firstTaskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);
            var secondTaskId = await Backup.UpdateConfigAsync(server, Backup.CreateBackupConfiguration(NewDataPath(suffix: "SecondBackupFolder"), name: "second"), store);

            UnloadWithBackupWakeupDueNow(server, store.Database);

            // unloading while one of the backups is still running would cancel it, so it would never complete
            await AssertBackupRanAsync(server, store.Database, firstTaskId);
            await AssertBackupRanAsync(server, store.Database, secondTaskId);

            await AssertUnloadedAsync(server, store.Database);
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task DatabaseWokenUpForBackupShouldBeUnloadedAfterFailedBackup()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            ConfigureBackupRunnerOfNextLoadedDatabase(server, testing => testing.SimulateFailedBackup = true);
            UnloadWithBackupWakeupDueNow(server, store.Database);

            // a failed backup still updates the last backup time, so the next one isn't due right away and the database can go back to sleep
            var backupFailed = await WaitForValueAsync(() =>
                server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(store.Database, taskId)?.Error != null, true, timeout: 60_000);
            Assert.True(backupFailed, "The database wasn't woken up to run the backup");

            await AssertUnloadedAsync(server, store.Database);
        }

        [RavenFact(RavenTestCategory.BackupExportImport)]
        public async Task ReloadedDatabaseShouldStayLoadedWhenBackupOfPreviousInstanceCompletes()
        {
            using var server = GetNewServer();
            using var store = GetDocumentStore(new Options { Server = server, RunInMemory = false });
            var taskId = await StoreDocumentAndCreateBackupTaskAsync(server, store);

            var getWokenUpDatabase = ConfigureBackupRunnerOfNextLoadedDatabase(server, _ => { });
            UnloadWithBackupWakeupDueNow(server, store.Database);
            await AssertBackupRanAsync(server, store.Database, taskId);
            await AssertUnloadedAsync(server, store.Database);

            var reloadedDatabase = await server.ServerStore.DatabasesLandlord.TryGetOrCreateResourceStore(store.Database);
            Assert.NotSame(getWokenUpDatabase(), reloadedDatabase);

            // a late completion of a backup that ran on the previous instance must not unload the new one
            server.ServerStore.DatabasesLandlord.OnBackupOfWokenUpDatabaseCompleted(getWokenUpDatabase());

            await AssertStaysLoadedAsync(server, store.Database, reloadedDatabase, "the completed backup belongs to its previous instance");
        }

        private async Task<long> StoreDocumentAndCreateBackupTaskAsync(RavenServer server, DocumentStore store)
        {
            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(new User { Name = "Liel" }, "users/1");
                await session.SaveChangesAsync();
            }

            // yearly full backup that never ran: the first backup is due right after the wakeup,
            // and the one after it is far enough to let the database be unloaded
            var config = Backup.CreateBackupConfiguration(NewDataPath(suffix: "BackupFolder"));
            return await Backup.UpdateConfigAsync(server, config, store);
        }

        private static void UnloadWithBackupWakeupDueNow(RavenServer server, string databaseName)
        {
            // a wakeup scheduled 2 years ago makes the timer fire immediately, and the yearly backup that was missed since then runs right after the load
            var landlord = server.ServerStore.DatabasesLandlord;
            landlord.ForTestingPurposesOnly().SkipShouldContinueDisposeCheck = true;
            try
            {
                server.ServerStore.IdleDatabases[databaseName] = new Dictionary<string, long>();
                Assert.True(landlord.UnloadDirectly(databaseName, new IdleDatabaseActivity(IdleDatabaseActivityType.WakeUpDatabase, DateTime.UtcNow.AddYears(-2))),
                    $"Failed to unload database '{databaseName}'");
            }
            finally
            {
                landlord.ForTestingPurposesOnly().SkipShouldContinueDisposeCheck = false;
            }
        }

        private static Func<DocumentDatabase> ConfigureBackupRunnerOfNextLoadedDatabase(RavenServer server, Action<PeriodicBackupRunner.TestingStuff> configure)
        {
            // the backup runner is created inside the database initialization, and its backups are scheduled asynchronously after it
            DocumentDatabase loadedDatabase = null;
            var landlordTesting = server.ServerStore.DatabasesLandlord.ForTestingPurposesOnly();
            landlordTesting.OnBeforeDocumentDatabaseInitialization = database => loadedDatabase = database;
            landlordTesting.AfterDatabaseInitialize = () =>
            {
                configure(loadedDatabase.PeriodicBackupRunner.ForTestingPurposesOnly());

                // only the next load is the wakeup, a later reload must not replace the captured instance
                landlordTesting.OnBeforeDocumentDatabaseInitialization = null;
                landlordTesting.AfterDatabaseInitialize = null;
            };
            return () => Volatile.Read(ref loadedDatabase);
        }

        private async Task<DocumentDatabase> WaitForHeldBackupAsync(Func<DocumentDatabase> getWokenUpDatabase)
        {
            var backupRunning = await WaitForValueAsync(() => getWokenUpDatabase()?.PeriodicBackupRunner.HasRunningBackups() == true, true, timeout: 60_000);
            Assert.True(backupRunning, "The database wasn't woken up to run the backup");
            return getWokenUpDatabase();
        }

        private async Task AssertBackupRanAsync(RavenServer server, string databaseName, long taskId)
        {
            var backupRan = await WaitForValueAsync(() =>
                server.ServerStore.DatabaseInfoCache.BackupStatusStorage.GetBackupStatus(databaseName, taskId)?.LastFullBackup != null, true, timeout: 60_000);
            Assert.True(backupRan, $"The database wasn't woken up to run the backup of task '{taskId}'");
        }

        private async Task AssertUnloadedAsync(RavenServer server, string databaseName)
        {
            var unloaded = await WaitForValueAsync(() => IsUnloaded(server, databaseName), true, timeout: 30_000);
            Assert.True(unloaded, "The database that was woken up only for the backup wasn't unloaded after the backup");
        }

        private async Task AssertStaysLoadedAsync(RavenServer server, string databaseName, DocumentDatabase expectedDatabase, string reason)
        {
            var unloaded = await WaitForValueAsync(() => IsUnloaded(server, databaseName), true, timeout: 5_000);
            Assert.False(unloaded, $"The database was unloaded after the backup although {reason}");

            // a reload would also leave the database loaded, so make sure it's still the same instance
            Assert.True(server.ServerStore.DatabasesLandlord.DatabasesCache.TryGetValue(databaseName, out var databaseTask) &&
                        ReferenceEquals(await databaseTask, expectedDatabase),
                "The database was reloaded, so the scenario didn't happen on the expected instance");
        }

        private static bool IsUnloaded(RavenServer server, string databaseName) =>
            server.ServerStore.DatabasesLandlord.DatabasesCache.TryGetValue(databaseName, out _) == false &&
            server.ServerStore.IdleDatabases.ContainsKey(databaseName);
    }
}
