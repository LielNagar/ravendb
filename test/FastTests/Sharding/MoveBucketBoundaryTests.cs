using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Sharding;
using Raven.Server.Rachis;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Commands.Sharding;
using Raven.Server.Utils;
using Tests.Infrastructure;
using Xunit;
using ITestOutputHelper = Xunit.ITestOutputHelper;

namespace FastTests.Sharding
{
    // Moving a bucket on a range boundary (bucket 0, the last bucket, the first bucket of the last range)
    // must leave BucketRanges with strictly increasing starts, no zero-width entries and merged neighbours.
    // Otherwise a later DestinationMigrationConfirmCommand throws 'Overlap detected' while applying MoveBucket
    // (the migration stays Moved forever), and an emptied shard keeps a zero-width entry that blocks its deletion.
    public class MoveBucketBoundaryTests : NoDisposalNeeded
    {
        private const int N = ShardHelper.NumberOfBuckets;
        private const int LastBucket = N - 1;

        public MoveBucketBoundaryTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MovingTheTailRangeToThreeDifferentShardsKeepsValidRanges()
        {
            var record = CreateRecord((0, 0), (524288, 1));

            MoveRange(record, 1015808, LastBucket, toShard: 0);
            MoveRange(record, 1015808, LastBucket, toShard: 1);
            MoveRange(record, 1015808, LastBucket, toShard: 2);

            AssertOwner(record, 1015808, LastBucket, expectedShard: 2);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MovingTheTailRangeOffAShardLeavesNoEntryForThatShard()
        {
            var record = CreateRecord((0, 0), (524288, 1), (1015808, 2));

            MoveRange(record, 1015808, LastBucket, toShard: 1);

            AssertOwner(record, 524288, LastBucket, expectedShard: 1);
            // ShardingConfiguration.DoesShardHaveBuckets (used by the shard deletion guard) checks exactly this
            Assert.DoesNotContain(record.Sharding.BucketRanges, r => r.ShardNumber == 2);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MovingTheFirstBucketOfTheLastRangeToANonAdjacentShardKeepsValidRanges()
        {
            var record = CreateRecord((0, 0), (349526, 1), (699051, 2));

            MoveRange(record, 699051, 699051, toShard: 0);

            AssertOwner(record, 699051, 699051, expectedShard: 0);
            AssertOwner(record, 699052, LastBucket, expectedShard: 2);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MovingBucketZeroBackWhenTheFirstRangeHasASingleBucketKeepsValidRanges()
        {
            var record = CreateRecord((0, 0), (524288, 1));

            // e.g. a range move of 0-32767 to shard 1 that was cancelled after its first bucket
            MoveRange(record, 0, 0, toShard: 1);
            MoveRange(record, 0, 32767, toShard: 0);

            AssertOwner(record, 0, 524287, expectedShard: 0);
            Assert.Equal(2, record.Sharding.BucketRanges.Count);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MovingBucketsOnPrefixedBlockEdgesKeepsValidRanges()
        {
            var record = CreateRecord((0, 0), (524288, 1));
            AddPrefix(record, "a/", 0, 1); // block 1: N -> 0, N + 524288 -> 1

            MoveRange(record, N, N, toShard: 1);                       // first bucket of a prefixed block, same shard as the previous block's last range
            MoveRange(record, 2 * N - 1, 2 * N - 1, toShard: 0);       // last bucket of a prefixed block
            MoveRange(record, LastBucket, LastBucket, toShard: 0);     // last bucket of the regular block

            AssertOwner(record, N, N, expectedShard: 1);
            AssertOwner(record, N + 1, N + 524287, expectedShard: 0);
            AssertOwner(record, 2 * N - 1, 2 * N - 1, expectedShard: 0);
            AssertOwner(record, LastBucket, LastBucket, expectedShard: 0);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void MovingTheStuckBucketRepairsARecordLeftByOlderVersions()
        {
            // 'ShardBalanceTest' from the support case: bucket 1048575 was stuck at Moved (#1 -> #2)
            var record = CreateRecord((0, 0), (524288, 1), (1015808, 2), (LastBucket, 0), (LastBucket, 1));

            record.MoveBucket(LastBucket, 2);

            Assert.Equal("0->0, 524288->1, 1015808->2", Format(record.Sharding.BucketRanges));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void ShardWithOnlyAZeroWidthEntryCanBeDeleted()
        {
            // 'ShardBalanceTest3' from the support case: shard 2 owns nothing but still has a zero-width entry
            var record = CreateRecord((0, 0), (524288, 1), (LastBucket, 2), (LastBucket, 1));

            DeleteLastCopyOfShard(record, shardNumber: 2);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void DeletingTheLastCopyOfAShardRemovesItsZeroWidthEntries()
        {
            var record = CreateRecord((0, 0), (524288, 1), (LastBucket, 2), (LastBucket, 1));

            DeleteLastCopyOfShard(record, shardNumber: 2);

            Assert.DoesNotContain(record.Sharding.BucketRanges, r => r.ShardNumber == 2);
            Assert.Equal("0->0, 524288->1", Format(record.Sharding.BucketRanges));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void ConfirmingTheStuckMigrationCompletesItOnceTheClusterIsUpgraded()
        {
            var record = CreateStuckMigrationRecord();

            CreateConfirm(useNormalizedBucketRanges: true).UpdateDatabaseRecord(record, 20_000_000);

            Assert.Equal(MigrationStatus.OwnershipTransferred, record.Sharding.BucketMigrations[LastBucket].Status);
            Assert.Equal("0->0, 524288->1, 1015808->2", Format(record.Sharding.BucketRanges));
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void ConfirmCreatedInAMixedClusterKeepsTheLegacyBehavior()
        {
            // every node must apply the same Raft entry the same way, so a command created before all nodes support
            // the normalized bucket ranges still runs the old MoveBucket (which fails on this record, as in the support case)
            var record = CreateStuckMigrationRecord();

            var e = Assert.Throws<InvalidOperationException>(() => CreateConfirm(useNormalizedBucketRanges: false).UpdateDatabaseRecord(record, 20_000_000));

            Assert.Contains("Overlap detected", e.Message);
        }

        [RavenFact(RavenTestCategory.Sharding)]
        public void ShardDeletionCreatedInAMixedClusterKeepsTheLegacyCheck()
        {
            var record = CreateRecord((0, 0), (524288, 1), (LastBucket, 2), (LastBucket, 1));

            var e = Assert.Throws<RachisApplyException>(() => DeleteLastCopyOfShard(record, shardNumber: 2, useNormalizedBucketRanges: false));

            Assert.Contains("still contains buckets", e.Message);
        }

        private static void AddPrefix(DatabaseRecord record, string prefix, params int[] shards)
        {
            new AddPrefixedShardingSettingCommand(new PrefixedShardingSetting(prefix) { Shards = shards.ToList() }, record.DatabaseName, Guid.NewGuid().ToString())
                .UpdateDatabaseRecord(record, 0);
        }

        private static void DeleteLastCopyOfShard(DatabaseRecord record, int shardNumber, bool useNormalizedBucketRanges = true)
        {
            var command = new DeleteDatabaseCommand(ShardHelper.ToShardName(record.DatabaseName, shardNumber), Guid.NewGuid().ToString())
            {
                FromNodes = new[] { "A" },
                ClusterNodes = new[] { "A" },
                HardDelete = true,
                UseNormalizedBucketRanges = useNormalizedBucketRanges
            };

            command.UpdateDatabaseRecord(record, 1);
        }

        // 'ShardBalanceTest' from the support case, with bucket 1048575 stuck at Moved (#1 -> #2)
        private static DatabaseRecord CreateStuckMigrationRecord()
        {
            var record = CreateRecord((0, 0), (524288, 1), (1015808, 2), (LastBucket, 0), (LastBucket, 1));
            record.Sharding.BucketMigrations[LastBucket] = new ShardBucketMigration
            {
                Bucket = LastBucket,
                SourceShard = 1,
                DestinationShard = 2,
                MigrationIndex = 14544566,
                Status = MigrationStatus.Moved
            };
            return record;
        }

        private static DestinationMigrationConfirmCommand CreateConfirm(bool useNormalizedBucketRanges) =>
            new(LastBucket, 14544566, "A", "MoveBucketBoundary", ShardingStore.GenerateDestinationMigrationConfirmRaftId(LastBucket, 14544566, "A"), useNormalizedBucketRanges);

        private static DatabaseRecord CreateRecord(params (int Start, int Shard)[] ranges)
        {
            var shards = ranges.Select(r => r.Shard).Distinct()
                .ToDictionary(s => s, _ => new DatabaseTopology { Members = new List<string> { "A" }, PriorityOrder = new List<string>(), ReplicationFactor = 1 });

            return new DatabaseRecord("MoveBucketBoundary")
            {
                Sharding = new ShardingConfiguration
                {
                    Shards = shards,
                    Prefixed = new List<PrefixedShardingSetting>(),
                    BucketMigrations = new Dictionary<int, ShardBucketMigration>(),
                    BucketRanges = ranges.Select(r => new ShardBucketRange { BucketRangeStart = r.Start, ShardNumber = r.Shard }).ToList()
                }
            };
        }

        // Same order as ReshardingHandler: one bucket at a time, ascending
        private static void MoveRange(DatabaseRecord record, int fromBucket, int toBucket, int toShard)
        {
            for (var bucket = fromBucket; bucket <= toBucket; bucket++)
            {
                var before = Format(record.Sharding.BucketRanges);
                try
                {
                    record.MoveBucket(bucket, toShard);
                }
                catch (Exception e)
                {
                    throw new InvalidOperationException($"MoveBucket({bucket}, {toShard}) threw on ranges [{before}]: {e.Message}", e);
                }

                AssertValidRanges(record.Sharding.BucketRanges, $"after MoveBucket({bucket}, {toShard}) on [{before}]");
            }
        }

        private static int Block(int bucket) => bucket / N;

        // Stricter than the 7.2.7 ShardHelper.ValidateBucketsMapping, which skips the last entry
        private static void AssertValidRanges(List<ShardBucketRange> ranges, string context)
        {
            Assert.True(ranges[0].BucketRangeStart == 0, $"First range must start at 0 {context}: [{Format(ranges)}]");

            for (var i = 1; i < ranges.Count; i++)
            {
                Assert.True(ranges[i].BucketRangeStart > ranges[i - 1].BucketRangeStart,
                    $"Range {i} does not start after range {i - 1} (zero-width, overlapping or unsorted entry) {context}: [{Format(ranges)}]");

                if (Block(ranges[i].BucketRangeStart) == Block(ranges[i - 1].BucketRangeStart))
                {
                    Assert.True(ranges[i].ShardNumber != ranges[i - 1].ShardNumber,
                        $"Ranges {i - 1} and {i} are on the same shard and were not merged {context}: [{Format(ranges)}]");
                }
                else
                {
                    Assert.True(ranges[i].BucketRangeStart % N == 0, $"Prefixed block of range {i} does not start at its block start {context}: [{Format(ranges)}]");
                }
            }
        }

        private static void AssertOwner(DatabaseRecord record, int fromBucket, int toBucket, int expectedShard)
        {
            var ranges = record.Sharding.BucketRanges;
            for (var i = 0; i < ranges.Count; i++)
            {
                var start = ranges[i].BucketRangeStart;
                var blockEnd = (Block(start) + 1) * N - 1;
                var end = i + 1 < ranges.Count ? Math.Min(ranges[i + 1].BucketRangeStart - 1, blockEnd) : blockEnd;
                if (end < fromBucket || start > toBucket)
                    continue;

                Assert.True(ranges[i].ShardNumber == expectedShard,
                    $"Buckets {Math.Max(start, fromBucket)}-{Math.Min(end, toBucket)} are on shard {ranges[i].ShardNumber}, expected {expectedShard}: [{Format(ranges)}]");
            }
        }

        private static string Format(List<ShardBucketRange> ranges) => string.Join(", ", ranges.Select(r => $"{r.BucketRangeStart}->{r.ShardNumber}"));
    }
}
