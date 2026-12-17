using System;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Microsoft.Extensions.Primitives;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL;
using Raven.Server.Documents.Handlers.Processors.Databases;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.Handlers.Processors.OngoingTasks
{
    internal abstract class AbstractOngoingTasksHandlerProcessorForAddEtl<TRequestHandler, TOperationContext> : AbstractHandlerProcessorForUpdateDatabaseConfiguration<BlittableJsonReaderObject, TRequestHandler, TOperationContext>
        where TOperationContext : JsonOperationContext
        where TRequestHandler : AbstractDatabaseRequestHandler<TOperationContext>
    {
        private long _taskId;
        private StringValues _scriptsToResetAfterUpdate;
        protected AbstractOngoingTasksHandlerProcessorForAddEtl([NotNull] TRequestHandler requestHandler)
            : base(requestHandler)
        {
        }

        protected override void OnBeforeResponseWrite(TransactionOperationContext _, DynamicJsonValue responseJson, BlittableJsonReaderObject configuration, long index)
        {
            _taskId = index;

            responseJson[nameof(EtlConfiguration<ConnectionString>.TaskId)] = _taskId;
        }

        protected override void OnBeforeUpdateConfiguration(ref BlittableJsonReaderObject configuration, JsonOperationContext context)
        {
            AssertCanAddOrUpdateEtl(ref configuration);
        }

        protected override async ValueTask OnAfterUpdateConfiguration(TransactionOperationContext _, BlittableJsonReaderObject configuration, string raftRequestId)
        {
            RequestHandler.LogTaskToAudit(Web.RequestHandler.AddEtlDebugTag, _taskId, configuration);

            if (_scriptsToResetAfterUpdate.Count == 0)
                return;

            configuration.TryGet(nameof(RavenEtlConfiguration.Name), out string etlConfigurationName);

            using (RequestHandler.ServerStore.ContextPool.AllocateOperationContext(out TransactionOperationContext ctx))
            using (ctx.OpenReadTransaction())
            {
                foreach (var script in _scriptsToResetAfterUpdate)
                {
                    await RequestHandler.ServerStore.RemoveEtlProcessState(ctx, RequestHandler.DatabaseName, etlConfigurationName, script, $"{raftRequestId}/{script}");
                }
            }
        }

        protected override Task<(long Index, object Result)> OnUpdateConfiguration(TransactionOperationContext context, BlittableJsonReaderObject configuration, string raftRequestId)
        {
            var id = RequestHandler.GetLongQueryString("id", required: false);
            var scriptsToReset = RequestHandler.GetStringValuesQueryString("reset", required: false);

            if (id == null)
            {
                _scriptsToResetAfterUpdate = scriptsToReset;
                return RequestHandler.ServerStore.AddEtl(context, RequestHandler.DatabaseName, configuration, raftRequestId);
            }

            if (scriptsToReset.Count == 0)
                return RequestHandler.ServerStore.UpdateEtl(context, RequestHandler.DatabaseName, id.Value, configuration, raftRequestId);

            if (RequestHandler.ServerStore.Engine.CommandsVersionManager.CurrentClusterMinimalVersion < ClusterCommandsVersionManager.EtlProcessStateResetVersion)
            {
                _scriptsToResetAfterUpdate = scriptsToReset;
                return RequestHandler.ServerStore.UpdateEtl(context, RequestHandler.DatabaseName, id.Value, configuration, raftRequestId);
            }

            return RequestHandler.ServerStore.UpdateEtl(context, RequestHandler.DatabaseName, id.Value, configuration, raftRequestId, scriptsToReset.ToArray());
        }

        protected  virtual void AssertCanAddOrUpdateEtl(ref BlittableJsonReaderObject etlConfiguration)
        {
            switch (EtlConfiguration<ConnectionString>.GetEtlType(etlConfiguration))
            {
                case EtlType.Raven:
                    RequestHandler.ServerStore.LicenseManager.AssertCanAddRavenEtl();
                    break;
                case EtlType.Sql:
                    RequestHandler.ServerStore.LicenseManager.AssertCanAddSqlEtl();
                    break;
                case EtlType.Olap:
                    RequestHandler.ServerStore.LicenseManager.AssertCanAddOlapEtl();
                    break;
                case EtlType.ElasticSearch:
                    RequestHandler.ServerStore.LicenseManager.AssertCanAddElasticSearchEtl();
                    break;
                case EtlType.Queue:
                    RequestHandler.ServerStore.LicenseManager.AssertCanAddQueueEtl();
                    break;
                default:
                    throw new NotSupportedException($"Unknown ETL configuration type. Configuration: {etlConfiguration}");
            }
        }
    }
}
