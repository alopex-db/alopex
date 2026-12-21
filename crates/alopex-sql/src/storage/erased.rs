use alopex_core::async_runtime::{BoxFuture, BoxStream, MaybeSend};
use uuid::Uuid;

use crate::executor::{ExecutionResult, Result, Row};
use crate::planner::{LogicalPlan, PlannedStatement};
use crate::storage::AsyncSqlTransaction;

/// Object-safe async SQL transaction for type erasure.
pub trait ErasedAsyncSqlTransaction: MaybeSend + 'static {
    fn execute<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<ExecutionResult>>;
    fn execute_multi<'a>(&'a mut self, sql: &'a str)
    -> BoxFuture<'a, Result<Vec<ExecutionResult>>>;
    /// Executes SQL while attaching an optional private diagnostic trace ID.
    fn execute_multi_with_trace<'a>(
        &'a mut self,
        sql: &'a str,
        _trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, Result<Vec<ExecutionResult>>> {
        self.execute_multi(sql)
    }
    /// Executes plans already produced for `sql`.
    ///
    /// The default parses `sql` again.
    fn execute_plans_with_trace<'a>(
        &'a mut self,
        plans: Vec<LogicalPlan>,
        sql: &'a str,
        trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, Result<Vec<ExecutionResult>>> {
        let _ = plans;
        self.execute_multi_with_trace(sql, trace_id)
    }
    fn query<'a>(&'a self, sql: &'a str) -> BoxStream<'a, Result<Row>>;
    fn plan_for_routing<'a>(&'a self, sql: &'a str)
    -> BoxFuture<'a, Result<Vec<PlannedStatement>>>;
    fn wait_for_idle(&self) -> BoxFuture<'_, Result<()>>;
    fn commit_boxed(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
    fn rollback_boxed(self: Box<Self>) -> BoxFuture<'static, Result<()>>;
}

impl<T> ErasedAsyncSqlTransaction for T
where
    T: AsyncSqlTransaction<'static> + MaybeSend + 'static,
{
    fn execute<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<ExecutionResult>> {
        self.async_execute(sql)
    }

    fn execute_multi<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<Vec<ExecutionResult>>> {
        self.async_execute_multi(sql)
    }

    fn execute_multi_with_trace<'a>(
        &'a mut self,
        sql: &'a str,
        trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, Result<Vec<ExecutionResult>>> {
        self.async_execute_multi_with_trace(sql, trace_id)
    }

    fn execute_plans_with_trace<'a>(
        &'a mut self,
        plans: Vec<LogicalPlan>,
        sql: &'a str,
        trace_id: Option<Uuid>,
    ) -> BoxFuture<'a, Result<Vec<ExecutionResult>>> {
        self.async_execute_plans_with_trace(plans, sql, trace_id)
    }

    fn query<'a>(&'a self, sql: &'a str) -> BoxStream<'a, Result<Row>> {
        self.async_query(sql)
    }

    fn plan_for_routing<'a>(
        &'a self,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<Vec<PlannedStatement>>> {
        self.async_plan_for_routing(sql)
    }

    fn wait_for_idle(&self) -> BoxFuture<'_, Result<()>> {
        self.async_wait_for_idle()
    }

    fn commit_boxed(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        (*self).async_commit()
    }

    fn rollback_boxed(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        (*self).async_rollback()
    }
}
