use std::{
    any::Any,
    collections::Bound,
    fmt::{Debug, Formatter},
    path::PathBuf,
    pin::{pin, Pin},
    sync::Arc,
    task::{Context, Poll},
};
use async_trait::async_trait;

use datafusion::{
    arrow::{datatypes::SchemaRef, record_batch::RecordBatch},
    arrow::util::pretty,
    catalog::Session,
    common::internal_err,
    datasource::{TableProvider, TableType},
    error::{DataFusionError, Result},
    execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext},
    physical_expr::EquivalenceProperties,
    physical_plan::{
        execute_stream, execution_plan::Boundedness, DisplayAs, DisplayFormatType, ExecutionPlan,
        PlanProperties,
    },
    prelude::*,
    sql::parser::DFParser,
};

use futures_core::Stream;

use tonbo::{executor::tokio::TokioExecutor, record::Schema, ArrowArrays, DbOption, DB, record::Record, executor::Executor, };

struct TonboTableProvider<R, E>
where
    R: Record,
    <R::Schema as Schema>::Columns: Send + Sync,
    E: Executor,
{
    db: Arc<DB<R, E>>,
}

struct TonboTableExec<R, E>
where
    R: Record,
    <R::Schema as Schema>::Columns: Send + Sync,
    E: Executor,
{
    cache: PlanProperties,
    db: Arc<DB<R, E>>,
    projection: Option<Vec<usize>>,
    limit: Option<usize>,
    range: (
        Bound<<R::Schema as Schema>::Key>,
        Bound<<R::Schema as Schema>::Key>,
    ),
}

struct TonboTableStream
{
    stream: Pin<Box<dyn Stream<Item = Result<RecordBatch, DataFusionError>> + Send>>,
}

impl<R, E> std::fmt::Debug for TonboTableProvider<R, E>
where
    R: Record,
    <R::Schema as Schema>::Columns: Send + Sync,
    E: Executor,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TonboTableProvider")
            .field("db", &"Tonbo")
            .finish()
    }
}

#[async_trait]
impl<R, E> TableProvider for TonboTableProvider<R, E>
where
    R: Record,
    <R::Schema as Schema>::Columns: Send + Sync,
    E: Executor + Send + Sync + 'static,
{
       fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.db.arrow_schema().clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // let mut exec = MusicExec::new(self.db.clone(), projection);

        // // TODO: filters to range detach
        // // exec.range =
        // exec.projection = projection.cloned();
        // if let Some(projection) = exec.projection.as_mut() {
        //     for index in projection {
        //         *index = index.checked_sub(2).unwrap_or(0);
        //     }
        // }

        // exec.limit = limit;

        // Ok(Arc::new(exec))
        todo!()
    }
}
