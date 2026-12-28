use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::dataframe::DataFrame;
use datafusion::datasource::MemTable;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::{LogicalPlan, WriteOp};
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, collect, execute_stream};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::{DFParser, Statement};
use futures_util::{StreamExt, TryStreamExt, stream};
use metalake_datafusion::{MetaLake, MetaLakeOptions, Source, WrittenRow};
#[cfg(not(feature = "distributed"))]
use metalake_errors::BuildFeatureNotEnabled;
use metalake_errors::{
    CannotDropSessionRef, Cause, ChangeFeedRowsNotAvailable, InternalErrorClient, InternalErrorPlan,
    InvalidDeleteFilter, MissingStatement, RefNotFound, SessionPointReadOnly,
};
use metalake_errors_transport::{codec::datafusion::tunnel, report::Report};

use crate::write::{Details, TablePath, Written};
use crate::{Error, Lake, Result};

#[derive(Debug)]
pub enum Step {
    Statement(Statement),
    Pipeline(crate::pipeline::Verb),
    Ref(crate::refs_sql::RefVerb),
    Catalog(crate::catalogs_sql::CatalogVerb),
    Register(crate::register_sql::RegisterVerb),
    RemotePath(crate::remote_path_sql::RemotePathVerb),
    Partition(crate::partition_sql::PartitionVerb),
    Using(crate::Using),
    Choose(String),
}

impl Step {
    pub fn engine(&self) -> Option<&str> {
        match self {
            Step::Statement(_)
            | Step::Pipeline(_)
            | Step::Ref(_)
            | Step::Catalog(_)
            | Step::Register(_)
            | Step::RemotePath(_)
            | Step::Partition(_) => None,
            Step::Using(using) => Some(&using.engine),
            Step::Choose(engine) => (engine != crate::OWN).then_some(engine.as_str()),
        }
    }
}

#[derive(Debug)]
pub struct SourcedStep {
    pub text: String,
    pub step: Step,
}

pub(crate) fn client_verb(text: &str) -> Result<Option<Step>> {
    if let Some(verb) = crate::pipeline::sql::verb_of(text)? {
        return Ok(Some(Step::Pipeline(verb)));
    }
    if let Some(verb) = crate::catalogs_sql::catalog_verb_of(text)? {
        return Ok(Some(Step::Catalog(verb)));
    }
    if let Some(verb) = crate::register_sql::register_verb_of(text)? {
        return Ok(Some(Step::Register(verb)));
    }
    if let Some(verb) = crate::remote_path_sql::remote_path_verb_of(text)? {
        return Ok(Some(Step::RemotePath(verb)));
    }
    if let Some(verb) = crate::partition_sql::partition_verb_of(text)? {
        return Ok(Some(Step::Partition(verb)));
    }
    Ok(crate::refs_sql::ref_verb_of(text)?.map(Step::Ref))
}

pub struct Session {
    engine: MetaLake,
    context: SessionContext,
    lake: Lake,
    remotes: crate::engine::Remotes,
}

fn is_read(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Repartition(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::TableScan(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::Distinct(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::DescribeTable(_)
    )
}

#[cfg(feature = "distributed")]
async fn distributed(engine: &MetaLake, url: &str) -> Result<SessionContext> {
    metalake_ballista::session(engine, url)
        .await
        .map_err(metalake_errors_transport::codec::datafusion::report)
}

#[cfg(not(feature = "distributed"))]
async fn distributed(_: &MetaLake, url: &str) -> Result<SessionContext> {
    Err(Error::new(
        BuildFeatureNotEnabled::new("distributed").path(url).distributed(),
    ))
}

struct Query {
    state: SessionState,
    plan: LogicalPlan,
}

impl Query {
    fn new(frame: DataFrame) -> DataFusionResult<Self> {
        let (state, plan) = frame.into_parts();
        let plan = state.optimize(&plan)?;
        Ok(Self { state, plan })
    }

    async fn plan(&self) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let planner = self.state.query_planner();
        planner.create_physical_plan(&self.plan, &self.state).await
    }
}

pub struct Prepared {
    plan: Arc<dyn ExecutionPlan>,
    task: Arc<TaskContext>,
    read: bool,
    query: Option<Arc<Query>>,
    ran: AtomicBool,
}

impl Prepared {
    pub fn from_stream(schema: SchemaRef, rows: crate::Changes) -> Result<Self> {
        let once = Arc::new(Once {
            schema: schema.clone(),
            rows: std::sync::Mutex::new(Some(rows)),
        });
        let plan = StreamingTableExec::try_new(schema, vec![once], None, Vec::<LexOrdering>::new(), false, None)
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        Ok(Self {
            plan: Arc::new(plan),
            task: Arc::new(TaskContext::default()),
            read: true,
            query: None,
            ran: AtomicBool::new(false),
        })
    }

    pub fn from_batches(schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<Self> {
        let plan = MemorySourceConfig::try_new_exec(&[batches], schema, None)
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        Ok(Self {
            plan,
            task: Arc::new(TaskContext::default()),
            read: true,
            query: None,
            ran: AtomicBool::new(false),
        })
    }

    pub fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }

    pub fn is_read(&self) -> bool {
        self.read
    }

    pub fn read(&self) -> Result<SendableRecordBatchStream> {
        let ran = self.ran.swap(true, Ordering::Relaxed);
        let Some(query) = self.query.as_ref().filter(|_| ran) else {
            return execute_stream(self.plan.clone(), self.task.clone())
                .map_err(metalake_errors_transport::codec::datafusion::report);
        };
        let (query, task) = (query.clone(), self.task.clone());
        let rows = stream::once(async move { execute_stream(query.plan().await?, task) }).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }
}

impl Session {
    pub async fn new(lake: &Lake) -> Result<Self> {
        let engine = MetaLake::new(lake.catalog.clone(), lake.storage()?).await?;
        let context = match lake.scheduler() {
            Some(url) => distributed(&engine, &url).await?,
            None => engine
                .context()
                .map_err(metalake_errors_transport::codec::datafusion::report)?,
        };
        Ok(Self {
            engine,
            context,
            lake: lake.clone(),
            remotes: Default::default(),
        })
    }

    pub fn on_ref(&self, name: &str) {
        MetaLake::on_ref(&self.context, name);
    }

    pub async fn picture_point(&self, on: &str) {
        let _ = self.engine.picture_point(on).await;
    }

    pub fn current_ref(&self) -> String {
        MetaLake::current_ref(&self.context)
    }

    fn live(&self, what: &str) -> Result<()> {
        if self.current_ref() == self.current_ref_name() {
            return Ok(());
        }
        Err(Error::new(SessionPointReadOnly::new(
            self.current_ref(),
            what,
            self.current_ref_name(),
        )))
    }

    fn current_ref_name(&self) -> String {
        let on = self.current_ref();
        metalake::path::split_point(&on).map_or(on.clone(), |(name, _)| name.to_string())
    }

    pub fn parse(text: &str) -> Result<Vec<Statement>> {
        let statements = DFParser::parse_sql(text).map_err(metalake_errors_transport::codec::datafusion::report)?;
        if statements.is_empty() {
            return Err(Error::new(MissingStatement::new().empty_text()));
        }
        Ok(statements.into())
    }

    fn context_on(&self, on: &str) -> Result<SessionContext> {
        if self.current_ref() == on {
            return Ok(self.context.clone());
        }
        let context = self
            .engine
            .context()
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        MetaLake::on_ref(&context, on);
        Ok(context)
    }

    pub async fn prepare(&self, statement: Statement) -> Result<Prepared> {
        self.prepare_in(&self.context.clone(), statement).await
    }

    pub async fn prepare_on(&self, text: &str, on: &str) -> Result<Prepared> {
        let [statement] = <[Statement; 1]>::try_from(Self::parse(text)?)
            .map_err(|_| Error::new(InternalErrorPlan::generated_statement_mismatch()))?;
        self.prepare_in(&self.context_on(on)?, statement).await
    }

    async fn prepare_in(&self, context: &SessionContext, statement: Statement) -> Result<Prepared> {
        let frame = self
            .engine
            .execute(context, statement)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        let task = Arc::new(frame.task_ctx());
        let read = is_read(frame.logical_plan());
        let query = Query::new(frame).map_err(metalake_errors_transport::codec::datafusion::report)?;
        let plan = query
            .plan()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        if read {
            return Ok(Prepared {
                plan,
                task,
                read,
                query: Some(Arc::new(query)),
                ran: AtomicBool::new(false),
            });
        }
        let schema = plan.schema();
        let answer = collect(plan, task.clone())
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        let plan = MemorySourceConfig::try_new_exec(&[answer], schema, None)
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        Ok(Prepared {
            plan,
            task,
            read,
            query: None,
            ran: AtomicBool::new(false),
        })
    }

    pub async fn delete(&self, path: &TablePath, filter: &str, details: Details) -> Result<Written> {
        let text = format!("delete from {} where {filter}", path.quoted());
        let statements = Self::parse(&text)
            .map_err(|e| Error::new(InvalidDeleteFilter::new(filter).cause(Cause::of(e)).malformed()))?;
        let [statement] = <[Statement; 1]>::try_from(statements)
            .map_err(|_| Error::new(InvalidDeleteFilter::new(filter).not_single_delete()))?;
        let frame = self
            .engine
            .execute(&self.context_on(&path.on)?, statement)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        let LogicalPlan::Dml(delete) = frame.logical_plan() else {
            return Err(Error::new(InvalidDeleteFilter::new(filter).not_single_delete()));
        };
        if delete.op != WriteOp::Delete || delete.table_name.table() != path.name {
            return Err(Error::new(InvalidDeleteFilter::new(filter).not_single_delete()));
        }
        let row = self.run_with(frame, details).await?;
        Ok(Written::of_statement(row.outcome, row.count))
    }

    async fn run_with(&self, frame: DataFrame, details: Details) -> Result<WrittenRow> {
        let task = frame.task_ctx();
        let (author, message, idempotent) = details.asked();
        let config = MetaLakeOptions::commit(task.session_config().clone(), author, message, idempotent);
        let task = Arc::new(task.with_session_config(config));
        let plan = frame
            .create_physical_plan()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        let batches = collect(plan, task)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        let batch = batches
            .iter()
            .find(|b| b.num_rows() > 0)
            .ok_or_else(|| Error::new(InternalErrorClient::unexpected_write_response()))?;
        WrittenRow::of(batch).map_err(metalake_errors_transport::codec::datafusion::report)
    }

    pub(crate) fn source(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<Source> {
        Ok(self.engine.source(Arc::new(
            MemTable::try_new(schema, vec![batches]).map_err(metalake_errors_transport::codec::datafusion::report)?,
        )))
    }

    pub(crate) async fn has_rows(&self, text: &str) -> Result<bool> {
        let frame = self
            .context
            .sql(text)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        Ok(frame
            .limit(0, Some(1))
            .map_err(metalake_errors_transport::codec::datafusion::report)?
            .count()
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?
            > 0)
    }

    pub(crate) async fn merge(&self, text: &str, on: &str, details: Details) -> Result<Written> {
        let [statement] = <[Statement; 1]>::try_from(Self::parse(text)?)
            .map_err(|_| Error::new(InternalErrorPlan::generated_statement_mismatch()))?;
        let frame = self
            .engine
            .execute(&self.context_on(on)?, statement)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::report)?;
        let row = self.run_with(frame, details).await?;
        Ok(Written::of_statement(row.outcome, row.count).merged(row.inserted, row.updated))
    }

    pub fn steps(text: &str) -> Result<Vec<Step>> {
        Ok(Self::sourced_steps(text)?.into_iter().map(|s| s.step).collect())
    }

    pub fn sourced_steps(text: &str) -> Result<Vec<SourcedStep>> {
        use crate::engine::Placed;
        let pieces = crate::pipeline::sql::pieces(text);
        let mut chosen = None;
        let mut placed = Vec::with_capacity(pieces.len());
        for piece in &pieces {
            let place = crate::engine::place(piece, &mut chosen)?;
            let verb = match &place {
                Placed::Own(sql) => client_verb(sql)?,
                _ => None,
            };
            placed.push((piece.trim().to_string(), place, verb));
        }
        let written = |statement: &Statement| statement.to_string();
        let lakes_alone = placed.iter().all(|(piece, place, verb)| {
            matches!(place, Placed::Own(sql) if sql.trim() == piece.as_str()) && verb.is_none()
        });
        if lakes_alone {
            let statements = Self::parse(text)?;
            let one_to_one = statements.len() == placed.len();
            return Ok(statements
                .into_iter()
                .enumerate()
                .map(|(at, statement)| SourcedStep {
                    text: if one_to_one {
                        placed[at].0.clone()
                    } else {
                        written(&statement)
                    },
                    step: Step::Statement(statement),
                })
                .collect());
        }
        let mut steps = Vec::new();
        for (piece, place, verb) in placed {
            match (place, verb) {
                (Placed::Chosen(engine), _) => steps.push(SourcedStep {
                    text: piece,
                    step: Step::Choose(engine),
                }),
                (Placed::Other(using), _) => steps.push(SourcedStep {
                    text: piece,
                    step: Step::Using(using),
                }),
                (Placed::Own(_), Some(step)) => steps.push(SourcedStep { text: piece, step }),
                (Placed::Own(sql), None) => {
                    let statements = Self::parse(&sql)?;
                    let one = statements.len() == 1;
                    steps.extend(statements.into_iter().map(|statement| SourcedStep {
                        text: if one { piece.clone() } else { written(&statement) },
                        step: Step::Statement(statement),
                    }));
                }
            }
        }
        Ok(steps)
    }

    pub async fn step(&self, step: Step) -> Result<Prepared> {
        match step {
            Step::Statement(statement) => self.prepare(statement).await,
            Step::Pipeline(verb) => {
                if matches!(verb, crate::pipeline::Verb::Create { .. }) {
                    self.live("CREATE PIPELINE")?;
                }
                crate::pipeline::sql::run(&self.lake, verb, &self.current_ref_name()).await
            }
            Step::Ref(verb) => self.run_ref(verb).await,
            Step::Catalog(verb) => {
                if !matches!(verb, crate::catalogs_sql::CatalogVerb::Show) {
                    self.live("a catalog's change")?;
                }
                let on = self.lake.find_ref(&self.current_ref()).await?;
                let answer = crate::catalogs_sql::run(&on, verb).await;
                let _ = self.engine.refresh().await;
                answer
            }
            Step::Register(verb) => {
                self.live("REGISTER TABLE")?;
                let answer = crate::register_sql::run(&self.lake, verb, &self.current_ref_name()).await;
                let _ = self.engine.refresh().await;
                answer
            }
            Step::RemotePath(verb) => crate::remote_path_sql::run(&self.lake, verb).await,
            Step::Partition(verb) => {
                let normalize = self
                    .context
                    .state()
                    .config()
                    .options()
                    .sql_parser
                    .enable_ident_normalization;
                let name = datafusion::sql::sqlparser::ast::ObjectName::from(verb.table.clone());
                let name = datafusion::sql::planner::object_name_to_table_reference(name, normalize)
                    .map_err(metalake_errors_transport::codec::datafusion::report)?;
                let change = verb.change(normalize);
                self.engine
                    .alter_partitioning(&self.context, name, std::slice::from_ref(&change))
                    .await
                    .map_err(metalake_errors_transport::codec::datafusion::report)?;
                Prepared::from_batches(Arc::new(datafusion::arrow::datatypes::Schema::empty()), Vec::new())
            }
            Step::Using(using) => {
                crate::engine::run_using(&self.lake, &self.current_ref(), &using, &self.remotes).await
            }
            Step::Choose(_) => {
                Prepared::from_batches(Arc::new(datafusion::arrow::datatypes::Schema::empty()), Vec::new())
            }
        }
    }

    async fn run_ref(&self, verb: crate::refs_sql::RefVerb) -> Result<Prepared> {
        use crate::refs_sql::{RefVerb, dropped_rows, log_rows, merge_rows, ref_rows, retain_rows};
        let lake = &self.lake;
        let named = |refs: Vec<crate::refs::RefInfo>, name: &str| -> Vec<crate::refs::RefInfo> {
            refs.into_iter().filter(|r| r.name == name).collect()
        };
        match verb {
            RefVerb::Create {
                kind,
                name,
                from,
                if_not_exists,
            } => {
                if if_not_exists && lake.has_ref(&name).await? {
                    return ref_rows(&named(lake.refs(Some(kind)).await?, &name));
                }
                let created = lake.create_ref(kind, &name, from.as_deref()).await?;
                self.refresh().await?;
                ref_rows(&[created])
            }
            RefVerb::Drop { kind, name, if_exists } => {
                if name == self.current_ref_name() {
                    return Err(Error::new(CannotDropSessionRef::new(name)));
                }
                if if_exists && named(lake.refs(Some(kind)).await?, &name).is_empty() {
                    return dropped_rows(None);
                }
                lake.delete_ref(kind, &name).await?;
                self.refresh().await?;
                dropped_rows(Some(&name))
            }
            RefVerb::Merge(request) => {
                let outcome = lake.merge(&request).await?;
                if !request.check {
                    self.refresh().await?;
                }
                merge_rows(&outcome)
            }
            RefVerb::Show(kind) => ref_rows(&lake.refs(Some(kind)).await?),
            RefVerb::Log { on, limit } => {
                let on = on.unwrap_or_else(|| self.current_ref_name());
                log_rows(&lake.commits(&on, limit).await?)
            }
            RefVerb::Use { kind, name, at } => {
                let found = named(lake.refs(Some(kind)).await?, &name);
                if found.is_empty() {
                    let kind = match kind {
                        crate::refs::RefKind::Branch => "branch",
                        crate::refs::RefKind::Tag => "tag",
                    };
                    return Err(Error::new(RefNotFound::new(name).kind(kind).session()));
                }
                match at {
                    Some(at) => {
                        let on = format!("{name}@{at}");
                        self.picture_point(&on).await;
                        self.on_ref(&on);
                    }
                    None => self.on_ref(&name),
                }
                ref_rows(&found)
            }
            RefVerb::Retain { name, retention, .. } => {
                lake.retain(&name, &retention).await?;
                retain_rows(Some(&name), &retention, None)
            }
            RefVerb::Grace(grace) => {
                lake.set_grace(grace).await?;
                retain_rows(None, &metalake::Retention::default(), Some(grace))
            }
        }
    }

    pub async fn run(&self, text: &str) -> Result<Prepared> {
        let mut last = None;
        for step in Self::steps(text)? {
            last = Some(self.step(step).await?);
        }
        last.ok_or_else(|| Error::new(MissingStatement::new().empty_text()))
    }

    pub async fn refresh(&self) -> Result<()> {
        self.engine.refresh().await
    }
}

struct Once {
    schema: SchemaRef,
    rows: std::sync::Mutex<Option<crate::Changes>>,
}

impl std::fmt::Debug for Once {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Once").field("schema", &self.schema).finish()
    }
}

impl PartitionStream for Once {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let rows = self.rows.lock().expect("rows are only taken").take();
        let rows: futures_util::stream::BoxStream<'static, datafusion::error::Result<RecordBatch>> = match rows {
            Some(rows) => rows.map_err(|e| DataFusionError::External(Box::new(e))).boxed(),
            None => futures_util::stream::once(async { Err(tunnel(Report::new(ChangeFeedRowsNotAvailable::new(0)))) })
                .boxed(),
        };
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rows))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(text: &str) -> Vec<String> {
        Session::sourced_steps(text)
            .unwrap()
            .into_iter()
            .map(|s| s.text)
            .collect()
    }

    #[test]
    fn each_step_keeps_the_text_it_was_written_as() {
        assert_eq!(
            texts("create table demo.t (a int);\n  insert into demo.t values (1) ;\nselect a from demo.t"),
            [
                "create table demo.t (a int)",
                "insert into demo.t values (1)",
                "select a from demo.t"
            ]
        );
    }

    #[test]
    fn a_pipeline_verb_is_a_step_with_its_text() {
        let steps = Session::sourced_steps("show pipelines; select 1 as one").unwrap();
        assert!(matches!(steps[0].step, Step::Pipeline(_)));
        assert_eq!(steps[0].text, "show pipelines");
        assert!(matches!(steps[1].step, Step::Statement(_)));
        assert_eq!(steps[1].text, "select 1 as one");
    }

    #[test]
    fn a_semicolon_in_a_string_or_a_comment_ends_nothing() {
        assert_eq!(
            texts("select 'a;b' as s -- a ; here\n; select 2"),
            ["select 'a;b' as s -- a ; here", "select 2"]
        );
    }

    #[test]
    fn a_text_with_no_statement_is_refused() {
        assert!(
            Session::sourced_steps("  -- nothing\n")
                .map(|s| s.is_empty())
                .unwrap_or(true)
        );
    }
}
