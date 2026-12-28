use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, TableProvider};
use datafusion::common::TableReference;
use datafusion::dataframe::DataFrame;
use datafusion::error::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::SessionState;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{DdlStatement, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::Statement;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;
use metalake::path::{DEFAULT_CATALOG, DEFAULT_NAMESPACE, MAIN, NAMESPACE_SEPARATOR, levels, split_point};
use metalake::{Catalog, Error, Ref, Result, Storage, TableChange, TablePath};
use metalake_errors::{InvalidCatalogName, RefNotFound, UnsupportedCreateCatalog};

use crate::options::MetaLakeOptions;
use crate::point::{self, OnePoint};
use crate::table::MetaTable;
use crate::written::Written;
use crate::{changes, ddl, orc};

const SOURCES: &str = ".source";
static NEXT_SOURCE: AtomicU64 = AtomicU64::new(0);

type Listing = BTreeMap<String, BTreeMap<String, Vec<String>>>;

#[derive(Clone)]
pub struct MetaLake {
    shared: Arc<Shared>,
}

struct Shared {
    catalog: Catalog,
    storage: Storage,
    listing: RwLock<Listing>,
    points: RwLock<Listing>,
    sources: Mutex<BTreeMap<u64, Arc<dyn TableProvider>>>,
}

impl fmt::Debug for MetaLake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetaLake").finish_non_exhaustive()
    }
}

impl MetaLake {
    pub async fn new(catalog: Catalog, storage: Storage) -> Result<Self> {
        let lake = Self {
            shared: Arc::new(Shared {
                catalog,
                storage,
                listing: RwLock::default(),
                points: RwLock::default(),
                sources: Mutex::default(),
            }),
        };
        lake.refresh().await?;
        Ok(lake)
    }

    #[cfg(feature = "proto")]
    pub fn logical_codec(
        &self,
        inner: Arc<dyn datafusion_proto::logical_plan::LogicalExtensionCodec>,
    ) -> crate::codec::MetaLakeLogicalCodec {
        crate::codec::MetaLakeLogicalCodec::new(self.shared.catalog.clone(), self.shared.storage.clone(), inner)
    }

    #[cfg(feature = "proto")]
    pub fn physical_codec(
        &self,
        inner: Arc<dyn datafusion_proto::physical_plan::PhysicalExtensionCodec>,
    ) -> crate::codec::MetaLakePhysicalCodec {
        crate::codec::MetaLakePhysicalCodec::new(self.shared.storage.clone(), inner)
            .with_catalog(self.shared.catalog.clone())
    }

    pub fn source(&self, provider: Arc<dyn TableProvider>) -> Source {
        let name = NEXT_SOURCE.fetch_add(1, Ordering::Relaxed);
        let sources = &self.shared.sources;
        sources
            .lock()
            .expect("a source is only added or taken")
            .insert(name, provider);
        Source {
            shared: self.shared.clone(),
            name,
        }
    }

    pub async fn refresh(&self) -> Result<()> {
        let catalog = &self.shared.catalog;
        let refs = catalog.refs().await?;
        let mut listing: Listing = refs.iter().map(|on| (on.name().to_string(), BTreeMap::new())).collect();
        for (on, row) in catalog.namespaces_of_refs().await? {
            if let Some(namespaces) = listing.get_mut(&on) {
                namespaces.entry(row.namespace.join(".")).or_default();
            }
        }
        let ids: Vec<i32> = refs.iter().map(Ref::id).collect();
        for (id, table) in catalog.tables_of_refs(&ids).await? {
            let Some(on) = refs.iter().find(|on| on.id() == id) else {
                continue;
            };
            if let Some(namespaces) = listing.get_mut(on.name()) {
                namespaces
                    .entry(table.namespace.join("."))
                    .or_default()
                    .push(table.name);
            }
        }
        *self.shared.listing.write().expect("a listing is replaced whole") = listing;
        Ok(())
    }

    pub async fn picture_point(&self, on: &str) -> Result<()> {
        if self.shared.listed(|l| l.contains_key(on)) {
            return Ok(());
        }
        let Some(at) = self.shared.find(on).await? else {
            return Err(Error::new(RefNotFound::new(on).session()));
        };
        let mut namespaces: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for row in at.namespaces().await? {
            namespaces.entry(row.namespace.join(".")).or_default();
        }
        for table in at.tables().await? {
            namespaces
                .entry(table.namespace.join("."))
                .or_default()
                .push(table.name);
        }
        let mut points = self.shared.points.write().expect("a listing is replaced whole");
        points.insert(on.to_string(), namespaces);
        Ok(())
    }

    async fn refreshed(&self) {
        let _ = self.refresh().await;
    }

    pub fn context(&self) -> Result<SessionContext, DataFusionError> {
        let mut config = SessionConfig::new()
            .with_information_schema(true)
            .with_default_catalog_and_schema(DEFAULT_CATALOG, DEFAULT_NAMESPACE)
            .with_create_default_catalog_and_schema(false);
        config.options_mut().sql_parser.map_string_types_to_utf8view = false;
        let config = MetaLakeOptions::register(config);
        let context = SessionContext::new_with_config(config);
        context.register_catalog_list(Arc::new(SessionLake {
            shared: self.shared.clone(),
            on: Arc::new(RwLock::new(MAIN.to_string())),
        }));
        context.add_analyzer_rule(Arc::new(OnePoint));
        context.add_analyzer_rule(Arc::new(Written));
        let url = ObjectStoreUrl::parse(self.shared.storage.base())?;
        context.register_object_store(url.as_ref(), self.shared.storage.store().clone());
        Ok(context)
    }

    pub fn on_ref(context: &SessionContext, name: &str) {
        *session_lake(context).on.write().expect("a ref is replaced whole") = name.to_string();
    }

    pub fn current_ref(context: &SessionContext) -> String {
        session_lake(context)
            .on
            .read()
            .expect("a ref is replaced whole")
            .clone()
    }

    pub async fn execute(&self, context: &SessionContext, mut statement: Statement) -> DataFusionResult<DataFrame> {
        let on = Self::current_ref(context);
        if let Statement::Statement(inner) = &statement
            && let SqlStatement::AlterTable(alter) = inner.as_ref()
        {
            let normalize = context.state().config().options().sql_parser.enable_ident_normalization;
            let path = Self::path_of(context, object_name_to_table_reference(alter.name.clone(), normalize)?);
            let on = self.shared.named(&path.on).await?;
            ddl::alter_table(&on, &path, alter, context).await?;
            self.refreshed().await;
            let done = LogicalPlanBuilder::empty(false).build()?;
            return context.execute_logical_plan(done).await;
        }
        let state = context.state();
        let _ranges = self.table_changes(&mut statement, &on).await?;
        let _orc = self.read_orc(&mut statement, &state).await?;
        let plan = state.statement_to_plan(statement).await?;
        let defaults = &state.config().options().catalog;
        match plan {
            LogicalPlan::Ddl(DdlStatement::CreateCatalogSchema(create)) => {
                let mut namespace = levels(&create.schema_name);
                if namespace.len() == 1 {
                    namespace.insert(0, DEFAULT_CATALOG.to_string());
                }
                if namespace[0].contains('@') {
                    return Err(external(Error::new(
                        InvalidCatalogName::new(&namespace[0]).in_schema_name(),
                    )));
                }
                let on = self.shared.named(&on).await?;
                ddl::create_schema(&on, &namespace, create.if_not_exists).await?;
            }
            LogicalPlan::Ddl(DdlStatement::CreateCatalog(create)) => {
                return Err(external(Error::new(UnsupportedCreateCatalog::new(
                    &create.catalog_name,
                ))));
            }
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create)) => {
                let name = create
                    .name
                    .clone()
                    .resolve(&defaults.default_catalog, &defaults.default_schema);
                let path = TablePath::from_parts(&on, Some(&name.catalog), Some(&name.schema), &name.table);
                let on = self.shared.named(&path.on).await?;
                let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
                let writing = ddl::Writing {
                    context,
                    catalog: &self.shared.catalog,
                    storage: &self.shared.storage,
                };
                ddl::create_table(&on, &namespace, &path.name, &create, writing).await?;
            }
            plan => return context.execute_logical_plan(plan).await,
        }
        self.refreshed().await;
        let done = LogicalPlanBuilder::empty(false).build()?;
        context.execute_logical_plan(done).await
    }

    pub async fn alter_partitioning(
        &self,
        context: &SessionContext,
        name: TableReference,
        changes: &[TableChange],
    ) -> DataFusionResult<()> {
        let path = Self::path_of(context, name);
        let on = self.shared.named(&path.on).await?;
        ddl::alter_partitioning(&on, &path, changes, context).await?;
        self.refreshed().await;
        Ok(())
    }

    fn path_of(context: &SessionContext, name: TableReference) -> TablePath {
        let defaults = &context.state().config().options().catalog.clone();
        let name = name.resolve(&defaults.default_catalog, &defaults.default_schema);
        TablePath::from_parts(
            &Self::current_ref(context),
            Some(&name.catalog),
            Some(&name.schema),
            &name.table,
        )
    }

    async fn read_orc(&self, statement: &mut Statement, state: &SessionState) -> DataFusionResult<Vec<Source>> {
        let Statement::Statement(inner) = statement else {
            return Ok(Vec::new());
        };
        let mut sources = Vec::new();
        for path in orc::calls(inner)? {
            sources.push(self.source(orc::provider(state, &self.shared.storage, &path).await?));
        }
        if !sources.is_empty() {
            let names: Vec<String> = sources.iter().map(Source::name).collect();
            changes::replace(inner, orc::FUNCTION, &names)?;
        }
        Ok(sources)
    }

    async fn table_changes(&self, statement: &mut Statement, on: &str) -> DataFusionResult<Vec<Source>> {
        let Statement::Statement(inner) = statement else {
            return Ok(Vec::new());
        };
        let calls = changes::calls(inner, on)?;
        let mut sources = Vec::with_capacity(calls.len());
        for call in calls {
            let on = self.shared.named(&call.path.on).await?;
            let namespace: Vec<&str> = call.path.namespace.iter().map(String::as_str).collect();
            let table = on
                .table(&namespace, &call.path.name)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
            let range = on
                .changes(&table, call.after, call.until)
                .await
                .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
            sources.push(self.source(changes::provider(range, self.shared.storage.clone())?));
        }
        if !sources.is_empty() {
            let names: Vec<String> = sources.iter().map(Source::name).collect();
            changes::replace(inner, changes::FUNCTION, &names)?;
        }
        Ok(sources)
    }
}

impl Shared {
    fn listed<T>(&self, read: impl FnOnce(&Listing) -> T) -> T {
        read(&self.listing.read().expect("a listing is replaced whole"))
    }

    fn namespaces_of<T>(&self, on: &str, read: impl FnOnce(Option<&BTreeMap<String, Vec<String>>>) -> T) -> T {
        let listing = self.listing.read().expect("a listing is replaced whole");
        if let Some(namespaces) = listing.get(on) {
            return read(Some(namespaces));
        }
        drop(listing);
        read(self.points.read().expect("a listing is replaced whole").get(on))
    }

    async fn named(&self, name: &str) -> DataFusionResult<Ref> {
        let found = self
            .find(name)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?;
        found.ok_or_else(|| external(Error::new(RefNotFound::new(name).session())))
    }

    async fn find(&self, name: &str) -> Result<Option<Ref>> {
        let refs = self.catalog.refs().await?;
        let named = |name: &str| refs.iter().find(|r| r.name() == name).cloned();
        if let Some(on) = named(name) {
            return Ok(Some(on));
        }
        match split_point(name) {
            Some((on, at)) => named(on).map(|on| point::at(on, at)).transpose(),
            None => Ok(None),
        }
    }
}

pub struct Source {
    shared: Arc<Shared>,
    name: u64,
}

impl Source {
    pub fn name(&self) -> String {
        format!("\"{SOURCES}\".\"{DEFAULT_NAMESPACE}\".\"{}\"", self.name)
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        let sources = &self.shared.sources;
        sources
            .lock()
            .expect("a source is only added or taken")
            .remove(&self.name);
    }
}

struct SessionLake {
    shared: Arc<Shared>,
    on: Arc<RwLock<String>>,
}

impl fmt::Debug for SessionLake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionLake").finish_non_exhaustive()
    }
}

fn session_lake(context: &SessionContext) -> Arc<SessionLake> {
    let list = context.state().catalog_list().clone();
    let any: Arc<dyn Any + Send + Sync> = list;
    any.downcast::<SessionLake>()
        .unwrap_or_else(|_| panic!("a MetaLake session's catalogs are the lake's"))
}

impl SessionLake {
    fn on(&self) -> String {
        self.on.read().expect("a ref is replaced whole").clone()
    }
}

impl CatalogProviderList for SessionLake {
    fn register_catalog(&self, name: String, _: Arc<dyn CatalogProvider>) -> Option<Arc<dyn CatalogProvider>> {
        panic!("{name}: the catalogs of a MetaLake session are the lake's")
    }

    fn catalog_names(&self) -> Vec<String> {
        let on = self.on();
        let names: std::collections::BTreeSet<String> = self.shared.namespaces_of(&on, |n| {
            n.map(|n| n.keys().filter_map(|k| levels(k).into_iter().next()).collect())
                .unwrap_or_default()
        });
        names.into_iter().collect()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        Some(Arc::new(LakeCatalog {
            shared: self.shared.clone(),
            on: self.on(),
            name: name.to_string(),
        }))
    }
}

struct LakeCatalog {
    shared: Arc<Shared>,
    on: String,
    name: String,
}

impl fmt::Debug for LakeCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LakeCatalog({} on {})", self.name, self.on)
    }
}

impl CatalogProvider for LakeCatalog {
    fn schema_names(&self) -> Vec<String> {
        let prefix = format!("{}{NAMESPACE_SEPARATOR}", self.name);
        self.shared
            .namespaces_of(&self.on, |n| {
                n.map(|n| {
                    n.keys()
                        .filter_map(|k| k.strip_prefix(&prefix).map(str::to_string))
                        .collect()
                })
            })
            .unwrap_or_default()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        Some(Arc::new(Namespace {
            shared: self.shared.clone(),
            on: self.on.clone(),
            catalog: self.name.clone(),
            name: name.to_string(),
        }))
    }
}

struct Namespace {
    shared: Arc<Shared>,
    on: String,
    catalog: String,
    name: String,
}

impl fmt::Debug for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Namespace({}.{} on {})", self.catalog, self.name, self.on)
    }
}

#[async_trait]
impl SchemaProvider for Namespace {
    fn table_names(&self) -> Vec<String> {
        let namespace = format!("{}{NAMESPACE_SEPARATOR}{}", self.catalog, self.name);
        self.shared
            .namespaces_of(&self.on, |n| n.and_then(|n| n.get(&namespace)).cloned())
            .unwrap_or_default()
    }

    async fn table(&self, name: &str) -> DataFusionResult<Option<Arc<dyn TableProvider>>> {
        let shared = &self.shared;
        if self.catalog == SOURCES {
            let sources = shared.sources.lock().expect("a source is only added or taken");
            return Ok(name.parse().ok().and_then(|name: u64| sources.get(&name).cloned()));
        }
        let Some(on) = shared
            .find(&self.on)
            .await
            .map_err(metalake_errors_transport::codec::datafusion::tunnel)?
        else {
            return Ok(None);
        };
        let path = TablePath::from_parts(&self.on, Some(&self.catalog), Some(&self.name), name);
        let namespace: Vec<&str> = path.namespace.iter().map(String::as_str).collect();
        match on.table(&namespace, &path.name).await {
            Ok(table) => Ok(Some(Arc::new(MetaTable {
                on,
                catalog: shared.catalog.clone(),
                storage: shared.storage.clone(),
                table,
                statement: None,
            }))),
            Err(e) if e.is("TABLE_NOT_FOUND") => Ok(None),
            Err(e) => Err(external(e)),
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        self.table_names().iter().any(|t| t == name)
    }
}

pub(crate) fn external(e: Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}
