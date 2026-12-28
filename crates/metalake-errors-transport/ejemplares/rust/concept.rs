// Generated from concepts.toml by metalake-errors-gen: do not edit.
// Boundary: all.

// The concepts of `concepts.toml`: what an object frame can name.

/// A concept of the catalog's glossary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Concept {
    /// `ARTIFACT`: Algo que MetaLake descarga para un motor, como un jar de Maven Central.
    Artifact,
    /// `BINARY`: Un ejecutable que MetaLake trae o busca (el Postgres propio de un lago local).
    Binary,
    /// `BRANCH`: Una ref que admite commits y se fusiona en su padre.
    Branch,
    /// `CATALOG`: El primer nivel del nombre de una tabla (regla I7): agrupa schemas.
    Catalog,
    /// `CERTIFICATE`: Un certificado TLS, o la raíz que lo verifica.
    Certificate,
    /// `CHANGE_FEED`: Los cambios de una tabla en una ref entre dos lecturas retenidas (CHG): `table_changes`, follow.
    ChangeFeed,
    /// `CLUSTER_KEY`: La clave de agrupación de una tabla (TBL-5).
    ClusterKey,
    /// `COLUMN`: Una columna de primer nivel de una tabla, como la ve el SQL.
    Column,
    /// `COMMIT`: Una transacción del protocolo que confirma cambios en una ref, con su secuencia.
    Commit,
    /// `CONNECTION_STRING`: La cadena que dice cómo conectar con el Postgres del lago.
    ConnectionString,
    /// `CREDENTIAL`: Con qué se autentica algo: contraseña, token, identidad de la nube, el token de una ejecución de la UI.
    Credential,
    /// `CURSOR`: La posición de quien sigue los cambios de una tabla, y su fichero de posición.
    Cursor,
    /// `DELETE_FILE`: Un fichero de borrado de Iceberg que llega por la proyección (rechazado en v0).
    DeleteFile,
    /// `DELETION_QUEUE`: La cola de lo que se borrará del almacén (RET-8).
    DeletionQueue,
    /// `DELETION_VECTOR`: Las posiciones borradas de un fichero (DV), en un fichero Puffin.
    DeletionVector,
    /// `ENGINE`: Un motor al que se mandan enunciados con USING: uno local (DuckDB) o uno externo que nombra metalake.toml (Trino, Spark, Flink).
    Engine,
    /// `ENGINE_TYPE`: La clase de un motor: duckdb, trino, spark, flink.
    EngineType,
    /// `ENVIRONMENT`: El entorno del proceso: sus variables (`METALAKE_POSTGRES…`), HOME, lo que está instalado.
    Environment,
    /// `FIELD`: Un nodo del esquema de una tabla, también anidado, identificado por su field id (reglas TYP).
    Field,
    /// `FILE`: Un fichero de datos de una tabla (una fila de `data_file`: Parquet o inline).
    File,
    /// `FOOTER`: El pie Parquet de un fichero guardado en el catálogo (FTR).
    Footer,
    /// `FORMAT_VERSION`: La versión del formato del catálogo (LAY).
    FormatVersion,
    /// `FUNCTION`: Una función de SQL, como las funciones de tabla (`table_changes`, `read_orc`).
    Function,
    /// `GRACE`: El plazo que espera el barrido antes de borrar del almacén (ALTER LAKE GRACE).
    Grace,
    /// `ICEBERG_SERVER`: El servidor Iceberg REST del lago, que proyecta sus tablas para otros motores.
    IcebergServer,
    /// `INLINE_FILE`: Un fichero de datos guardado en el propio catálogo (INL).
    InlineFile,
    /// `INTENT`: El aviso de que un fichero se va a escribir, con su caducidad (RET-7).
    Intent,
    /// `LAKE`: Un lago: su catálogo en Postgres, su warehouse y su metalake.toml; el «Catalog» de la spec §1.
    Lake,
    /// `LAKE_FILE`: Metalake.toml: el fichero que nombra un lago y sus motores.
    LakeFile,
    /// `MANIFEST`: Un manifiesto Iceberg de la proyección.
    Manifest,
    /// `MERGE`: La fusión de una rama en su padre (MRG).
    Merge,
    /// `NAMESPACE`: Un nivel del nombre de una tabla, catálogo o schema: lo que gobiernan las reglas NS.
    Namespace,
    /// `NAME_MAPPING`: La correspondencia entre nombres de columnas y field ids de los ficheros registrados.
    NameMapping,
    /// `NOTEBOOK`: El Notebook de MetaLake UI (JupyterLab).
    Notebook,
    /// `OPTION`: Una opción con valor: de una sesión (SET), de un WITH, de un conector o de una llamada.
    Option,
    /// `OWNED_PREFIX`: Un prefijo del almacén que una tabla adopta como suyo (OWN).
    OwnedPrefix,
    /// `PARTITION_FIELD`: Un campo de partición: un término (columna o transformación) de la partition spec.
    PartitionField,
    /// `PARTITION_SPEC`: Cómo se particiona una tabla: su lista de campos de partición (TBL-3).
    PartitionSpec,
    /// `PARTITION_VALUE`: El valor de partición de un fichero (PAR).
    PartitionValue,
    /// `PATH`: Una ruta o una URL del almacén o del disco, sea de lo que sea.
    Path,
    /// `PIPELINE`: Una consulta continua INSERT INTO … SELECT que Arroyo mantiene sobre cada commit de lo que lee.
    Pipeline,
    /// `PIPELINE_RUNNER`: Lo que ejecuta una pipeline: el proceso de Arroyo o su contenedor de Docker.
    PipelineRunner,
    /// `PLAN`: Un plan de ejecución de DataFusion o Ballista, y su codificación (interno).
    Plan,
    /// `POINT`: Una ref en una secuencia (main@1234): un estado del lago que se lee.
    Point,
    /// `POSTGRES`: El Postgres donde vive el catálogo de un lago.
    Postgres,
    /// `PROTOCOL_VERSION`: La versión del protocolo SQL instalado en el catálogo.
    ProtocolVersion,
    /// `PYTHON`: El Python donde está instalado metalake, que ejecuta los motores locales.
    Python,
    /// `REF`: Una rama o una etiqueta (spec §1).
    Ref,
    /// `RETENTION`: Lo que una ref conserva: su suelo de retención, por edad, número de snapshots o secuencia (RET).
    Retention,
    /// `ROW`: Una fila de una tabla.
    Row,
    /// `ROW_KEY`: La clave de una fila: la de una tabla versionada (VIS-9) o la de un upsert.
    RowKey,
    /// `RULE`: Una regla de la especificación que un rechazo del protocolo aplica (CMT-7, DV-4), como la dice el DETAIL.
    Rule,
    /// `SCHEMA`: El segundo nivel del nombre de una tabla, bajo un catálogo: agrupa tablas.
    Schema,
    /// `SELECTION`: Lo que una fusión nombra: tablas y namespaces (MRG-6); lo demás que cambió la rama es el resto (rest).
    Selection,
    /// `SEQUENCE`: Un valor de `commit_seq`: el número de un commit; «en la secuencia s» es el estado que incluye todo commit hasta s.
    Sequence,
    /// `SESSION`: Una sesión de SQL: la ref que lee y lo que USE ha fijado.
    Session,
    /// `SNAPSHOT`: El estado de una tabla tras un commit que la escribe (spec §9.1).
    Snapshot,
    /// `SORT_ORDER`: El orden de clasificación de una tabla (TBL-4).
    SortOrder,
    /// `SQLSTATE`: El SQLSTATE con el que el protocolo rechaza, el de la especificación (40001, 22023), como lo dice el cable.
    Sqlstate,
    /// `STATEMENT`: Un enunciado de SQL, o un trozo de él (un verbo, una cláusula).
    Statement,
    /// `STATISTICS`: Las estadísticas que lleva un fichero: recuentos y límites por campo (STA).
    Statistics,
    /// `STORAGE`: El almacén de objetos o el disco donde viven los ficheros (S3, GCS, Azure, HDFS, local).
    Storage,
    /// `TABLE`: Una tabla del lago, con su nombre completo.
    Table,
    /// `TABLE_METADATA`: El metadata.json de una tabla en la proyección Iceberg.
    TableMetadata,
    /// `TAG`: Una ref fija: un nombre para un estado del lago, que no admite commits.
    Tag,
    /// `TASK`: Una tarea en segundo plano del proceso (interno).
    Task,
    /// `TIME`: Un instante pedido (AS OF un tiempo; TT).
    Time,
    /// `TYPE`: El tipo de datos de un campo o de un valor.
    Type,
    /// `UI`: El servidor de MetaLake UI y su API.
    Ui,
    /// `VIEW`: Una vista: reservada, fuera de v0 (spec §19).
    View,
    /// `WAREHOUSE`: La raíz del almacén donde el lago guarda sus ficheros.
    Warehouse,
    /// `WRITER_VERSION`: La versión de escritor que el catálogo exige (LAY-5).
    WriterVersion,
}

impl Concept {
    /// Every concept, by name.
    pub const ALL: [Concept; 72] = [
        Self::Artifact,
        Self::Binary,
        Self::Branch,
        Self::Catalog,
        Self::Certificate,
        Self::ChangeFeed,
        Self::ClusterKey,
        Self::Column,
        Self::Commit,
        Self::ConnectionString,
        Self::Credential,
        Self::Cursor,
        Self::DeleteFile,
        Self::DeletionQueue,
        Self::DeletionVector,
        Self::Engine,
        Self::EngineType,
        Self::Environment,
        Self::Field,
        Self::File,
        Self::Footer,
        Self::FormatVersion,
        Self::Function,
        Self::Grace,
        Self::IcebergServer,
        Self::InlineFile,
        Self::Intent,
        Self::Lake,
        Self::LakeFile,
        Self::Manifest,
        Self::Merge,
        Self::Namespace,
        Self::NameMapping,
        Self::Notebook,
        Self::Option,
        Self::OwnedPrefix,
        Self::PartitionField,
        Self::PartitionSpec,
        Self::PartitionValue,
        Self::Path,
        Self::Pipeline,
        Self::PipelineRunner,
        Self::Plan,
        Self::Point,
        Self::Postgres,
        Self::ProtocolVersion,
        Self::Python,
        Self::Ref,
        Self::Retention,
        Self::Row,
        Self::RowKey,
        Self::Rule,
        Self::Schema,
        Self::Selection,
        Self::Sequence,
        Self::Session,
        Self::Snapshot,
        Self::SortOrder,
        Self::Sqlstate,
        Self::Statement,
        Self::Statistics,
        Self::Storage,
        Self::Table,
        Self::TableMetadata,
        Self::Tag,
        Self::Task,
        Self::Time,
        Self::Type,
        Self::Ui,
        Self::View,
        Self::Warehouse,
        Self::WriterVersion,
    ];

    /// Its name in the glossary.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Artifact => "ARTIFACT",
            Self::Binary => "BINARY",
            Self::Branch => "BRANCH",
            Self::Catalog => "CATALOG",
            Self::Certificate => "CERTIFICATE",
            Self::ChangeFeed => "CHANGE_FEED",
            Self::ClusterKey => "CLUSTER_KEY",
            Self::Column => "COLUMN",
            Self::Commit => "COMMIT",
            Self::ConnectionString => "CONNECTION_STRING",
            Self::Credential => "CREDENTIAL",
            Self::Cursor => "CURSOR",
            Self::DeleteFile => "DELETE_FILE",
            Self::DeletionQueue => "DELETION_QUEUE",
            Self::DeletionVector => "DELETION_VECTOR",
            Self::Engine => "ENGINE",
            Self::EngineType => "ENGINE_TYPE",
            Self::Environment => "ENVIRONMENT",
            Self::Field => "FIELD",
            Self::File => "FILE",
            Self::Footer => "FOOTER",
            Self::FormatVersion => "FORMAT_VERSION",
            Self::Function => "FUNCTION",
            Self::Grace => "GRACE",
            Self::IcebergServer => "ICEBERG_SERVER",
            Self::InlineFile => "INLINE_FILE",
            Self::Intent => "INTENT",
            Self::Lake => "LAKE",
            Self::LakeFile => "LAKE_FILE",
            Self::Manifest => "MANIFEST",
            Self::Merge => "MERGE",
            Self::Namespace => "NAMESPACE",
            Self::NameMapping => "NAME_MAPPING",
            Self::Notebook => "NOTEBOOK",
            Self::Option => "OPTION",
            Self::OwnedPrefix => "OWNED_PREFIX",
            Self::PartitionField => "PARTITION_FIELD",
            Self::PartitionSpec => "PARTITION_SPEC",
            Self::PartitionValue => "PARTITION_VALUE",
            Self::Path => "PATH",
            Self::Pipeline => "PIPELINE",
            Self::PipelineRunner => "PIPELINE_RUNNER",
            Self::Plan => "PLAN",
            Self::Point => "POINT",
            Self::Postgres => "POSTGRES",
            Self::ProtocolVersion => "PROTOCOL_VERSION",
            Self::Python => "PYTHON",
            Self::Ref => "REF",
            Self::Retention => "RETENTION",
            Self::Row => "ROW",
            Self::RowKey => "ROW_KEY",
            Self::Rule => "RULE",
            Self::Schema => "SCHEMA",
            Self::Selection => "SELECTION",
            Self::Sequence => "SEQUENCE",
            Self::Session => "SESSION",
            Self::Snapshot => "SNAPSHOT",
            Self::SortOrder => "SORT_ORDER",
            Self::Sqlstate => "SQLSTATE",
            Self::Statement => "STATEMENT",
            Self::Statistics => "STATISTICS",
            Self::Storage => "STORAGE",
            Self::Table => "TABLE",
            Self::TableMetadata => "TABLE_METADATA",
            Self::Tag => "TAG",
            Self::Task => "TASK",
            Self::Time => "TIME",
            Self::Type => "TYPE",
            Self::Ui => "UI",
            Self::View => "VIEW",
            Self::Warehouse => "WAREHOUSE",
            Self::WriterVersion => "WRITER_VERSION",
        }
    }

    /// The concept of this name.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|c| c.name() == name)
    }
}
