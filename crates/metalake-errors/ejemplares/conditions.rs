// Generated from conditions.toml by metalake-errors-gen: do not edit. The canon is ejemplares/conditions.rs.

// ── BUILD_FEATURE_NOT_ENABLED ────────────────────────────────────────────────────────────────────────────────

/// `BUILD_FEATURE_NOT_ENABLED`: `build feature <feature> not enabled[, path <path>][, credential <credential>]`
///
/// SQLSTATE `0A000` · failed · never retried · HTTP 500 · area `storage`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BuildFeatureNotEnabled {
    /// `feature`: `identifier`.
    pub feature: Identifier,
    /// `path`: `path` (optional).
    pub path: Option<StoragePath>,
    /// `credential`: `identifier` (optional).
    pub credential: Option<Identifier>,
    /// The subcondition, if any.
    pub sub: Option<BuildFeatureNotEnabledSub>,
    site: Site,
}

/// The subconditions of [`BuildFeatureNotEnabled`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum BuildFeatureNotEnabledSub {
    /// `BUILD_FEATURE_NOT_ENABLED.HDFS`
    Hdfs,
    /// `BUILD_FEATURE_NOT_ENABLED.DISTRIBUTED`
    Distributed(build_feature_not_enabled::Distributed),
    /// `BUILD_FEATURE_NOT_ENABLED.CLOUD_CREDENTIAL`
    CloudCredential,
}

/// The subconditions of [`BuildFeatureNotEnabled`] that have parameters of their own.
pub mod build_feature_not_enabled {
    use crate::types::Url;

    /// `BUILD_FEATURE_NOT_ENABLED.DISTRIBUTED`: `build feature <feature> not enabled (distributed)[, path <path>][, credential <credential>][, url <url>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct Distributed {
        /// `url`: `url` (optional).
        pub url: Option<Url>,
    }

    impl Distributed {
        /// Sets `url`.
        #[must_use]
        pub fn url(mut self, url: impl Into<Url>) -> Self {
            self.url = Some(url.into());
            self
        }
    }
}

impl BuildFeatureNotEnabledSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::Hdfs => &BuildFeatureNotEnabled::SPEC.subs[0],
            Self::Distributed(_) => &BuildFeatureNotEnabled::SPEC.subs[1],
            Self::CloudCredential => &BuildFeatureNotEnabled::SPEC.subs[2],
        }
    }
}

impl BuildFeatureNotEnabled {
    /// The catalog row of `BUILD_FEATURE_NOT_ENABLED`.
    pub const SPEC: &'static Spec = &Spec {
        name: "BUILD_FEATURE_NOT_ENABLED",
        class: Class::Condition,
        area: "storage",
        sqlstate: "0A000",
        kind: Kind::Failed,
        retry: Retry::Never,
        http: 500,
        aligned: None,
        rules: &[],
        message: &[
            Lit("build feature "),
            Mark(0),
            Lit(" not enabled"),
            Opt(&[Lit(", path "), Mark(1)]),
            Opt(&[Lit(", credential "), Mark(2)]),
        ],
        params: &[
            ParamSpec {
                name: "feature",
                ty: "identifier",
                optional: false,
            },
            ParamSpec {
                name: "path",
                ty: "path",
                optional: true,
            },
            ParamSpec {
                name: "credential",
                ty: "identifier",
                optional: true,
            },
        ],
        subs: &[
            SubSpec {
                name: "HDFS",
                message: &[
                    Lit("build feature "),
                    Mark(0),
                    Lit(" not enabled (hdfs)"),
                    Opt(&[Lit(", path "), Mark(1)]),
                    Opt(&[Lit(", credential "), Mark(2)]),
                ],
                params: &[],
            },
            SubSpec {
                name: "DISTRIBUTED",
                message: &[
                    Lit("build feature "),
                    Mark(0),
                    Lit(" not enabled (distributed)"),
                    Opt(&[Lit(", path "), Mark(1)]),
                    Opt(&[Lit(", credential "), Mark(2)]),
                    Opt(&[Lit(", url "), Mark(3)]),
                ],
                params: &[ParamSpec {
                    name: "url",
                    ty: "url",
                    optional: true,
                }],
            },
            SubSpec {
                name: "CLOUD_CREDENTIAL",
                message: &[
                    Lit("build feature "),
                    Mark(0),
                    Lit(" not enabled (cloud credential)"),
                    Opt(&[Lit(", path "), Mark(1)]),
                    Opt(&[Lit(", credential "), Mark(2)]),
                ],
                params: &[],
            },
        ],
    };

    /// Builds `BUILD_FEATURE_NOT_ENABLED` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(feature: impl Into<Identifier>) -> Self {
        Self {
            feature: feature.into(),
            path: None,
            credential: None,
            sub: None,
            site: Site::here(),
        }
    }

    /// Sets `path`.
    #[must_use]
    pub fn path(mut self, path: impl Into<StoragePath>) -> Self {
        self.path = Some(path.into());
        self
    }

    /// Sets `credential`.
    #[must_use]
    pub fn credential(mut self, credential: impl Into<Identifier>) -> Self {
        self.credential = Some(credential.into());
        self
    }

    /// Makes it `BUILD_FEATURE_NOT_ENABLED.HDFS`.
    #[must_use]
    pub fn hdfs(mut self) -> Self {
        self.sub = Some(BuildFeatureNotEnabledSub::Hdfs);
        self
    }

    /// Makes it `BUILD_FEATURE_NOT_ENABLED.DISTRIBUTED`.
    #[must_use]
    pub fn distributed(self) -> Self {
        self.distributed_with(|s| s)
    }

    /// Makes it `BUILD_FEATURE_NOT_ENABLED.DISTRIBUTED`, setting its optional parameters.
    #[must_use]
    pub fn distributed_with(
        mut self,
        f: impl FnOnce(build_feature_not_enabled::Distributed) -> build_feature_not_enabled::Distributed,
    ) -> Self {
        self.sub = Some(BuildFeatureNotEnabledSub::Distributed(f(
            build_feature_not_enabled::Distributed { url: None },
        )));
        self
    }

    /// Makes it `BUILD_FEATURE_NOT_ENABLED.CLOUD_CREDENTIAL`.
    #[must_use]
    pub fn cloud_credential(mut self) -> Self {
        self.sub = Some(BuildFeatureNotEnabledSub::CloudCredential);
        self
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        let sub = match spec_sub.map(|s| s.name) {
            None => None,
            Some("HDFS") => Some(BuildFeatureNotEnabledSub::Hdfs),
            Some("DISTRIBUTED") => Some(BuildFeatureNotEnabledSub::Distributed(
                build_feature_not_enabled::Distributed { url: p.take("url")? },
            )),
            Some("CLOUD_CREDENTIAL") => Some(BuildFeatureNotEnabledSub::CloudCredential),
            Some(other) => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            feature: p.need("feature")?,
            path: p.take("path")?,
            credential: p.take("credential")?,
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for BuildFeatureNotEnabled {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        self.sub.as_ref().map(BuildFeatureNotEnabledSub::spec)
    }
    fn values(&self) -> Vec<Option<String>> {
        let mut v = vec![
            Some(self.feature.encode()),
            self.path.as_ref().map(ParamValue::encode),
            self.credential.as_ref().map(ParamValue::encode),
        ];
        if let Some(BuildFeatureNotEnabledSub::Distributed(s)) = &self.sub {
            v.push(s.url.as_ref().map(ParamValue::encode));
        }
        v
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for BuildFeatureNotEnabled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for BuildFeatureNotEnabled {}

impl From<BuildFeatureNotEnabled> for Error {
    fn from(e: BuildFeatureNotEnabled) -> Self {
        Error::BuildFeatureNotEnabled(Box::new(e))
    }
}

// ── COLUMN_NOT_FOUND ─────────────────────────────────────────────────────────────────────────────────────────

/// `COLUMN_NOT_FOUND`: `column <column> not found[, table <table>][, usage <usage>][, path <path>]`
///
/// SQLSTATE `42703` · usage · never retried · HTTP 404 · area `writes` · aligned with `spark:COLUMN_NOT_FOUND`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ColumnNotFound {
    /// `column`: `identifier`.
    pub column: Identifier,
    /// `table`: `qualified_name` (optional).
    pub table: Option<QualifiedName>,
    /// `usage`: `identifier` (optional).
    pub usage: Option<Identifier>,
    /// `path`: `path` (optional).
    pub path: Option<StoragePath>,
    /// The subcondition, if any.
    pub sub: Option<ColumnNotFoundSub>,
    site: Site,
}

/// The subconditions of [`ColumnNotFound`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ColumnNotFoundSub {
    /// `COLUMN_NOT_FOUND.FIELD_ID`
    FieldId,
}

impl ColumnNotFoundSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::FieldId => &ColumnNotFound::SPEC.subs[0],
        }
    }
}

impl ColumnNotFound {
    /// The catalog row of `COLUMN_NOT_FOUND`.
    pub const SPEC: &'static Spec = &Spec {
        name: "COLUMN_NOT_FOUND",
        class: Class::Condition,
        area: "writes",
        sqlstate: "42703",
        kind: Kind::Usage,
        retry: Retry::Never,
        http: 404,
        aligned: Some("spark:COLUMN_NOT_FOUND"),
        rules: &[],
        message: &[
            Lit("column "),
            Mark(0),
            Lit(" not found"),
            Opt(&[Lit(", table "), Mark(1)]),
            Opt(&[Lit(", usage "), Mark(2)]),
            Opt(&[Lit(", path "), Mark(3)]),
        ],
        params: &[
            ParamSpec {
                name: "column",
                ty: "identifier",
                optional: false,
            },
            ParamSpec {
                name: "table",
                ty: "qualified_name",
                optional: true,
            },
            ParamSpec {
                name: "usage",
                ty: "identifier",
                optional: true,
            },
            ParamSpec {
                name: "path",
                ty: "path",
                optional: true,
            },
        ],
        subs: &[SubSpec {
            name: "FIELD_ID",
            message: &[
                Lit("column "),
                Mark(0),
                Lit(" not found (field id)"),
                Opt(&[Lit(", table "), Mark(1)]),
                Opt(&[Lit(", usage "), Mark(2)]),
                Opt(&[Lit(", path "), Mark(3)]),
            ],
            params: &[],
        }],
    };

    /// Builds `COLUMN_NOT_FOUND` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(column: impl Into<Identifier>) -> Self {
        Self {
            column: column.into(),
            table: None,
            usage: None,
            path: None,
            sub: None,
            site: Site::here(),
        }
    }

    /// Sets `table`.
    #[must_use]
    pub fn table(mut self, table: impl Into<QualifiedName>) -> Self {
        self.table = Some(table.into());
        self
    }

    /// Sets `usage`.
    #[must_use]
    pub fn usage(mut self, usage: impl Into<Identifier>) -> Self {
        self.usage = Some(usage.into());
        self
    }

    /// Sets `path`.
    #[must_use]
    pub fn path(mut self, path: impl Into<StoragePath>) -> Self {
        self.path = Some(path.into());
        self
    }

    /// Makes it `COLUMN_NOT_FOUND.FIELD_ID`.
    #[must_use]
    pub fn field_id(mut self) -> Self {
        self.sub = Some(ColumnNotFoundSub::FieldId);
        self
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        let sub = match spec_sub.map(|s| s.name) {
            None => None,
            Some("FIELD_ID") => Some(ColumnNotFoundSub::FieldId),
            Some(other) => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            column: p.need("column")?,
            table: p.take("table")?,
            usage: p.take("usage")?,
            path: p.take("path")?,
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for ColumnNotFound {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        self.sub.as_ref().map(ColumnNotFoundSub::spec)
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![
            Some(self.column.encode()),
            self.table.as_ref().map(ParamValue::encode),
            self.usage.as_ref().map(ParamValue::encode),
            self.path.as_ref().map(ParamValue::encode),
        ]
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for ColumnNotFound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for ColumnNotFound {}

impl From<ColumnNotFound> for Error {
    fn from(e: ColumnNotFound) -> Self {
        Error::ColumnNotFound(Box::new(e))
    }
}

// ── ENGINE_UNAVAILABLE ───────────────────────────────────────────────────────────────────────────────────────

/// `ENGINE_UNAVAILABLE`: `engine <engine> unavailable: url <url>[, engine type <engine_type>][, count <count>][: <cause>]`
///
/// SQLSTATE `08006` · unknown · retry the call · HTTP 503 · area `engines`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct EngineUnavailable {
    /// `engine`: `identifier`.
    pub engine: Identifier,
    /// `url`: `url`.
    pub url: Url,
    /// `engine_type`: `identifier` (optional).
    pub engine_type: Option<Identifier>,
    /// `count`: `number` (optional).
    pub count: Option<i64>,
    /// `cause`: `cause` (optional).
    pub cause: Option<Cause>,
    /// The subcondition, if any.
    pub sub: Option<EngineUnavailableSub>,
    site: Site,
}

/// The subconditions of [`EngineUnavailable`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum EngineUnavailableSub {
    /// `ENGINE_UNAVAILABLE.CONNECTION_FAILED`
    ConnectionFailed,
    /// `ENGINE_UNAVAILABLE.BUSY`
    Busy,
    /// `ENGINE_UNAVAILABLE.TIMEOUT`
    Timeout,
    /// `ENGINE_UNAVAILABLE.TRUNCATED_RESPONSE`
    TruncatedResponse,
}

impl EngineUnavailableSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::ConnectionFailed => &EngineUnavailable::SPEC.subs[0],
            Self::Busy => &EngineUnavailable::SPEC.subs[1],
            Self::Timeout => &EngineUnavailable::SPEC.subs[2],
            Self::TruncatedResponse => &EngineUnavailable::SPEC.subs[3],
        }
    }
}

impl EngineUnavailable {
    /// The catalog row of `ENGINE_UNAVAILABLE`.
    pub const SPEC: &'static Spec = &Spec {
        name: "ENGINE_UNAVAILABLE",
        class: Class::Condition,
        area: "engines",
        sqlstate: "08006",
        kind: Kind::Unknown,
        retry: Retry::Call,
        http: 503,
        aligned: None,
        rules: &[],
        message: &[
            Lit("engine "),
            Mark(0),
            Lit(" unavailable: url "),
            Mark(1),
            Opt(&[Lit(", engine type "), Mark(2)]),
            Opt(&[Lit(", count "), Mark(3)]),
            Opt(&[Lit(": "), Mark(4)]),
        ],
        params: &[
            ParamSpec {
                name: "engine",
                ty: "identifier",
                optional: false,
            },
            ParamSpec {
                name: "url",
                ty: "url",
                optional: false,
            },
            ParamSpec {
                name: "engine_type",
                ty: "identifier",
                optional: true,
            },
            ParamSpec {
                name: "count",
                ty: "number",
                optional: true,
            },
            ParamSpec {
                name: "cause",
                ty: "cause",
                optional: true,
            },
        ],
        subs: &[
            SubSpec {
                name: "CONNECTION_FAILED",
                message: &[
                    Lit("engine "),
                    Mark(0),
                    Lit(" unavailable (connection failed): url "),
                    Mark(1),
                    Opt(&[Lit(", engine type "), Mark(2)]),
                    Opt(&[Lit(", count "), Mark(3)]),
                    Opt(&[Lit(": "), Mark(4)]),
                ],
                params: &[],
            },
            SubSpec {
                name: "BUSY",
                message: &[
                    Lit("engine "),
                    Mark(0),
                    Lit(" unavailable (busy): url "),
                    Mark(1),
                    Opt(&[Lit(", engine type "), Mark(2)]),
                    Opt(&[Lit(", count "), Mark(3)]),
                    Opt(&[Lit(": "), Mark(4)]),
                ],
                params: &[],
            },
            SubSpec {
                name: "TIMEOUT",
                message: &[
                    Lit("engine "),
                    Mark(0),
                    Lit(" unavailable (timeout): url "),
                    Mark(1),
                    Opt(&[Lit(", engine type "), Mark(2)]),
                    Opt(&[Lit(", count "), Mark(3)]),
                    Opt(&[Lit(": "), Mark(4)]),
                ],
                params: &[],
            },
            SubSpec {
                name: "TRUNCATED_RESPONSE",
                message: &[
                    Lit("engine "),
                    Mark(0),
                    Lit(" unavailable (truncated response): url "),
                    Mark(1),
                    Opt(&[Lit(", engine type "), Mark(2)]),
                    Opt(&[Lit(", count "), Mark(3)]),
                    Opt(&[Lit(": "), Mark(4)]),
                ],
                params: &[],
            },
        ],
    };

    /// Builds `ENGINE_UNAVAILABLE` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(engine: impl Into<Identifier>, url: impl Into<Url>) -> Self {
        Self {
            engine: engine.into(),
            url: url.into(),
            engine_type: None,
            count: None,
            cause: None,
            sub: None,
            site: Site::here(),
        }
    }

    /// Sets `engine_type`.
    #[must_use]
    pub fn engine_type(mut self, engine_type: impl Into<Identifier>) -> Self {
        self.engine_type = Some(engine_type.into());
        self
    }

    /// Sets `count`.
    #[must_use]
    pub fn count(mut self, count: impl Into<i64>) -> Self {
        self.count = Some(count.into());
        self
    }

    /// Sets `cause`, which is also the error's `source()`.
    #[must_use]
    pub fn cause(mut self, cause: impl Into<Cause>) -> Self {
        self.cause = Some(cause.into());
        self
    }

    /// Makes it `ENGINE_UNAVAILABLE.CONNECTION_FAILED`.
    #[must_use]
    pub fn connection_failed(mut self) -> Self {
        self.sub = Some(EngineUnavailableSub::ConnectionFailed);
        self
    }

    /// Makes it `ENGINE_UNAVAILABLE.BUSY`.
    #[must_use]
    pub fn busy(mut self) -> Self {
        self.sub = Some(EngineUnavailableSub::Busy);
        self
    }

    /// Makes it `ENGINE_UNAVAILABLE.TIMEOUT`.
    #[must_use]
    pub fn timeout(mut self) -> Self {
        self.sub = Some(EngineUnavailableSub::Timeout);
        self
    }

    /// Makes it `ENGINE_UNAVAILABLE.TRUNCATED_RESPONSE`.
    #[must_use]
    pub fn truncated_response(mut self) -> Self {
        self.sub = Some(EngineUnavailableSub::TruncatedResponse);
        self
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        let sub = match spec_sub.map(|s| s.name) {
            None => None,
            Some("CONNECTION_FAILED") => Some(EngineUnavailableSub::ConnectionFailed),
            Some("BUSY") => Some(EngineUnavailableSub::Busy),
            Some("TIMEOUT") => Some(EngineUnavailableSub::Timeout),
            Some("TRUNCATED_RESPONSE") => Some(EngineUnavailableSub::TruncatedResponse),
            Some(other) => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            engine: p.need("engine")?,
            url: p.need("url")?,
            engine_type: p.take("engine_type")?,
            count: p.take("count")?,
            cause: p.take("cause")?,
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for EngineUnavailable {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        self.sub.as_ref().map(EngineUnavailableSub::spec)
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![
            Some(self.engine.encode()),
            Some(self.url.encode()),
            self.engine_type.as_ref().map(ParamValue::encode),
            self.count.as_ref().map(ParamValue::encode),
            self.cause.as_ref().map(ParamValue::encode),
        ]
    }
    fn caused_by(&self) -> Option<&Cause> {
        self.cause.as_ref()
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for EngineUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for EngineUnavailable {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.cause.as_ref()?.error().map(|e| e as &(dyn StdError + 'static))
    }
}

impl From<EngineUnavailable> for Error {
    fn from(e: EngineUnavailable) -> Self {
        Error::EngineUnavailable(Box::new(e))
    }
}

// ── FIELD_TYPE_CONFLICT ──────────────────────────────────────────────────────────────────────────────────────

/// `FIELD_TYPE_CONFLICT`: `field <field> type conflict: type <type>[, from <from>][, to <to>]`
///
/// SQLSTATE `40001` · conflict · retry the transaction · HTTP 409 · area `writes` · rules `TYP-3`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct FieldTypeConflict {
    /// `field`: `identifier`.
    pub field: Identifier,
    /// `type`: `type_name`.
    pub r#type: TypeName,
    /// `from`: `value` (optional).
    pub from: Option<Value>,
    /// `to`: `value` (optional).
    pub to: Option<Value>,
    site: Site,
}

impl FieldTypeConflict {
    /// The catalog row of `FIELD_TYPE_CONFLICT`.
    pub const SPEC: &'static Spec = &Spec {
        name: "FIELD_TYPE_CONFLICT",
        class: Class::Condition,
        area: "writes",
        sqlstate: "40001",
        kind: Kind::Conflict,
        retry: Retry::Transaction,
        http: 409,
        aligned: None,
        rules: &["TYP-3"],
        message: &[
            Lit("field "),
            Mark(0),
            Lit(" type conflict: type "),
            Mark(1),
            Opt(&[Lit(", from "), Mark(2)]),
            Opt(&[Lit(", to "), Mark(3)]),
        ],
        params: &[
            ParamSpec {
                name: "field",
                ty: "identifier",
                optional: false,
            },
            ParamSpec {
                name: "type",
                ty: "type_name",
                optional: false,
            },
            ParamSpec {
                name: "from",
                ty: "value",
                optional: true,
            },
            ParamSpec {
                name: "to",
                ty: "value",
                optional: true,
            },
        ],
        subs: &[],
    };

    /// Builds `FIELD_TYPE_CONFLICT` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(field: impl Into<Identifier>, r#type: impl Into<TypeName>) -> Self {
        Self {
            field: field.into(),
            r#type: r#type.into(),
            from: None,
            to: None,
            site: Site::here(),
        }
    }

    /// Sets `from`.
    #[must_use]
    pub fn from(mut self, from: impl Into<Value>) -> Self {
        self.from = Some(from.into());
        self
    }

    /// Sets `to`.
    #[must_use]
    pub fn to(mut self, to: impl Into<Value>) -> Self {
        self.to = Some(to.into());
        self
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        Ok(Self {
            field: p.need("field")?,
            r#type: p.need("type")?,
            from: p.take("from")?,
            to: p.take("to")?,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for FieldTypeConflict {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        None
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![
            Some(self.field.encode()),
            Some(self.r#type.encode()),
            self.from.as_ref().map(ParamValue::encode),
            self.to.as_ref().map(ParamValue::encode),
        ]
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for FieldTypeConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for FieldTypeConflict {}

impl From<FieldTypeConflict> for Error {
    fn from(e: FieldTypeConflict) -> Self {
        Error::FieldTypeConflict(Box::new(e))
    }
}

// ── INTERNAL_ERROR_COMMIT ────────────────────────────────────────────────────────────────────────────────────

/// `INTERNAL_ERROR_COMMIT`: `internal error (commit)`
///
/// SQLSTATE `XX000` · failed · never retried · HTTP 500 · internal: raised only through its subconditions.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InternalErrorCommit {
    /// The subcondition: the broken invariant.
    pub sub: InternalErrorCommitSub,
    site: Site,
}

/// The subconditions of [`InternalErrorCommit`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum InternalErrorCommitSub {
    /// `INTERNAL_ERROR_COMMIT.DUPLICATE_TABLE_ID`
    DuplicateTableId,
    /// `INTERNAL_ERROR_COMMIT.INVALID_FIELD_ID`
    InvalidFieldId(internal_error_commit::InvalidFieldId),
    /// `INTERNAL_ERROR_COMMIT.INVALID_PARTITION_FIELD_ID`
    InvalidPartitionFieldId(internal_error_commit::InvalidPartitionFieldId),
    /// `INTERNAL_ERROR_COMMIT.INVALID_STATISTICS`
    InvalidStatistics(internal_error_commit::InvalidStatistics),
    /// `INTERNAL_ERROR_COMMIT.PARTITION_VALUE_STATISTICS_MISMATCH`
    PartitionValueStatisticsMismatch(internal_error_commit::PartitionValueStatisticsMismatch),
    /// `INTERNAL_ERROR_COMMIT.INVALID_INLINE_FILE`
    InvalidInlineFile(internal_error_commit::InvalidInlineFile),
    /// `INTERNAL_ERROR_COMMIT.FOOTER_SIZE_MISMATCH`
    FooterSizeMismatch(internal_error_commit::FooterSizeMismatch),
    /// `INTERNAL_ERROR_COMMIT.INVALID_OWNED_PREFIX`
    InvalidOwnedPrefix(internal_error_commit::InvalidOwnedPrefix),
    /// `INTERNAL_ERROR_COMMIT.DELETION_VECTOR_OUT_OF_RANGE`
    DeletionVectorOutOfRange(internal_error_commit::DeletionVectorOutOfRange),
    /// `INTERNAL_ERROR_COMMIT.INVALID_ID_CLASS`
    InvalidIdClass(internal_error_commit::InvalidIdClass),
    /// `INTERNAL_ERROR_COMMIT.TABLE_NOT_FOUND`
    TableNotFound,
}

/// The subconditions of [`InternalErrorCommit`] that have parameters of their own.
pub mod internal_error_commit {
    use crate::types::{CommitSeq, Identifier, StoragePath};

    /// `INTERNAL_ERROR_COMMIT.INVALID_FIELD_ID`: `internal error (commit): invalid field id: field <field>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct InvalidFieldId {
        /// `field`: `identifier`.
        pub field: Identifier,
    }

    /// `INTERNAL_ERROR_COMMIT.INVALID_PARTITION_FIELD_ID`: `internal error (commit): invalid partition field id: field <field>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct InvalidPartitionFieldId {
        /// `field`: `identifier`.
        pub field: Identifier,
    }

    /// `INTERNAL_ERROR_COMMIT.INVALID_STATISTICS`: `internal error (commit): invalid statistics[, field <field>][, column <column>][, file <file>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct InvalidStatistics {
        /// `field`: `identifier` (optional).
        pub field: Option<Identifier>,
        /// `column`: `identifier` (optional).
        pub column: Option<Identifier>,
        /// `file`: `path` (optional).
        pub file: Option<StoragePath>,
    }

    impl InvalidStatistics {
        /// Sets `field`.
        #[must_use]
        pub fn field(mut self, field: impl Into<Identifier>) -> Self {
            self.field = Some(field.into());
            self
        }

        /// Sets `column`.
        #[must_use]
        pub fn column(mut self, column: impl Into<Identifier>) -> Self {
            self.column = Some(column.into());
            self
        }

        /// Sets `file`.
        #[must_use]
        pub fn file(mut self, file: impl Into<StoragePath>) -> Self {
            self.file = Some(file.into());
            self
        }
    }

    /// `INTERNAL_ERROR_COMMIT.PARTITION_VALUE_STATISTICS_MISMATCH`: `internal error (commit): partition value statistics mismatch[, file <file>][, seq <seq>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct PartitionValueStatisticsMismatch {
        /// `file`: `path` (optional).
        pub file: Option<StoragePath>,
        /// `seq`: `commit_seq` (optional).
        pub seq: Option<CommitSeq>,
    }

    impl PartitionValueStatisticsMismatch {
        /// Sets `file`.
        #[must_use]
        pub fn file(mut self, file: impl Into<StoragePath>) -> Self {
            self.file = Some(file.into());
            self
        }

        /// Sets `seq`.
        #[must_use]
        pub fn seq(mut self, seq: impl Into<CommitSeq>) -> Self {
            self.seq = Some(seq.into());
            self
        }
    }

    /// `INTERNAL_ERROR_COMMIT.INVALID_INLINE_FILE`: `internal error (commit): invalid inline file[, file <file>][, seq <seq>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct InvalidInlineFile {
        /// `file`: `path` (optional).
        pub file: Option<StoragePath>,
        /// `seq`: `commit_seq` (optional).
        pub seq: Option<CommitSeq>,
    }

    impl InvalidInlineFile {
        /// Sets `file`.
        #[must_use]
        pub fn file(mut self, file: impl Into<StoragePath>) -> Self {
            self.file = Some(file.into());
            self
        }

        /// Sets `seq`.
        #[must_use]
        pub fn seq(mut self, seq: impl Into<CommitSeq>) -> Self {
            self.seq = Some(seq.into());
            self
        }
    }

    /// `INTERNAL_ERROR_COMMIT.FOOTER_SIZE_MISMATCH`: `internal error (commit): footer size mismatch: seq <seq>, footer <footer>[, file <file>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct FooterSizeMismatch {
        /// `seq`: `commit_seq`.
        pub seq: CommitSeq,
        /// `footer`: `size`.
        pub footer: u64,
        /// `file`: `path` (optional).
        pub file: Option<StoragePath>,
    }

    impl FooterSizeMismatch {
        /// Sets `file`.
        #[must_use]
        pub fn file(mut self, file: impl Into<StoragePath>) -> Self {
            self.file = Some(file.into());
            self
        }
    }

    /// `INTERNAL_ERROR_COMMIT.INVALID_OWNED_PREFIX`: `internal error (commit): invalid owned prefix[, prefix <prefix>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct InvalidOwnedPrefix {
        /// `prefix`: `path` (optional).
        pub prefix: Option<StoragePath>,
    }

    impl InvalidOwnedPrefix {
        /// Sets `prefix`.
        #[must_use]
        pub fn prefix(mut self, prefix: impl Into<StoragePath>) -> Self {
            self.prefix = Some(prefix.into());
            self
        }
    }

    /// `INTERNAL_ERROR_COMMIT.DELETION_VECTOR_OUT_OF_RANGE`: `internal error (commit): deletion vector out of range: file <file>[, seq <seq>][, path <path>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct DeletionVectorOutOfRange {
        /// `file`: `path`.
        pub file: StoragePath,
        /// `seq`: `commit_seq` (optional).
        pub seq: Option<CommitSeq>,
        /// `path`: `path` (optional).
        pub path: Option<StoragePath>,
    }

    impl DeletionVectorOutOfRange {
        /// Sets `seq`.
        #[must_use]
        pub fn seq(mut self, seq: impl Into<CommitSeq>) -> Self {
            self.seq = Some(seq.into());
            self
        }

        /// Sets `path`.
        #[must_use]
        pub fn path(mut self, path: impl Into<StoragePath>) -> Self {
            self.path = Some(path.into());
            self
        }
    }

    /// `INTERNAL_ERROR_COMMIT.INVALID_ID_CLASS`: `internal error (commit): invalid id class: kind <kind>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct InvalidIdClass {
        /// `kind`: `identifier`.
        pub kind: Identifier,
    }
}

impl InternalErrorCommitSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::DuplicateTableId => &InternalErrorCommit::SPEC.subs[0],
            Self::InvalidFieldId(_) => &InternalErrorCommit::SPEC.subs[1],
            Self::InvalidPartitionFieldId(_) => &InternalErrorCommit::SPEC.subs[2],
            Self::InvalidStatistics(_) => &InternalErrorCommit::SPEC.subs[3],
            Self::PartitionValueStatisticsMismatch(_) => &InternalErrorCommit::SPEC.subs[4],
            Self::InvalidInlineFile(_) => &InternalErrorCommit::SPEC.subs[5],
            Self::FooterSizeMismatch(_) => &InternalErrorCommit::SPEC.subs[6],
            Self::InvalidOwnedPrefix(_) => &InternalErrorCommit::SPEC.subs[7],
            Self::DeletionVectorOutOfRange(_) => &InternalErrorCommit::SPEC.subs[8],
            Self::InvalidIdClass(_) => &InternalErrorCommit::SPEC.subs[9],
            Self::TableNotFound => &InternalErrorCommit::SPEC.subs[10],
        }
    }
}

impl InternalErrorCommit {
    /// The catalog row of `INTERNAL_ERROR_COMMIT`.
    pub const SPEC: &'static Spec = &Spec {
        name: "INTERNAL_ERROR_COMMIT",
        class: Class::Internal,
        area: "internal",
        sqlstate: "XX000",
        kind: Kind::Failed,
        retry: Retry::Never,
        http: 500,
        aligned: None,
        rules: &[],
        message: &[Lit("internal error (commit)")],
        params: &[],
        subs: &[
            SubSpec {
                name: "DUPLICATE_TABLE_ID",
                message: &[Lit("internal error (commit): duplicate table id")],
                params: &[],
            },
            SubSpec {
                name: "INVALID_FIELD_ID",
                message: &[Lit("internal error (commit): invalid field id: field "), Mark(0)],
                params: &[ParamSpec {
                    name: "field",
                    ty: "identifier",
                    optional: false,
                }],
            },
            SubSpec {
                name: "INVALID_PARTITION_FIELD_ID",
                message: &[
                    Lit("internal error (commit): invalid partition field id: field "),
                    Mark(0),
                ],
                params: &[ParamSpec {
                    name: "field",
                    ty: "identifier",
                    optional: false,
                }],
            },
            SubSpec {
                name: "INVALID_STATISTICS",
                message: &[
                    Lit("internal error (commit): invalid statistics"),
                    Opt(&[Lit(", field "), Mark(0)]),
                    Opt(&[Lit(", column "), Mark(1)]),
                    Opt(&[Lit(", file "), Mark(2)]),
                ],
                params: &[
                    ParamSpec {
                        name: "field",
                        ty: "identifier",
                        optional: true,
                    },
                    ParamSpec {
                        name: "column",
                        ty: "identifier",
                        optional: true,
                    },
                    ParamSpec {
                        name: "file",
                        ty: "path",
                        optional: true,
                    },
                ],
            },
            SubSpec {
                name: "PARTITION_VALUE_STATISTICS_MISMATCH",
                message: &[
                    Lit("internal error (commit): partition value statistics mismatch"),
                    Opt(&[Lit(", file "), Mark(0)]),
                    Opt(&[Lit(", seq "), Mark(1)]),
                ],
                params: &[
                    ParamSpec {
                        name: "file",
                        ty: "path",
                        optional: true,
                    },
                    ParamSpec {
                        name: "seq",
                        ty: "commit_seq",
                        optional: true,
                    },
                ],
            },
            SubSpec {
                name: "INVALID_INLINE_FILE",
                message: &[
                    Lit("internal error (commit): invalid inline file"),
                    Opt(&[Lit(", file "), Mark(0)]),
                    Opt(&[Lit(", seq "), Mark(1)]),
                ],
                params: &[
                    ParamSpec {
                        name: "file",
                        ty: "path",
                        optional: true,
                    },
                    ParamSpec {
                        name: "seq",
                        ty: "commit_seq",
                        optional: true,
                    },
                ],
            },
            SubSpec {
                name: "FOOTER_SIZE_MISMATCH",
                message: &[
                    Lit("internal error (commit): footer size mismatch: seq "),
                    Mark(0),
                    Lit(", footer "),
                    Mark(1),
                    Opt(&[Lit(", file "), Mark(2)]),
                ],
                params: &[
                    ParamSpec {
                        name: "seq",
                        ty: "commit_seq",
                        optional: false,
                    },
                    ParamSpec {
                        name: "footer",
                        ty: "size",
                        optional: false,
                    },
                    ParamSpec {
                        name: "file",
                        ty: "path",
                        optional: true,
                    },
                ],
            },
            SubSpec {
                name: "INVALID_OWNED_PREFIX",
                message: &[
                    Lit("internal error (commit): invalid owned prefix"),
                    Opt(&[Lit(", prefix "), Mark(0)]),
                ],
                params: &[ParamSpec {
                    name: "prefix",
                    ty: "path",
                    optional: true,
                }],
            },
            SubSpec {
                name: "DELETION_VECTOR_OUT_OF_RANGE",
                message: &[
                    Lit("internal error (commit): deletion vector out of range: file "),
                    Mark(0),
                    Opt(&[Lit(", seq "), Mark(1)]),
                    Opt(&[Lit(", path "), Mark(2)]),
                ],
                params: &[
                    ParamSpec {
                        name: "file",
                        ty: "path",
                        optional: false,
                    },
                    ParamSpec {
                        name: "seq",
                        ty: "commit_seq",
                        optional: true,
                    },
                    ParamSpec {
                        name: "path",
                        ty: "path",
                        optional: true,
                    },
                ],
            },
            SubSpec {
                name: "INVALID_ID_CLASS",
                message: &[Lit("internal error (commit): invalid id class: kind "), Mark(0)],
                params: &[ParamSpec {
                    name: "kind",
                    ty: "identifier",
                    optional: false,
                }],
            },
            SubSpec {
                name: "TABLE_NOT_FOUND",
                message: &[Lit("internal error (commit): table not found")],
                params: &[],
            },
        ],
    };

    #[track_caller]
    fn of(sub: InternalErrorCommitSub) -> Self {
        Self {
            sub,
            site: Site::here(),
        }
    }

    /// Builds `INTERNAL_ERROR_COMMIT.DUPLICATE_TABLE_ID`.
    #[must_use]
    #[track_caller]
    pub fn duplicate_table_id() -> Self {
        Self::of(InternalErrorCommitSub::DuplicateTableId)
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_FIELD_ID` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn invalid_field_id(field: impl Into<Identifier>) -> Self {
        Self::of(InternalErrorCommitSub::InvalidFieldId(
            internal_error_commit::InvalidFieldId { field: field.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_PARTITION_FIELD_ID` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn invalid_partition_field_id(field: impl Into<Identifier>) -> Self {
        Self::of(InternalErrorCommitSub::InvalidPartitionFieldId(
            internal_error_commit::InvalidPartitionFieldId { field: field.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_STATISTICS`.
    #[must_use]
    #[track_caller]
    pub fn invalid_statistics() -> Self {
        Self::invalid_statistics_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_STATISTICS`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn invalid_statistics_with(
        f: impl FnOnce(internal_error_commit::InvalidStatistics) -> internal_error_commit::InvalidStatistics,
    ) -> Self {
        Self::of(InternalErrorCommitSub::InvalidStatistics(f(
            internal_error_commit::InvalidStatistics {
                field: None,
                column: None,
                file: None,
            },
        )))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.PARTITION_VALUE_STATISTICS_MISMATCH`.
    #[must_use]
    #[track_caller]
    pub fn partition_value_statistics_mismatch() -> Self {
        Self::partition_value_statistics_mismatch_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_COMMIT.PARTITION_VALUE_STATISTICS_MISMATCH`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn partition_value_statistics_mismatch_with(
        f: impl FnOnce(
            internal_error_commit::PartitionValueStatisticsMismatch,
        ) -> internal_error_commit::PartitionValueStatisticsMismatch,
    ) -> Self {
        Self::of(InternalErrorCommitSub::PartitionValueStatisticsMismatch(f(
            internal_error_commit::PartitionValueStatisticsMismatch { file: None, seq: None },
        )))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_INLINE_FILE`.
    #[must_use]
    #[track_caller]
    pub fn invalid_inline_file() -> Self {
        Self::invalid_inline_file_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_INLINE_FILE`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn invalid_inline_file_with(
        f: impl FnOnce(internal_error_commit::InvalidInlineFile) -> internal_error_commit::InvalidInlineFile,
    ) -> Self {
        Self::of(InternalErrorCommitSub::InvalidInlineFile(f(
            internal_error_commit::InvalidInlineFile { file: None, seq: None },
        )))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.FOOTER_SIZE_MISMATCH` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn footer_size_mismatch(seq: impl Into<CommitSeq>, footer: impl Into<u64>) -> Self {
        Self::footer_size_mismatch_with(seq, footer, |s| s)
    }

    /// Builds `INTERNAL_ERROR_COMMIT.FOOTER_SIZE_MISMATCH` with its required parameters, setting its optional ones.
    #[must_use]
    #[track_caller]
    pub fn footer_size_mismatch_with(
        seq: impl Into<CommitSeq>,
        footer: impl Into<u64>,
        f: impl FnOnce(internal_error_commit::FooterSizeMismatch) -> internal_error_commit::FooterSizeMismatch,
    ) -> Self {
        Self::of(InternalErrorCommitSub::FooterSizeMismatch(f(
            internal_error_commit::FooterSizeMismatch {
                seq: seq.into(),
                footer: footer.into(),
                file: None,
            },
        )))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_OWNED_PREFIX`.
    #[must_use]
    #[track_caller]
    pub fn invalid_owned_prefix() -> Self {
        Self::invalid_owned_prefix_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_OWNED_PREFIX`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn invalid_owned_prefix_with(
        f: impl FnOnce(internal_error_commit::InvalidOwnedPrefix) -> internal_error_commit::InvalidOwnedPrefix,
    ) -> Self {
        Self::of(InternalErrorCommitSub::InvalidOwnedPrefix(f(
            internal_error_commit::InvalidOwnedPrefix { prefix: None },
        )))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.DELETION_VECTOR_OUT_OF_RANGE` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn deletion_vector_out_of_range(file: impl Into<StoragePath>) -> Self {
        Self::deletion_vector_out_of_range_with(file, |s| s)
    }

    /// Builds `INTERNAL_ERROR_COMMIT.DELETION_VECTOR_OUT_OF_RANGE` with its required parameters, setting its optional ones.
    #[must_use]
    #[track_caller]
    pub fn deletion_vector_out_of_range_with(
        file: impl Into<StoragePath>,
        f: impl FnOnce(internal_error_commit::DeletionVectorOutOfRange) -> internal_error_commit::DeletionVectorOutOfRange,
    ) -> Self {
        Self::of(InternalErrorCommitSub::DeletionVectorOutOfRange(f(
            internal_error_commit::DeletionVectorOutOfRange {
                file: file.into(),
                seq: None,
                path: None,
            },
        )))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.INVALID_ID_CLASS` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn invalid_id_class(kind: impl Into<Identifier>) -> Self {
        Self::of(InternalErrorCommitSub::InvalidIdClass(
            internal_error_commit::InvalidIdClass { kind: kind.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_COMMIT.TABLE_NOT_FOUND`.
    #[must_use]
    #[track_caller]
    pub fn table_not_found() -> Self {
        Self::of(InternalErrorCommitSub::TableNotFound)
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?.ok_or(DecodeError::MissingSub(Self::SPEC.name))?;
        let p = Params::new(Self::SPEC, Some(spec_sub), pairs)?;
        let sub = match spec_sub.name {
            "DUPLICATE_TABLE_ID" => InternalErrorCommitSub::DuplicateTableId,
            "INVALID_FIELD_ID" => InternalErrorCommitSub::InvalidFieldId(internal_error_commit::InvalidFieldId {
                field: p.need("field")?,
            }),
            "INVALID_PARTITION_FIELD_ID" => {
                InternalErrorCommitSub::InvalidPartitionFieldId(internal_error_commit::InvalidPartitionFieldId {
                    field: p.need("field")?,
                })
            }
            "INVALID_STATISTICS" => {
                InternalErrorCommitSub::InvalidStatistics(internal_error_commit::InvalidStatistics {
                    field: p.take("field")?,
                    column: p.take("column")?,
                    file: p.take("file")?,
                })
            }
            "PARTITION_VALUE_STATISTICS_MISMATCH" => InternalErrorCommitSub::PartitionValueStatisticsMismatch(
                internal_error_commit::PartitionValueStatisticsMismatch {
                    file: p.take("file")?,
                    seq: p.take("seq")?,
                },
            ),
            "INVALID_INLINE_FILE" => {
                InternalErrorCommitSub::InvalidInlineFile(internal_error_commit::InvalidInlineFile {
                    file: p.take("file")?,
                    seq: p.take("seq")?,
                })
            }
            "FOOTER_SIZE_MISMATCH" => {
                InternalErrorCommitSub::FooterSizeMismatch(internal_error_commit::FooterSizeMismatch {
                    seq: p.need("seq")?,
                    footer: p.need("footer")?,
                    file: p.take("file")?,
                })
            }
            "INVALID_OWNED_PREFIX" => {
                InternalErrorCommitSub::InvalidOwnedPrefix(internal_error_commit::InvalidOwnedPrefix {
                    prefix: p.take("prefix")?,
                })
            }
            "DELETION_VECTOR_OUT_OF_RANGE" => {
                InternalErrorCommitSub::DeletionVectorOutOfRange(internal_error_commit::DeletionVectorOutOfRange {
                    file: p.need("file")?,
                    seq: p.take("seq")?,
                    path: p.take("path")?,
                })
            }
            "INVALID_ID_CLASS" => {
                InternalErrorCommitSub::InvalidIdClass(internal_error_commit::InvalidIdClass { kind: p.need("kind")? })
            }
            "TABLE_NOT_FOUND" => InternalErrorCommitSub::TableNotFound,
            other => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for InternalErrorCommit {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        Some(self.sub.spec())
    }
    fn values(&self) -> Vec<Option<String>> {
        match &self.sub {
            InternalErrorCommitSub::DuplicateTableId | InternalErrorCommitSub::TableNotFound => vec![],
            InternalErrorCommitSub::InvalidFieldId(s) => vec![Some(s.field.encode())],
            InternalErrorCommitSub::InvalidPartitionFieldId(s) => vec![Some(s.field.encode())],
            InternalErrorCommitSub::InvalidStatistics(s) => vec![
                s.field.as_ref().map(ParamValue::encode),
                s.column.as_ref().map(ParamValue::encode),
                s.file.as_ref().map(ParamValue::encode),
            ],
            InternalErrorCommitSub::PartitionValueStatisticsMismatch(s) => vec![
                s.file.as_ref().map(ParamValue::encode),
                s.seq.as_ref().map(ParamValue::encode),
            ],
            InternalErrorCommitSub::InvalidInlineFile(s) => vec![
                s.file.as_ref().map(ParamValue::encode),
                s.seq.as_ref().map(ParamValue::encode),
            ],
            InternalErrorCommitSub::FooterSizeMismatch(s) => vec![
                Some(s.seq.encode()),
                Some(s.footer.encode()),
                s.file.as_ref().map(ParamValue::encode),
            ],
            InternalErrorCommitSub::InvalidOwnedPrefix(s) => vec![s.prefix.as_ref().map(ParamValue::encode)],
            InternalErrorCommitSub::DeletionVectorOutOfRange(s) => vec![
                Some(s.file.encode()),
                s.seq.as_ref().map(ParamValue::encode),
                s.path.as_ref().map(ParamValue::encode),
            ],
            InternalErrorCommitSub::InvalidIdClass(s) => vec![Some(s.kind.encode())],
        }
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for InternalErrorCommit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for InternalErrorCommit {}

impl From<InternalErrorCommit> for Error {
    fn from(e: InternalErrorCommit) -> Self {
        Error::InternalErrorCommit(Box::new(e))
    }
}

// ── INTERNAL_ERROR_ICEBERG_SERVER ────────────────────────────────────────────────────────────────────────────

/// `INTERNAL_ERROR_ICEBERG_SERVER`: `internal error (iceberg server)`
///
/// SQLSTATE `XX000` · failed · never retried · HTTP 500 · internal: raised only through its subconditions.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InternalErrorIcebergServer {
    /// The subcondition: the broken invariant.
    pub sub: InternalErrorIcebergServerSub,
    site: Site,
}

/// The subconditions of [`InternalErrorIcebergServer`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum InternalErrorIcebergServerSub {
    /// `INTERNAL_ERROR_ICEBERG_SERVER.MALFORMED_MANIFEST`
    MalformedManifest(internal_error_iceberg_server::MalformedManifest),
    /// `INTERNAL_ERROR_ICEBERG_SERVER.DELETE_FILE_WRITE_FAILED`
    DeleteFileWriteFailed(internal_error_iceberg_server::DeleteFileWriteFailed),
    /// `INTERNAL_ERROR_ICEBERG_SERVER.TABLE_METADATA_SERIALIZE_FAILED`
    TableMetadataSerializeFailed(internal_error_iceberg_server::TableMetadataSerializeFailed),
    /// `INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_SOURCE_NOT_FOUND`
    PartitionSourceNotFound(internal_error_iceberg_server::PartitionSourceNotFound),
    /// `INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_VALUE_TYPE_MISMATCH`
    PartitionValueTypeMismatch(internal_error_iceberg_server::PartitionValueTypeMismatch),
    /// `INTERNAL_ERROR_ICEBERG_SERVER.MISSING_FILE_CONTENT`
    MissingFileContent(internal_error_iceberg_server::MissingFileContent),
    /// `INTERNAL_ERROR_ICEBERG_SERVER.SNAPSHOT_DEFINITION_NOT_FOUND`
    SnapshotDefinitionNotFound(internal_error_iceberg_server::SnapshotDefinitionNotFound),
    /// `INTERNAL_ERROR_ICEBERG_SERVER.REF_UPDATE_FAILED`
    RefUpdateFailed(internal_error_iceberg_server::RefUpdateFailed),
}

/// The subconditions of [`InternalErrorIcebergServer`] that have parameters of their own.
pub mod internal_error_iceberg_server {
    use crate::types::{Cause, CommitSeq, Identifier, RefName, StoragePath};

    /// `INTERNAL_ERROR_ICEBERG_SERVER.MALFORMED_MANIFEST`: `internal error (iceberg server): malformed manifest[: <cause>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct MalformedManifest {
        /// `cause`: `cause` (optional).
        pub cause: Option<Cause>,
    }

    impl MalformedManifest {
        /// Sets `cause`, which is also the error's `source()`.
        #[must_use]
        pub fn cause(mut self, cause: impl Into<Cause>) -> Self {
            self.cause = Some(cause.into());
            self
        }
    }

    /// `INTERNAL_ERROR_ICEBERG_SERVER.DELETE_FILE_WRITE_FAILED`: `internal error (iceberg server): delete file write failed: <cause>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct DeleteFileWriteFailed {
        /// `cause`: `cause`.
        pub cause: Cause,
    }

    /// `INTERNAL_ERROR_ICEBERG_SERVER.TABLE_METADATA_SERIALIZE_FAILED`: `internal error (iceberg server): table metadata serialize failed: path <path>: <cause>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct TableMetadataSerializeFailed {
        /// `path`: `path`.
        pub path: StoragePath,
        /// `cause`: `cause`.
        pub cause: Cause,
    }

    /// `INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_SOURCE_NOT_FOUND`: `internal error (iceberg server): partition source not found: field <field>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct PartitionSourceNotFound {
        /// `field`: `identifier`.
        pub field: Identifier,
    }

    /// `INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_VALUE_TYPE_MISMATCH`: `internal error (iceberg server): partition value type mismatch: file <file>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct PartitionValueTypeMismatch {
        /// `file`: `path`.
        pub file: StoragePath,
    }

    /// `INTERNAL_ERROR_ICEBERG_SERVER.MISSING_FILE_CONTENT`: `internal error (iceberg server): missing file content: file <file>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct MissingFileContent {
        /// `file`: `path`.
        pub file: StoragePath,
    }

    /// `INTERNAL_ERROR_ICEBERG_SERVER.SNAPSHOT_DEFINITION_NOT_FOUND`: `internal error (iceberg server): snapshot definition not found: seq <seq>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct SnapshotDefinitionNotFound {
        /// `seq`: `commit_seq`.
        pub seq: CommitSeq,
    }

    /// `INTERNAL_ERROR_ICEBERG_SERVER.REF_UPDATE_FAILED`: `internal error (iceberg server): ref update failed: pipeline <pipeline>, ref <ref>, status <status>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct RefUpdateFailed {
        /// `pipeline`: `identifier`.
        pub pipeline: Identifier,
        /// `ref`: `ref_name`.
        pub r#ref: RefName,
        /// `status`: `number`.
        pub status: i64,
    }
}

impl InternalErrorIcebergServerSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::MalformedManifest(_) => &InternalErrorIcebergServer::SPEC.subs[0],
            Self::DeleteFileWriteFailed(_) => &InternalErrorIcebergServer::SPEC.subs[1],
            Self::TableMetadataSerializeFailed(_) => &InternalErrorIcebergServer::SPEC.subs[2],
            Self::PartitionSourceNotFound(_) => &InternalErrorIcebergServer::SPEC.subs[3],
            Self::PartitionValueTypeMismatch(_) => &InternalErrorIcebergServer::SPEC.subs[4],
            Self::MissingFileContent(_) => &InternalErrorIcebergServer::SPEC.subs[5],
            Self::SnapshotDefinitionNotFound(_) => &InternalErrorIcebergServer::SPEC.subs[6],
            Self::RefUpdateFailed(_) => &InternalErrorIcebergServer::SPEC.subs[7],
        }
    }
}

impl InternalErrorIcebergServer {
    /// The catalog row of `INTERNAL_ERROR_ICEBERG_SERVER`.
    pub const SPEC: &'static Spec = &Spec {
        name: "INTERNAL_ERROR_ICEBERG_SERVER",
        class: Class::Internal,
        area: "internal",
        sqlstate: "XX000",
        kind: Kind::Failed,
        retry: Retry::Never,
        http: 500,
        aligned: None,
        rules: &[],
        message: &[Lit("internal error (iceberg server)")],
        params: &[],
        subs: &[
            SubSpec {
                name: "MALFORMED_MANIFEST",
                message: &[
                    Lit("internal error (iceberg server): malformed manifest"),
                    Opt(&[Lit(": "), Mark(0)]),
                ],
                params: &[ParamSpec {
                    name: "cause",
                    ty: "cause",
                    optional: true,
                }],
            },
            SubSpec {
                name: "DELETE_FILE_WRITE_FAILED",
                message: &[
                    Lit("internal error (iceberg server): delete file write failed: "),
                    Mark(0),
                ],
                params: &[ParamSpec {
                    name: "cause",
                    ty: "cause",
                    optional: false,
                }],
            },
            SubSpec {
                name: "TABLE_METADATA_SERIALIZE_FAILED",
                message: &[
                    Lit("internal error (iceberg server): table metadata serialize failed: path "),
                    Mark(0),
                    Lit(": "),
                    Mark(1),
                ],
                params: &[
                    ParamSpec {
                        name: "path",
                        ty: "path",
                        optional: false,
                    },
                    ParamSpec {
                        name: "cause",
                        ty: "cause",
                        optional: false,
                    },
                ],
            },
            SubSpec {
                name: "PARTITION_SOURCE_NOT_FOUND",
                message: &[
                    Lit("internal error (iceberg server): partition source not found: field "),
                    Mark(0),
                ],
                params: &[ParamSpec {
                    name: "field",
                    ty: "identifier",
                    optional: false,
                }],
            },
            SubSpec {
                name: "PARTITION_VALUE_TYPE_MISMATCH",
                message: &[
                    Lit("internal error (iceberg server): partition value type mismatch: file "),
                    Mark(0),
                ],
                params: &[ParamSpec {
                    name: "file",
                    ty: "path",
                    optional: false,
                }],
            },
            SubSpec {
                name: "MISSING_FILE_CONTENT",
                message: &[
                    Lit("internal error (iceberg server): missing file content: file "),
                    Mark(0),
                ],
                params: &[ParamSpec {
                    name: "file",
                    ty: "path",
                    optional: false,
                }],
            },
            SubSpec {
                name: "SNAPSHOT_DEFINITION_NOT_FOUND",
                message: &[
                    Lit("internal error (iceberg server): snapshot definition not found: seq "),
                    Mark(0),
                ],
                params: &[ParamSpec {
                    name: "seq",
                    ty: "commit_seq",
                    optional: false,
                }],
            },
            SubSpec {
                name: "REF_UPDATE_FAILED",
                message: &[
                    Lit("internal error (iceberg server): ref update failed: pipeline "),
                    Mark(0),
                    Lit(", ref "),
                    Mark(1),
                    Lit(", status "),
                    Mark(2),
                ],
                params: &[
                    ParamSpec {
                        name: "pipeline",
                        ty: "identifier",
                        optional: false,
                    },
                    ParamSpec {
                        name: "ref",
                        ty: "ref_name",
                        optional: false,
                    },
                    ParamSpec {
                        name: "status",
                        ty: "number",
                        optional: false,
                    },
                ],
            },
        ],
    };

    #[track_caller]
    fn of(sub: InternalErrorIcebergServerSub) -> Self {
        Self {
            sub,
            site: Site::here(),
        }
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.MALFORMED_MANIFEST`.
    #[must_use]
    #[track_caller]
    pub fn malformed_manifest() -> Self {
        Self::malformed_manifest_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.MALFORMED_MANIFEST`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn malformed_manifest_with(
        f: impl FnOnce(internal_error_iceberg_server::MalformedManifest) -> internal_error_iceberg_server::MalformedManifest,
    ) -> Self {
        Self::of(InternalErrorIcebergServerSub::MalformedManifest(f(
            internal_error_iceberg_server::MalformedManifest { cause: None },
        )))
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.DELETE_FILE_WRITE_FAILED` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn delete_file_write_failed(cause: impl Into<Cause>) -> Self {
        Self::of(InternalErrorIcebergServerSub::DeleteFileWriteFailed(
            internal_error_iceberg_server::DeleteFileWriteFailed { cause: cause.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.TABLE_METADATA_SERIALIZE_FAILED` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn table_metadata_serialize_failed(path: impl Into<StoragePath>, cause: impl Into<Cause>) -> Self {
        Self::of(InternalErrorIcebergServerSub::TableMetadataSerializeFailed(
            internal_error_iceberg_server::TableMetadataSerializeFailed {
                path: path.into(),
                cause: cause.into(),
            },
        ))
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_SOURCE_NOT_FOUND` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn partition_source_not_found(field: impl Into<Identifier>) -> Self {
        Self::of(InternalErrorIcebergServerSub::PartitionSourceNotFound(
            internal_error_iceberg_server::PartitionSourceNotFound { field: field.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.PARTITION_VALUE_TYPE_MISMATCH` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn partition_value_type_mismatch(file: impl Into<StoragePath>) -> Self {
        Self::of(InternalErrorIcebergServerSub::PartitionValueTypeMismatch(
            internal_error_iceberg_server::PartitionValueTypeMismatch { file: file.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.MISSING_FILE_CONTENT` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn missing_file_content(file: impl Into<StoragePath>) -> Self {
        Self::of(InternalErrorIcebergServerSub::MissingFileContent(
            internal_error_iceberg_server::MissingFileContent { file: file.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.SNAPSHOT_DEFINITION_NOT_FOUND` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn snapshot_definition_not_found(seq: impl Into<CommitSeq>) -> Self {
        Self::of(InternalErrorIcebergServerSub::SnapshotDefinitionNotFound(
            internal_error_iceberg_server::SnapshotDefinitionNotFound { seq: seq.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_ICEBERG_SERVER.REF_UPDATE_FAILED` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn ref_update_failed(
        pipeline: impl Into<Identifier>,
        r#ref: impl Into<RefName>,
        status: impl Into<i64>,
    ) -> Self {
        Self::of(InternalErrorIcebergServerSub::RefUpdateFailed(
            internal_error_iceberg_server::RefUpdateFailed {
                pipeline: pipeline.into(),
                r#ref: r#ref.into(),
                status: status.into(),
            },
        ))
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?.ok_or(DecodeError::MissingSub(Self::SPEC.name))?;
        let p = Params::new(Self::SPEC, Some(spec_sub), pairs)?;
        let sub =
            match spec_sub.name {
                "MALFORMED_MANIFEST" => {
                    InternalErrorIcebergServerSub::MalformedManifest(internal_error_iceberg_server::MalformedManifest {
                        cause: p.take("cause")?,
                    })
                }
                "DELETE_FILE_WRITE_FAILED" => InternalErrorIcebergServerSub::DeleteFileWriteFailed(
                    internal_error_iceberg_server::DeleteFileWriteFailed {
                        cause: p.need("cause")?,
                    },
                ),
                "TABLE_METADATA_SERIALIZE_FAILED" => InternalErrorIcebergServerSub::TableMetadataSerializeFailed(
                    internal_error_iceberg_server::TableMetadataSerializeFailed {
                        path: p.need("path")?,
                        cause: p.need("cause")?,
                    },
                ),
                "PARTITION_SOURCE_NOT_FOUND" => InternalErrorIcebergServerSub::PartitionSourceNotFound(
                    internal_error_iceberg_server::PartitionSourceNotFound {
                        field: p.need("field")?,
                    },
                ),
                "PARTITION_VALUE_TYPE_MISMATCH" => InternalErrorIcebergServerSub::PartitionValueTypeMismatch(
                    internal_error_iceberg_server::PartitionValueTypeMismatch { file: p.need("file")? },
                ),
                "MISSING_FILE_CONTENT" => InternalErrorIcebergServerSub::MissingFileContent(
                    internal_error_iceberg_server::MissingFileContent { file: p.need("file")? },
                ),
                "SNAPSHOT_DEFINITION_NOT_FOUND" => InternalErrorIcebergServerSub::SnapshotDefinitionNotFound(
                    internal_error_iceberg_server::SnapshotDefinitionNotFound { seq: p.need("seq")? },
                ),
                "REF_UPDATE_FAILED" => {
                    InternalErrorIcebergServerSub::RefUpdateFailed(internal_error_iceberg_server::RefUpdateFailed {
                        pipeline: p.need("pipeline")?,
                        r#ref: p.need("ref")?,
                        status: p.need("status")?,
                    })
                }
                other => {
                    return Err(DecodeError::UnknownSub {
                        condition: Self::SPEC.name,
                        sub: other.to_owned(),
                    });
                }
            };
        Ok(Self {
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for InternalErrorIcebergServer {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        Some(self.sub.spec())
    }
    fn values(&self) -> Vec<Option<String>> {
        match &self.sub {
            InternalErrorIcebergServerSub::MalformedManifest(s) => vec![s.cause.as_ref().map(ParamValue::encode)],
            InternalErrorIcebergServerSub::DeleteFileWriteFailed(s) => vec![Some(s.cause.encode())],
            InternalErrorIcebergServerSub::TableMetadataSerializeFailed(s) => {
                vec![Some(s.path.encode()), Some(s.cause.encode())]
            }
            InternalErrorIcebergServerSub::PartitionSourceNotFound(s) => vec![Some(s.field.encode())],
            InternalErrorIcebergServerSub::PartitionValueTypeMismatch(s) => vec![Some(s.file.encode())],
            InternalErrorIcebergServerSub::MissingFileContent(s) => vec![Some(s.file.encode())],
            InternalErrorIcebergServerSub::SnapshotDefinitionNotFound(s) => vec![Some(s.seq.encode())],
            InternalErrorIcebergServerSub::RefUpdateFailed(s) => vec![
                Some(s.pipeline.encode()),
                Some(s.r#ref.encode()),
                Some(s.status.encode()),
            ],
        }
    }
    fn caused_by(&self) -> Option<&Cause> {
        match &self.sub {
            InternalErrorIcebergServerSub::MalformedManifest(s) => s.cause.as_ref(),
            InternalErrorIcebergServerSub::DeleteFileWriteFailed(s) => Some(&s.cause),
            InternalErrorIcebergServerSub::TableMetadataSerializeFailed(s) => Some(&s.cause),
            InternalErrorIcebergServerSub::PartitionSourceNotFound(_)
            | InternalErrorIcebergServerSub::PartitionValueTypeMismatch(_)
            | InternalErrorIcebergServerSub::MissingFileContent(_)
            | InternalErrorIcebergServerSub::SnapshotDefinitionNotFound(_)
            | InternalErrorIcebergServerSub::RefUpdateFailed(_) => None,
        }
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for InternalErrorIcebergServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for InternalErrorIcebergServer {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.caused_by()?.error().map(|e| e as &(dyn StdError + 'static))
    }
}

impl From<InternalErrorIcebergServer> for Error {
    fn from(e: InternalErrorIcebergServer) -> Self {
        Error::InternalErrorIcebergServer(Box::new(e))
    }
}

// ── INTERNAL_ERROR_LAKE ──────────────────────────────────────────────────────────────────────────────────────

/// `INTERNAL_ERROR_LAKE`: `internal error (lake)`
///
/// SQLSTATE `XX000` · failed · never retried · HTTP 500 · internal: raised only through its subconditions.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InternalErrorLake {
    /// The subcondition: the broken invariant.
    pub sub: InternalErrorLakeSub,
    site: Site,
}

/// The subconditions of [`InternalErrorLake`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum InternalErrorLakeSub {
    /// `INTERNAL_ERROR_LAKE.MALFORMED_PARTITION_FIELD`
    MalformedPartitionField(internal_error_lake::MalformedPartitionField),
    /// `INTERNAL_ERROR_LAKE.PARTITION_SOURCE_NOT_FOUND`
    PartitionSourceNotFound,
    /// `INTERNAL_ERROR_LAKE.MISSING_NESTED_FIELD`
    MissingNestedField(internal_error_lake::MissingNestedField),
    /// `INTERNAL_ERROR_LAKE.MALFORMED_COMMIT_CHANGE`
    MalformedCommitChange(internal_error_lake::MalformedCommitChange),
    /// `INTERNAL_ERROR_LAKE.COMMIT_TIME_OUT_OF_RANGE`
    CommitTimeOutOfRange(internal_error_lake::CommitTimeOutOfRange),
    /// `INTERNAL_ERROR_LAKE.TABLE_SNAPSHOT_NOT_FOUND`
    TableSnapshotNotFound(internal_error_lake::TableSnapshotNotFound),
    /// `INTERNAL_ERROR_LAKE.TABLE_DEFINITION_NOT_FOUND`
    TableDefinitionNotFound,
    /// `INTERNAL_ERROR_LAKE.NEW_REF_NOT_FOUND`
    NewRefNotFound,
    /// `INTERNAL_ERROR_LAKE.MALFORMED_TABLE_DEFINITION`
    MalformedTableDefinition(internal_error_lake::MalformedTableDefinition),
}

/// The subconditions of [`InternalErrorLake`] that have parameters of their own.
pub mod internal_error_lake {
    use crate::types::{Cause, CommitSeq, Identifier, Point, QualifiedName, Value};

    /// `INTERNAL_ERROR_LAKE.MALFORMED_PARTITION_FIELD`: `internal error (lake): malformed partition field[, value <value>][, field <field>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct MalformedPartitionField {
        /// `value`: `value` (optional).
        pub value: Option<Value>,
        /// `field`: `identifier` (optional).
        pub field: Option<Identifier>,
    }

    impl MalformedPartitionField {
        /// Sets `value`.
        #[must_use]
        pub fn value(mut self, value: impl Into<Value>) -> Self {
            self.value = Some(value.into());
            self
        }

        /// Sets `field`.
        #[must_use]
        pub fn field(mut self, field: impl Into<Identifier>) -> Self {
            self.field = Some(field.into());
            self
        }
    }

    /// `INTERNAL_ERROR_LAKE.MISSING_NESTED_FIELD`: `internal error (lake): missing nested field: engine type <engine_type>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct MissingNestedField {
        /// `engine_type`: `identifier`.
        pub engine_type: Identifier,
    }

    /// `INTERNAL_ERROR_LAKE.MALFORMED_COMMIT_CHANGE`: `internal error (lake): malformed commit change[, value <value>][, key <key>][, point <point>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct MalformedCommitChange {
        /// `value`: `value` (optional).
        pub value: Option<Value>,
        /// `key`: `list` (optional).
        pub key: Option<Vec<String>>,
        /// `point`: `point` (optional).
        pub point: Option<Point>,
    }

    impl MalformedCommitChange {
        /// Sets `value`.
        #[must_use]
        pub fn value(mut self, value: impl Into<Value>) -> Self {
            self.value = Some(value.into());
            self
        }

        /// Sets `key`.
        #[must_use]
        pub fn key(mut self, key: impl IntoIterator<Item = impl Into<String>>) -> Self {
            self.key = Some(key.into_iter().map(Into::into).collect());
            self
        }

        /// Sets `point`.
        #[must_use]
        pub fn point(mut self, point: impl Into<Point>) -> Self {
            self.point = Some(point.into());
            self
        }
    }

    /// `INTERNAL_ERROR_LAKE.COMMIT_TIME_OUT_OF_RANGE`: `internal error (lake): commit time out of range: seq <seq>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct CommitTimeOutOfRange {
        /// `seq`: `commit_seq`.
        pub seq: CommitSeq,
    }

    /// `INTERNAL_ERROR_LAKE.TABLE_SNAPSHOT_NOT_FOUND`: `internal error (lake): table snapshot not found: table <table>, snapshot <snapshot>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct TableSnapshotNotFound {
        /// `table`: `qualified_name`.
        pub table: QualifiedName,
        /// `snapshot`: `commit_seq`.
        pub snapshot: CommitSeq,
    }

    /// `INTERNAL_ERROR_LAKE.MALFORMED_TABLE_DEFINITION`: `internal error (lake): malformed table definition[, part <part>][: <cause>]`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct MalformedTableDefinition {
        /// `part`: `identifier` (optional).
        pub part: Option<Identifier>,
        /// `cause`: `cause` (optional).
        pub cause: Option<Cause>,
    }

    impl MalformedTableDefinition {
        /// Sets `part`.
        #[must_use]
        pub fn part(mut self, part: impl Into<Identifier>) -> Self {
            self.part = Some(part.into());
            self
        }

        /// Sets `cause`, which is also the error's `source()`.
        #[must_use]
        pub fn cause(mut self, cause: impl Into<Cause>) -> Self {
            self.cause = Some(cause.into());
            self
        }
    }
}

impl InternalErrorLakeSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::MalformedPartitionField(_) => &InternalErrorLake::SPEC.subs[0],
            Self::PartitionSourceNotFound => &InternalErrorLake::SPEC.subs[1],
            Self::MissingNestedField(_) => &InternalErrorLake::SPEC.subs[2],
            Self::MalformedCommitChange(_) => &InternalErrorLake::SPEC.subs[3],
            Self::CommitTimeOutOfRange(_) => &InternalErrorLake::SPEC.subs[4],
            Self::TableSnapshotNotFound(_) => &InternalErrorLake::SPEC.subs[5],
            Self::TableDefinitionNotFound => &InternalErrorLake::SPEC.subs[6],
            Self::NewRefNotFound => &InternalErrorLake::SPEC.subs[7],
            Self::MalformedTableDefinition(_) => &InternalErrorLake::SPEC.subs[8],
        }
    }
}

impl InternalErrorLake {
    /// The catalog row of `INTERNAL_ERROR_LAKE`.
    pub const SPEC: &'static Spec = &Spec {
        name: "INTERNAL_ERROR_LAKE",
        class: Class::Internal,
        area: "internal",
        sqlstate: "XX000",
        kind: Kind::Failed,
        retry: Retry::Never,
        http: 500,
        aligned: None,
        rules: &[],
        message: &[Lit("internal error (lake)")],
        params: &[],
        subs: &[
            SubSpec {
                name: "MALFORMED_PARTITION_FIELD",
                message: &[
                    Lit("internal error (lake): malformed partition field"),
                    Opt(&[Lit(", value "), Mark(0)]),
                    Opt(&[Lit(", field "), Mark(1)]),
                ],
                params: &[
                    ParamSpec {
                        name: "value",
                        ty: "value",
                        optional: true,
                    },
                    ParamSpec {
                        name: "field",
                        ty: "identifier",
                        optional: true,
                    },
                ],
            },
            SubSpec {
                name: "PARTITION_SOURCE_NOT_FOUND",
                message: &[Lit("internal error (lake): partition source not found")],
                params: &[],
            },
            SubSpec {
                name: "MISSING_NESTED_FIELD",
                message: &[
                    Lit("internal error (lake): missing nested field: engine type "),
                    Mark(0),
                ],
                params: &[ParamSpec {
                    name: "engine_type",
                    ty: "identifier",
                    optional: false,
                }],
            },
            SubSpec {
                name: "MALFORMED_COMMIT_CHANGE",
                message: &[
                    Lit("internal error (lake): malformed commit change"),
                    Opt(&[Lit(", value "), Mark(0)]),
                    Opt(&[Lit(", key "), Mark(1)]),
                    Opt(&[Lit(", point "), Mark(2)]),
                ],
                params: &[
                    ParamSpec {
                        name: "value",
                        ty: "value",
                        optional: true,
                    },
                    ParamSpec {
                        name: "key",
                        ty: "list",
                        optional: true,
                    },
                    ParamSpec {
                        name: "point",
                        ty: "point",
                        optional: true,
                    },
                ],
            },
            SubSpec {
                name: "COMMIT_TIME_OUT_OF_RANGE",
                message: &[Lit("internal error (lake): commit time out of range: seq "), Mark(0)],
                params: &[ParamSpec {
                    name: "seq",
                    ty: "commit_seq",
                    optional: false,
                }],
            },
            SubSpec {
                name: "TABLE_SNAPSHOT_NOT_FOUND",
                message: &[
                    Lit("internal error (lake): table snapshot not found: table "),
                    Mark(0),
                    Lit(", snapshot "),
                    Mark(1),
                ],
                params: &[
                    ParamSpec {
                        name: "table",
                        ty: "qualified_name",
                        optional: false,
                    },
                    ParamSpec {
                        name: "snapshot",
                        ty: "commit_seq",
                        optional: false,
                    },
                ],
            },
            SubSpec {
                name: "TABLE_DEFINITION_NOT_FOUND",
                message: &[Lit("internal error (lake): table definition not found")],
                params: &[],
            },
            SubSpec {
                name: "NEW_REF_NOT_FOUND",
                message: &[Lit("internal error (lake): new ref not found")],
                params: &[],
            },
            SubSpec {
                name: "MALFORMED_TABLE_DEFINITION",
                message: &[
                    Lit("internal error (lake): malformed table definition"),
                    Opt(&[Lit(", part "), Mark(0)]),
                    Opt(&[Lit(": "), Mark(1)]),
                ],
                params: &[
                    ParamSpec {
                        name: "part",
                        ty: "identifier",
                        optional: true,
                    },
                    ParamSpec {
                        name: "cause",
                        ty: "cause",
                        optional: true,
                    },
                ],
            },
        ],
    };

    #[track_caller]
    fn of(sub: InternalErrorLakeSub) -> Self {
        Self {
            sub,
            site: Site::here(),
        }
    }

    /// Builds `INTERNAL_ERROR_LAKE.MALFORMED_PARTITION_FIELD`.
    #[must_use]
    #[track_caller]
    pub fn malformed_partition_field() -> Self {
        Self::malformed_partition_field_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_LAKE.MALFORMED_PARTITION_FIELD`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn malformed_partition_field_with(
        f: impl FnOnce(internal_error_lake::MalformedPartitionField) -> internal_error_lake::MalformedPartitionField,
    ) -> Self {
        Self::of(InternalErrorLakeSub::MalformedPartitionField(f(
            internal_error_lake::MalformedPartitionField {
                value: None,
                field: None,
            },
        )))
    }

    /// Builds `INTERNAL_ERROR_LAKE.PARTITION_SOURCE_NOT_FOUND`.
    #[must_use]
    #[track_caller]
    pub fn partition_source_not_found() -> Self {
        Self::of(InternalErrorLakeSub::PartitionSourceNotFound)
    }

    /// Builds `INTERNAL_ERROR_LAKE.MISSING_NESTED_FIELD` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn missing_nested_field(engine_type: impl Into<Identifier>) -> Self {
        Self::of(InternalErrorLakeSub::MissingNestedField(
            internal_error_lake::MissingNestedField {
                engine_type: engine_type.into(),
            },
        ))
    }

    /// Builds `INTERNAL_ERROR_LAKE.MALFORMED_COMMIT_CHANGE`.
    #[must_use]
    #[track_caller]
    pub fn malformed_commit_change() -> Self {
        Self::malformed_commit_change_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_LAKE.MALFORMED_COMMIT_CHANGE`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn malformed_commit_change_with(
        f: impl FnOnce(internal_error_lake::MalformedCommitChange) -> internal_error_lake::MalformedCommitChange,
    ) -> Self {
        Self::of(InternalErrorLakeSub::MalformedCommitChange(f(
            internal_error_lake::MalformedCommitChange {
                value: None,
                key: None,
                point: None,
            },
        )))
    }

    /// Builds `INTERNAL_ERROR_LAKE.COMMIT_TIME_OUT_OF_RANGE` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn commit_time_out_of_range(seq: impl Into<CommitSeq>) -> Self {
        Self::of(InternalErrorLakeSub::CommitTimeOutOfRange(
            internal_error_lake::CommitTimeOutOfRange { seq: seq.into() },
        ))
    }

    /// Builds `INTERNAL_ERROR_LAKE.TABLE_SNAPSHOT_NOT_FOUND` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn table_snapshot_not_found(table: impl Into<QualifiedName>, snapshot: impl Into<CommitSeq>) -> Self {
        Self::of(InternalErrorLakeSub::TableSnapshotNotFound(
            internal_error_lake::TableSnapshotNotFound {
                table: table.into(),
                snapshot: snapshot.into(),
            },
        ))
    }

    /// Builds `INTERNAL_ERROR_LAKE.TABLE_DEFINITION_NOT_FOUND`.
    #[must_use]
    #[track_caller]
    pub fn table_definition_not_found() -> Self {
        Self::of(InternalErrorLakeSub::TableDefinitionNotFound)
    }

    /// Builds `INTERNAL_ERROR_LAKE.NEW_REF_NOT_FOUND`.
    #[must_use]
    #[track_caller]
    pub fn new_ref_not_found() -> Self {
        Self::of(InternalErrorLakeSub::NewRefNotFound)
    }

    /// Builds `INTERNAL_ERROR_LAKE.MALFORMED_TABLE_DEFINITION`.
    #[must_use]
    #[track_caller]
    pub fn malformed_table_definition() -> Self {
        Self::malformed_table_definition_with(|s| s)
    }

    /// Builds `INTERNAL_ERROR_LAKE.MALFORMED_TABLE_DEFINITION`, setting its optional parameters.
    #[must_use]
    #[track_caller]
    pub fn malformed_table_definition_with(
        f: impl FnOnce(internal_error_lake::MalformedTableDefinition) -> internal_error_lake::MalformedTableDefinition,
    ) -> Self {
        Self::of(InternalErrorLakeSub::MalformedTableDefinition(f(
            internal_error_lake::MalformedTableDefinition {
                part: None,
                cause: None,
            },
        )))
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?.ok_or(DecodeError::MissingSub(Self::SPEC.name))?;
        let p = Params::new(Self::SPEC, Some(spec_sub), pairs)?;
        let sub = match spec_sub.name {
            "MALFORMED_PARTITION_FIELD" => {
                InternalErrorLakeSub::MalformedPartitionField(internal_error_lake::MalformedPartitionField {
                    value: p.take("value")?,
                    field: p.take("field")?,
                })
            }
            "PARTITION_SOURCE_NOT_FOUND" => InternalErrorLakeSub::PartitionSourceNotFound,
            "MISSING_NESTED_FIELD" => {
                InternalErrorLakeSub::MissingNestedField(internal_error_lake::MissingNestedField {
                    engine_type: p.need("engine_type")?,
                })
            }
            "MALFORMED_COMMIT_CHANGE" => {
                InternalErrorLakeSub::MalformedCommitChange(internal_error_lake::MalformedCommitChange {
                    value: p.take("value")?,
                    key: p.take("key")?,
                    point: p.take("point")?,
                })
            }
            "COMMIT_TIME_OUT_OF_RANGE" => {
                InternalErrorLakeSub::CommitTimeOutOfRange(internal_error_lake::CommitTimeOutOfRange {
                    seq: p.need("seq")?,
                })
            }
            "TABLE_SNAPSHOT_NOT_FOUND" => {
                InternalErrorLakeSub::TableSnapshotNotFound(internal_error_lake::TableSnapshotNotFound {
                    table: p.need("table")?,
                    snapshot: p.need("snapshot")?,
                })
            }
            "TABLE_DEFINITION_NOT_FOUND" => InternalErrorLakeSub::TableDefinitionNotFound,
            "NEW_REF_NOT_FOUND" => InternalErrorLakeSub::NewRefNotFound,
            "MALFORMED_TABLE_DEFINITION" => {
                InternalErrorLakeSub::MalformedTableDefinition(internal_error_lake::MalformedTableDefinition {
                    part: p.take("part")?,
                    cause: p.take("cause")?,
                })
            }
            other => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for InternalErrorLake {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        Some(self.sub.spec())
    }
    fn values(&self) -> Vec<Option<String>> {
        match &self.sub {
            InternalErrorLakeSub::PartitionSourceNotFound
            | InternalErrorLakeSub::TableDefinitionNotFound
            | InternalErrorLakeSub::NewRefNotFound => vec![],
            InternalErrorLakeSub::MalformedPartitionField(s) => vec![
                s.value.as_ref().map(ParamValue::encode),
                s.field.as_ref().map(ParamValue::encode),
            ],
            InternalErrorLakeSub::MissingNestedField(s) => vec![Some(s.engine_type.encode())],
            InternalErrorLakeSub::MalformedCommitChange(s) => vec![
                s.value.as_ref().map(ParamValue::encode),
                s.key.as_ref().map(ParamValue::encode),
                s.point.as_ref().map(ParamValue::encode),
            ],
            InternalErrorLakeSub::CommitTimeOutOfRange(s) => vec![Some(s.seq.encode())],
            InternalErrorLakeSub::TableSnapshotNotFound(s) => vec![Some(s.table.encode()), Some(s.snapshot.encode())],
            InternalErrorLakeSub::MalformedTableDefinition(s) => vec![
                s.part.as_ref().map(ParamValue::encode),
                s.cause.as_ref().map(ParamValue::encode),
            ],
        }
    }
    fn caused_by(&self) -> Option<&Cause> {
        match &self.sub {
            InternalErrorLakeSub::MalformedTableDefinition(s) => s.cause.as_ref(),
            InternalErrorLakeSub::MalformedPartitionField(_)
            | InternalErrorLakeSub::PartitionSourceNotFound
            | InternalErrorLakeSub::MissingNestedField(_)
            | InternalErrorLakeSub::MalformedCommitChange(_)
            | InternalErrorLakeSub::CommitTimeOutOfRange(_)
            | InternalErrorLakeSub::TableSnapshotNotFound(_)
            | InternalErrorLakeSub::TableDefinitionNotFound
            | InternalErrorLakeSub::NewRefNotFound => None,
        }
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for InternalErrorLake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for InternalErrorLake {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.caused_by()?.error().map(|e| e as &(dyn StdError + 'static))
    }
}

impl From<InternalErrorLake> for Error {
    fn from(e: InternalErrorLake) -> Self {
        Error::InternalErrorLake(Box::new(e))
    }
}

// ── INVALID_ENGINE_TYPE ──────────────────────────────────────────────────────────────────────────────────────

/// `INVALID_ENGINE_TYPE`: `invalid engine type <engine_type>: known <known>`
///
/// SQLSTATE `22023` · usage · never retried · HTTP 400 · area `iceberg`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InvalidEngineType {
    /// `engine_type`: `identifier`.
    pub engine_type: Identifier,
    /// `known`: `list`.
    pub known: Vec<String>,
    site: Site,
}

impl InvalidEngineType {
    /// The catalog row of `INVALID_ENGINE_TYPE`.
    pub const SPEC: &'static Spec = &Spec {
        name: "INVALID_ENGINE_TYPE",
        class: Class::Condition,
        area: "iceberg",
        sqlstate: "22023",
        kind: Kind::Usage,
        retry: Retry::Never,
        http: 400,
        aligned: None,
        rules: &[],
        message: &[Lit("invalid engine type "), Mark(0), Lit(": known "), Mark(1)],
        params: &[
            ParamSpec {
                name: "engine_type",
                ty: "identifier",
                optional: false,
            },
            ParamSpec {
                name: "known",
                ty: "list",
                optional: false,
            },
        ],
        subs: &[],
    };

    /// Builds `INVALID_ENGINE_TYPE` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(engine_type: impl Into<Identifier>, known: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            engine_type: engine_type.into(),
            known: known.into_iter().map(Into::into).collect(),
            site: Site::here(),
        }
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        Ok(Self {
            engine_type: p.need("engine_type")?,
            known: p.need("known")?,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for InvalidEngineType {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        None
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![Some(self.engine_type.encode()), Some(self.known.encode())]
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for InvalidEngineType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for InvalidEngineType {}

impl From<InvalidEngineType> for Error {
    fn from(e: InvalidEngineType) -> Self {
        Error::InvalidEngineType(Box::new(e))
    }
}

// ── LAKE_CORRUPTED ───────────────────────────────────────────────────────────────────────────────────────────

/// `LAKE_CORRUPTED`: `lake corrupted`
///
/// SQLSTATE `XX001` · failed · never retried · HTTP 500 · internal: raised only through its subconditions.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct LakeCorrupted {
    /// The subcondition: the broken invariant.
    pub sub: LakeCorruptedSub,
    site: Site,
}

/// The subconditions of [`LakeCorrupted`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum LakeCorruptedSub {
    /// `LAKE_CORRUPTED.REF_PARENT_CYCLE`
    RefParentCycle(lake_corrupted::RefParentCycle),
}

/// The subconditions of [`LakeCorrupted`] that have parameters of their own.
pub mod lake_corrupted {
    use crate::types::CommitSeq;

    /// `LAKE_CORRUPTED.REF_PARENT_CYCLE`: `lake corrupted (ref parent cycle): seq <seq>`
    #[derive(Debug, Clone, PartialEq)]
    #[non_exhaustive]
    pub struct RefParentCycle {
        /// `seq`: `commit_seq`.
        pub seq: CommitSeq,
    }
}

impl LakeCorruptedSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::RefParentCycle(_) => &LakeCorrupted::SPEC.subs[0],
        }
    }
}

impl LakeCorrupted {
    /// The catalog row of `LAKE_CORRUPTED`.
    pub const SPEC: &'static Spec = &Spec {
        name: "LAKE_CORRUPTED",
        class: Class::Internal,
        area: "internal",
        sqlstate: "XX001",
        kind: Kind::Failed,
        retry: Retry::Never,
        http: 500,
        aligned: None,
        rules: &[],
        message: &[Lit("lake corrupted")],
        params: &[],
        subs: &[SubSpec {
            name: "REF_PARENT_CYCLE",
            message: &[Lit("lake corrupted (ref parent cycle): seq "), Mark(0)],
            params: &[ParamSpec {
                name: "seq",
                ty: "commit_seq",
                optional: false,
            }],
        }],
    };

    #[track_caller]
    fn of(sub: LakeCorruptedSub) -> Self {
        Self {
            sub,
            site: Site::here(),
        }
    }

    /// Builds `LAKE_CORRUPTED.REF_PARENT_CYCLE` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn ref_parent_cycle(seq: impl Into<CommitSeq>) -> Self {
        Self::of(LakeCorruptedSub::RefParentCycle(lake_corrupted::RefParentCycle {
            seq: seq.into(),
        }))
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?.ok_or(DecodeError::MissingSub(Self::SPEC.name))?;
        let p = Params::new(Self::SPEC, Some(spec_sub), pairs)?;
        let sub = match spec_sub.name {
            "REF_PARENT_CYCLE" => {
                LakeCorruptedSub::RefParentCycle(lake_corrupted::RefParentCycle { seq: p.need("seq")? })
            }
            other => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for LakeCorrupted {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        Some(self.sub.spec())
    }
    fn values(&self) -> Vec<Option<String>> {
        match &self.sub {
            LakeCorruptedSub::RefParentCycle(s) => vec![Some(s.seq.encode())],
        }
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for LakeCorrupted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for LakeCorrupted {}

impl From<LakeCorrupted> for Error {
    fn from(e: LakeCorrupted) -> Self {
        Error::LakeCorrupted(Box::new(e))
    }
}

// ── MISSING_STATEMENT ────────────────────────────────────────────────────────────────────────────────────────

/// `MISSING_STATEMENT`: `missing statement`
///
/// SQLSTATE `22023` · usage · never retried · HTTP 400 · area `sql_session,ui_api`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MissingStatement {
    /// The subcondition, if any.
    pub sub: Option<MissingStatementSub>,
    site: Site,
}

/// The subconditions of [`MissingStatement`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum MissingStatementSub {
    /// `MISSING_STATEMENT.EMPTY_TEXT`
    EmptyText,
    /// `MISSING_STATEMENT.NO_SOURCE`
    NoSource,
}

impl MissingStatementSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::EmptyText => &MissingStatement::SPEC.subs[0],
            Self::NoSource => &MissingStatement::SPEC.subs[1],
        }
    }
}

impl MissingStatement {
    /// The catalog row of `MISSING_STATEMENT`.
    pub const SPEC: &'static Spec = &Spec {
        name: "MISSING_STATEMENT",
        class: Class::Condition,
        area: "sql_session,ui_api",
        sqlstate: "22023",
        kind: Kind::Usage,
        retry: Retry::Never,
        http: 400,
        aligned: None,
        rules: &[],
        message: &[Lit("missing statement")],
        params: &[],
        subs: &[
            SubSpec {
                name: "EMPTY_TEXT",
                message: &[Lit("missing statement (empty text)")],
                params: &[],
            },
            SubSpec {
                name: "NO_SOURCE",
                message: &[Lit("missing statement (no source)")],
                params: &[],
            },
        ],
    };

    /// Builds `MISSING_STATEMENT`, which has no required parameters.
    #[must_use]
    #[track_caller]
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            sub: None,
            site: Site::here(),
        }
    }

    /// Makes it `MISSING_STATEMENT.EMPTY_TEXT`.
    #[must_use]
    pub fn empty_text(mut self) -> Self {
        self.sub = Some(MissingStatementSub::EmptyText);
        self
    }

    /// Makes it `MISSING_STATEMENT.NO_SOURCE`.
    #[must_use]
    pub fn no_source(mut self) -> Self {
        self.sub = Some(MissingStatementSub::NoSource);
        self
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        Params::new(Self::SPEC, spec_sub, pairs)?;
        let sub = match spec_sub.map(|s| s.name) {
            None => None,
            Some("EMPTY_TEXT") => Some(MissingStatementSub::EmptyText),
            Some("NO_SOURCE") => Some(MissingStatementSub::NoSource),
            Some(other) => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for MissingStatement {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        self.sub.as_ref().map(MissingStatementSub::spec)
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![]
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for MissingStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for MissingStatement {}

impl From<MissingStatement> for Error {
    fn from(e: MissingStatement) -> Self {
        Error::MissingStatement(Box::new(e))
    }
}

// ── PARQUET_READ_FAILED ──────────────────────────────────────────────────────────────────────────────────────

/// `PARQUET_READ_FAILED`: `parquet read failed: value <value>: <cause>`
///
/// SQLSTATE `XX001` · failed · never retried · HTTP 500 · boundary `parquet`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ParquetReadFailed {
    /// `value`: `value`.
    pub value: Value,
    /// `cause`: `cause`.
    pub cause: Cause,
    site: Site,
}

impl ParquetReadFailed {
    /// The catalog row of `PARQUET_READ_FAILED`.
    pub const SPEC: &'static Spec = &Spec {
        name: "PARQUET_READ_FAILED",
        class: Class::Boundary,
        area: "parquet",
        sqlstate: "XX001",
        kind: Kind::Failed,
        retry: Retry::Never,
        http: 500,
        aligned: None,
        rules: &[],
        message: &[Lit("parquet read failed: value "), Mark(0), Lit(": "), Mark(1)],
        params: &[
            ParamSpec {
                name: "value",
                ty: "value",
                optional: false,
            },
            ParamSpec {
                name: "cause",
                ty: "cause",
                optional: false,
            },
        ],
        subs: &[],
    };

    /// Builds `PARQUET_READ_FAILED` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(value: impl Into<Value>, cause: impl Into<Cause>) -> Self {
        Self {
            value: value.into(),
            cause: cause.into(),
            site: Site::here(),
        }
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        Ok(Self {
            value: p.need("value")?,
            cause: p.need("cause")?,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for ParquetReadFailed {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        None
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![Some(self.value.encode()), Some(self.cause.encode())]
    }
    fn caused_by(&self) -> Option<&Cause> {
        Some(&self.cause)
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for ParquetReadFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for ParquetReadFailed {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.cause.error().map(|e| e as &(dyn StdError + 'static))
    }
}

impl From<ParquetReadFailed> for Error {
    fn from(e: ParquetReadFailed) -> Self {
        Error::ParquetReadFailed(Box::new(e))
    }
}

// ── TABLE_ALREADY_EXISTS ─────────────────────────────────────────────────────────────────────────────────────

/// `TABLE_ALREADY_EXISTS`: `table <table> already exists[, ref <ref>][, operation <operation>]`
///
/// SQLSTATE `42P07` · usage · never retried · HTTP 409 · area `writes` · rules `TBL-1`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TableAlreadyExists {
    /// `table`: `qualified_name`.
    pub table: QualifiedName,
    /// `ref`: `ref_name` (optional).
    pub r#ref: Option<RefName>,
    /// `operation`: `identifier` (optional).
    pub operation: Option<Identifier>,
    site: Site,
}

impl TableAlreadyExists {
    /// The catalog row of `TABLE_ALREADY_EXISTS`.
    pub const SPEC: &'static Spec = &Spec {
        name: "TABLE_ALREADY_EXISTS",
        class: Class::Condition,
        area: "writes",
        sqlstate: "42P07",
        kind: Kind::Usage,
        retry: Retry::Never,
        http: 409,
        aligned: None,
        rules: &["TBL-1"],
        message: &[
            Lit("table "),
            Mark(0),
            Lit(" already exists"),
            Opt(&[Lit(", ref "), Mark(1)]),
            Opt(&[Lit(", operation "), Mark(2)]),
        ],
        params: &[
            ParamSpec {
                name: "table",
                ty: "qualified_name",
                optional: false,
            },
            ParamSpec {
                name: "ref",
                ty: "ref_name",
                optional: true,
            },
            ParamSpec {
                name: "operation",
                ty: "identifier",
                optional: true,
            },
        ],
        subs: &[],
    };

    /// Builds `TABLE_ALREADY_EXISTS` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(table: impl Into<QualifiedName>) -> Self {
        Self {
            table: table.into(),
            r#ref: None,
            operation: None,
            site: Site::here(),
        }
    }

    /// Sets `ref`.
    #[must_use]
    pub fn r#ref(mut self, r#ref: impl Into<RefName>) -> Self {
        self.r#ref = Some(r#ref.into());
        self
    }

    /// Sets `operation`.
    #[must_use]
    pub fn operation(mut self, operation: impl Into<Identifier>) -> Self {
        self.operation = Some(operation.into());
        self
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        Ok(Self {
            table: p.need("table")?,
            r#ref: p.take("ref")?,
            operation: p.take("operation")?,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for TableAlreadyExists {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        None
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![
            Some(self.table.encode()),
            self.r#ref.as_ref().map(ParamValue::encode),
            self.operation.as_ref().map(ParamValue::encode),
        ]
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for TableAlreadyExists {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for TableAlreadyExists {}

impl From<TableAlreadyExists> for Error {
    fn from(e: TableAlreadyExists) -> Self {
        Error::TableAlreadyExists(Box::new(e))
    }
}

// ── TABLE_NOT_FOUND ──────────────────────────────────────────────────────────────────────────────────────────

/// `TABLE_NOT_FOUND`: `table <table> not found[, ref <ref>][, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]`
///
/// SQLSTATE `42P01` · usage · never retried · HTTP 404 · area `catalogs`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TableNotFound {
    /// `table`: `qualified_name`.
    pub table: QualifiedName,
    /// `ref`: `ref_name` (optional).
    pub r#ref: Option<RefName>,
    /// `namespace`: `qualified_name` (optional).
    pub namespace: Option<QualifiedName>,
    /// `pipeline`: `identifier` (optional).
    pub pipeline: Option<Identifier>,
    /// `seq`: `commit_seq` (optional).
    pub seq: Option<CommitSeq>,
    /// `tables`: `list` (optional).
    pub tables: Option<Vec<String>>,
    /// The subcondition, if any.
    pub sub: Option<TableNotFoundSub>,
    site: Site,
}

/// The subconditions of [`TableNotFound`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum TableNotFoundSub {
    /// `TABLE_NOT_FOUND.AT_SEQUENCE`
    AtSequence,
    /// `TABLE_NOT_FOUND.IN_ANY_BRANCH`
    InAnyBranch,
    /// `TABLE_NOT_FOUND.AT_STATEMENT_START`
    AtStatementStart,
    /// `TABLE_NOT_FOUND.IN_TABLE_LIST`
    InTableList,
}

impl TableNotFoundSub {
    fn spec(&self) -> &'static SubSpec {
        match self {
            Self::AtSequence => &TableNotFound::SPEC.subs[0],
            Self::InAnyBranch => &TableNotFound::SPEC.subs[1],
            Self::AtStatementStart => &TableNotFound::SPEC.subs[2],
            Self::InTableList => &TableNotFound::SPEC.subs[3],
        }
    }
}

impl TableNotFound {
    /// The catalog row of `TABLE_NOT_FOUND`.
    pub const SPEC: &'static Spec = &Spec {
        name: "TABLE_NOT_FOUND",
        class: Class::Condition,
        area: "catalogs",
        sqlstate: "42P01",
        kind: Kind::Usage,
        retry: Retry::Never,
        http: 404,
        aligned: None,
        rules: &[],
        message: &[
            Lit("table "),
            Mark(0),
            Lit(" not found"),
            Opt(&[Lit(", ref "), Mark(1)]),
            Opt(&[Lit(", namespace "), Mark(2)]),
            Opt(&[Lit(", pipeline "), Mark(3)]),
            Opt(&[Lit(", seq "), Mark(4)]),
            Opt(&[Lit(", tables "), Mark(5)]),
        ],
        params: &[
            ParamSpec {
                name: "table",
                ty: "qualified_name",
                optional: false,
            },
            ParamSpec {
                name: "ref",
                ty: "ref_name",
                optional: true,
            },
            ParamSpec {
                name: "namespace",
                ty: "qualified_name",
                optional: true,
            },
            ParamSpec {
                name: "pipeline",
                ty: "identifier",
                optional: true,
            },
            ParamSpec {
                name: "seq",
                ty: "commit_seq",
                optional: true,
            },
            ParamSpec {
                name: "tables",
                ty: "list",
                optional: true,
            },
        ],
        subs: &[
            SubSpec {
                name: "AT_SEQUENCE",
                message: &[
                    Lit("table "),
                    Mark(0),
                    Lit(" not found (at sequence)"),
                    Opt(&[Lit(", ref "), Mark(1)]),
                    Opt(&[Lit(", namespace "), Mark(2)]),
                    Opt(&[Lit(", pipeline "), Mark(3)]),
                    Opt(&[Lit(", seq "), Mark(4)]),
                    Opt(&[Lit(", tables "), Mark(5)]),
                ],
                params: &[],
            },
            SubSpec {
                name: "IN_ANY_BRANCH",
                message: &[
                    Lit("table "),
                    Mark(0),
                    Lit(" not found (in any branch)"),
                    Opt(&[Lit(", ref "), Mark(1)]),
                    Opt(&[Lit(", namespace "), Mark(2)]),
                    Opt(&[Lit(", pipeline "), Mark(3)]),
                    Opt(&[Lit(", seq "), Mark(4)]),
                    Opt(&[Lit(", tables "), Mark(5)]),
                ],
                params: &[],
            },
            SubSpec {
                name: "AT_STATEMENT_START",
                message: &[
                    Lit("table "),
                    Mark(0),
                    Lit(" not found (at statement start)"),
                    Opt(&[Lit(", ref "), Mark(1)]),
                    Opt(&[Lit(", namespace "), Mark(2)]),
                    Opt(&[Lit(", pipeline "), Mark(3)]),
                    Opt(&[Lit(", seq "), Mark(4)]),
                    Opt(&[Lit(", tables "), Mark(5)]),
                ],
                params: &[],
            },
            SubSpec {
                name: "IN_TABLE_LIST",
                message: &[
                    Lit("table "),
                    Mark(0),
                    Lit(" not found (in table list)"),
                    Opt(&[Lit(", ref "), Mark(1)]),
                    Opt(&[Lit(", namespace "), Mark(2)]),
                    Opt(&[Lit(", pipeline "), Mark(3)]),
                    Opt(&[Lit(", seq "), Mark(4)]),
                    Opt(&[Lit(", tables "), Mark(5)]),
                ],
                params: &[],
            },
        ],
    };

    /// Builds `TABLE_NOT_FOUND` with its required parameters.
    #[must_use]
    #[track_caller]
    pub fn new(table: impl Into<QualifiedName>) -> Self {
        Self {
            table: table.into(),
            r#ref: None,
            namespace: None,
            pipeline: None,
            seq: None,
            tables: None,
            sub: None,
            site: Site::here(),
        }
    }

    /// Sets `ref`.
    #[must_use]
    pub fn r#ref(mut self, r#ref: impl Into<RefName>) -> Self {
        self.r#ref = Some(r#ref.into());
        self
    }

    /// Sets `namespace`.
    #[must_use]
    pub fn namespace(mut self, namespace: impl Into<QualifiedName>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    /// Sets `pipeline`.
    #[must_use]
    pub fn pipeline(mut self, pipeline: impl Into<Identifier>) -> Self {
        self.pipeline = Some(pipeline.into());
        self
    }

    /// Sets `seq`.
    #[must_use]
    pub fn seq(mut self, seq: impl Into<CommitSeq>) -> Self {
        self.seq = Some(seq.into());
        self
    }

    /// Sets `tables`.
    #[must_use]
    pub fn tables(mut self, tables: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.tables = Some(tables.into_iter().map(Into::into).collect());
        self
    }

    /// Makes it `TABLE_NOT_FOUND.AT_SEQUENCE`.
    #[must_use]
    pub fn at_sequence(mut self) -> Self {
        self.sub = Some(TableNotFoundSub::AtSequence);
        self
    }

    /// Makes it `TABLE_NOT_FOUND.IN_ANY_BRANCH`.
    #[must_use]
    pub fn in_any_branch(mut self) -> Self {
        self.sub = Some(TableNotFoundSub::InAnyBranch);
        self
    }

    /// Makes it `TABLE_NOT_FOUND.AT_STATEMENT_START`.
    #[must_use]
    pub fn at_statement_start(mut self) -> Self {
        self.sub = Some(TableNotFoundSub::AtStatementStart);
        self
    }

    /// Makes it `TABLE_NOT_FOUND.IN_TABLE_LIST`.
    #[must_use]
    pub fn in_table_list(mut self) -> Self {
        self.sub = Some(TableNotFoundSub::InTableList);
        self
    }

    fn decode(sub: Option<&str>, pairs: &[(String, String)]) -> Result<Self, DecodeError> {
        let spec_sub = sub_of(Self::SPEC, sub)?;
        let p = Params::new(Self::SPEC, spec_sub, pairs)?;
        let sub = match spec_sub.map(|s| s.name) {
            None => None,
            Some("AT_SEQUENCE") => Some(TableNotFoundSub::AtSequence),
            Some("IN_ANY_BRANCH") => Some(TableNotFoundSub::InAnyBranch),
            Some("AT_STATEMENT_START") => Some(TableNotFoundSub::AtStatementStart),
            Some("IN_TABLE_LIST") => Some(TableNotFoundSub::InTableList),
            Some(other) => {
                return Err(DecodeError::UnknownSub {
                    condition: Self::SPEC.name,
                    sub: other.to_owned(),
                });
            }
        };
        Ok(Self {
            table: p.need("table")?,
            r#ref: p.take("ref")?,
            namespace: p.take("namespace")?,
            pipeline: p.take("pipeline")?,
            seq: p.take("seq")?,
            tables: p.take("tables")?,
            sub,
            site: Site::UNKNOWN,
        })
    }
}

impl Condition for TableNotFound {
    fn spec(&self) -> &'static Spec {
        Self::SPEC
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        self.sub.as_ref().map(TableNotFoundSub::spec)
    }
    fn values(&self) -> Vec<Option<String>> {
        vec![
            Some(self.table.encode()),
            self.r#ref.as_ref().map(ParamValue::encode),
            self.namespace.as_ref().map(ParamValue::encode),
            self.pipeline.as_ref().map(ParamValue::encode),
            self.seq.as_ref().map(ParamValue::encode),
            self.tables.as_ref().map(ParamValue::encode),
        ]
    }
    fn site(&self) -> Site {
        self.site
    }
}

impl fmt::Display for TableNotFound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for TableNotFound {}

impl From<TableNotFound> for Error {
    fn from(e: TableNotFound) -> Self {
        Error::TableNotFound(Box::new(e))
    }
}

// ── The catalog ──────────────────────────────────────────────────────────────────────────────────────────────

/// Every condition's catalog row, by name.
pub static CATALOG: &[&Spec] = &[
    BuildFeatureNotEnabled::SPEC,
    ColumnNotFound::SPEC,
    EngineUnavailable::SPEC,
    FieldTypeConflict::SPEC,
    InternalErrorCommit::SPEC,
    InternalErrorIcebergServer::SPEC,
    InternalErrorLake::SPEC,
    InvalidEngineType::SPEC,
    LakeCorrupted::SPEC,
    MissingStatement::SPEC,
    ParquetReadFailed::SPEC,
    TableAlreadyExists::SPEC,
    TableNotFound::SPEC,
];

/// Obsolete names and the names that replaced them (the registry's `obsoleto` entries). A name is never
/// reused: an error decoded under an old name comes back under the new one.
pub static ALIASES: &[(&str, &str)] = &[(
    "INTERNAL_ERROR_LAKE.REF_PARENT_CYCLE",
    "LAKE_CORRUPTED.REF_PARENT_CYCLE",
)];

/// Any condition of the catalog.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Error {
    /// [`BuildFeatureNotEnabled`]
    BuildFeatureNotEnabled(Box<BuildFeatureNotEnabled>),
    /// [`ColumnNotFound`]
    ColumnNotFound(Box<ColumnNotFound>),
    /// [`EngineUnavailable`]
    EngineUnavailable(Box<EngineUnavailable>),
    /// [`FieldTypeConflict`]
    FieldTypeConflict(Box<FieldTypeConflict>),
    /// [`InternalErrorCommit`]
    InternalErrorCommit(Box<InternalErrorCommit>),
    /// [`InternalErrorIcebergServer`]
    InternalErrorIcebergServer(Box<InternalErrorIcebergServer>),
    /// [`InternalErrorLake`]
    InternalErrorLake(Box<InternalErrorLake>),
    /// [`InvalidEngineType`]
    InvalidEngineType(Box<InvalidEngineType>),
    /// [`LakeCorrupted`]
    LakeCorrupted(Box<LakeCorrupted>),
    /// [`MissingStatement`]
    MissingStatement(Box<MissingStatement>),
    /// [`ParquetReadFailed`]
    ParquetReadFailed(Box<ParquetReadFailed>),
    /// [`TableAlreadyExists`]
    TableAlreadyExists(Box<TableAlreadyExists>),
    /// [`TableNotFound`]
    TableNotFound(Box<TableNotFound>),
}

impl Error {
    /// The condition inside.
    #[must_use]
    pub fn condition(&self) -> &dyn Condition {
        match self {
            Self::BuildFeatureNotEnabled(e) => &**e,
            Self::ColumnNotFound(e) => &**e,
            Self::EngineUnavailable(e) => &**e,
            Self::FieldTypeConflict(e) => &**e,
            Self::InternalErrorCommit(e) => &**e,
            Self::InternalErrorIcebergServer(e) => &**e,
            Self::InternalErrorLake(e) => &**e,
            Self::InvalidEngineType(e) => &**e,
            Self::LakeCorrupted(e) => &**e,
            Self::MissingStatement(e) => &**e,
            Self::ParquetReadFailed(e) => &**e,
            Self::TableAlreadyExists(e) => &**e,
            Self::TableNotFound(e) => &**e,
        }
    }

    /// Rebuilds a condition from its wire form; an obsolete name is read as the name that replaced it.
    ///
    /// # Errors
    /// [`DecodeError`] when the name, a subcondition, a parameter or a value is not the catalog's.
    pub fn decode(raw: &Raw) -> Result<Self, DecodeError> {
        let name = ALIASES
            .iter()
            .find(|(old, _)| *old == raw.name)
            .map_or(raw.name.as_str(), |(_, new)| new);
        let (condition, sub) = match name.split_once('.') {
            Some((c, s)) => (c, Some(s)),
            None => (name, None),
        };
        Ok(match condition {
            "BUILD_FEATURE_NOT_ENABLED" => BuildFeatureNotEnabled::decode(sub, &raw.params)?.into(),
            "COLUMN_NOT_FOUND" => ColumnNotFound::decode(sub, &raw.params)?.into(),
            "ENGINE_UNAVAILABLE" => EngineUnavailable::decode(sub, &raw.params)?.into(),
            "FIELD_TYPE_CONFLICT" => FieldTypeConflict::decode(sub, &raw.params)?.into(),
            "INTERNAL_ERROR_COMMIT" => InternalErrorCommit::decode(sub, &raw.params)?.into(),
            "INTERNAL_ERROR_ICEBERG_SERVER" => InternalErrorIcebergServer::decode(sub, &raw.params)?.into(),
            "INTERNAL_ERROR_LAKE" => InternalErrorLake::decode(sub, &raw.params)?.into(),
            "INVALID_ENGINE_TYPE" => InvalidEngineType::decode(sub, &raw.params)?.into(),
            "LAKE_CORRUPTED" => LakeCorrupted::decode(sub, &raw.params)?.into(),
            "MISSING_STATEMENT" => MissingStatement::decode(sub, &raw.params)?.into(),
            "PARQUET_READ_FAILED" => ParquetReadFailed::decode(sub, &raw.params)?.into(),
            "TABLE_ALREADY_EXISTS" => TableAlreadyExists::decode(sub, &raw.params)?.into(),
            "TABLE_NOT_FOUND" => TableNotFound::decode(sub, &raw.params)?.into(),
            _ => return Err(DecodeError::UnknownCondition(raw.name.clone())),
        })
    }
}

impl Condition for Error {
    fn spec(&self) -> &'static Spec {
        self.condition().spec()
    }
    fn sub(&self) -> Option<&'static SubSpec> {
        self.condition().sub()
    }
    fn values(&self) -> Vec<Option<String>> {
        self.condition().values()
    }
    fn caused_by(&self) -> Option<&Cause> {
        self.condition().caused_by()
    }
    fn site(&self) -> Site {
        self.condition().site()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message())
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.caused_by()?.error().map(|e| e as &(dyn StdError + 'static))
    }
}
