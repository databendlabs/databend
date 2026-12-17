// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![allow(non_snake_case)]

use crate::ErrorCode;
use crate::exception_backtrace::capture;

const DEFAULT_SQL_STATE: &str = "XX000";

macro_rules! build_exceptions {
    (@sql_state) => { DEFAULT_SQL_STATE };
    (@sql_state $sql_state:literal) => { $sql_state };

    ($($(#[$meta:meta])* $body:ident($code:literal $(, $sql_state:literal)?)),*$(,)*) => {
        impl<C> ErrorCode<C> {
            /// SQLSTATE for this error code.
            /// Defaults to `XX000` (internal error) when unspecified or unknown.
            pub fn sql_state(&self) -> &'static str {
                #[deny(unreachable_patterns)]
                match self.code() {
                    $($code => build_exceptions!(@sql_state $($sql_state)?),)*
                    _ => DEFAULT_SQL_STATE,
                }
            }
        }

        #[cfg(test)]
        const ERROR_STATES: &[(u16, &str)] = &[$(($code, build_exceptions!(@sql_state $($sql_state)?))),*];

        impl ErrorCode {
            $(

                paste::item! {
                    $(
                        #[$meta]
                    )*
                    pub const [< $body:snake:upper >]: u16 = $code;
                }
                $(
                    #[$meta]
                )*
                pub fn $body(display_text: impl Into<String>) -> ErrorCode {
                    let bt = capture();
                    ErrorCode::create(
                        $code,
                        stringify!($body),
                        display_text.into(),
                        String::new(),
                        None,
                        bt,
                    )
                }
            )*
        }
    }
}

build_exceptions! {
    // Omit SQLSTATE to use XX000 (internal error). Otherwise prefer the closest
    // class unless callers need a more specific condition.
    //
    // SQLSTATE names (https://www.postgresql.org/docs/current/errcodes-appendix.html):
    // 00000  Successful completion
    // 08000  Connection exception
    // 08007  Transaction resolution unknown
    // 21000  Cardinality violation
    // 22000  Data exception
    // 22003  Numeric value out of range
    // 22007  Invalid datetime format
    // 23000  Integrity constraint violation
    // 25000  Invalid transaction state
    // 28000  Invalid authorization specification
    // 3D000  Invalid catalog name
    // 40000  Transaction rollback
    // 42000  Syntax error or access rule violation
    // 42501  Insufficient privilege
    // 42601  Syntax error
    // 42703  Undefined column
    // 42704  Undefined object
    // 42883  Undefined function
    // 42P01  Undefined table
    // 42P07  Duplicate table
    // 53000  Insufficient resources
    // 53200  Out of memory
    // 54000  Program limit exceeded
    // 55000  Object not in prerequisite state
    // 57000  Operator intervention
    // 57P01  Admin shutdown
    // 58000  System error
    // HV000  Foreign data wrapper error
    // XX000  Internal error
    //
    // Use 42000 for unsupported operations: HikariCP evicts connections on 0A000.
    // A query-stop code alone does not establish whether a write committed.
    // Use 57000 (operator intervention) for ambiguous stops, not 57014 (query canceled).

    // Core System Errors [0-1000]
    /// Success code
    Ok(0, "00000"),
    /// Internal system error
    Internal(1001),
    /// Feature not implemented
    Unimplemented(1002, "42000"),

    // Database and Table Access Errors [1003-1004, 1020, 1025-1026, 1058, 1119-1120, 2318-2320]
    /// Database not found
    UnknownDatabase(1003, "3D000"),
    /// Database ID not found
    UnknownDatabaseId(1004, "3D000"),
    /// Table ID not found
    UnknownTableId(1020, "42P01"),
    /// Table not found
    UnknownTable(1025, "42P01"),
    /// View not found
    UnknownView(1026, "42P01"),
    /// Column not found
    UnknownColumn(1058, "42703"),
    /// Unknown catalog
    UnknownCatalog(1119, "42704"),
    /// Unknown catalog type
    UnknownCatalogType(1120, "42000"),
    /// Catalog not supported
    CatalogNotSupported(2318, "42000"),
    /// Catalog already exists
    CatalogAlreadyExists(2319, "42000"),
    /// Catalog not found
    CatalogNotFound(2320, "42704"),

    // Syntax and Semantic Errors [1005-1010, 1027-1029, 1065]
    /// Syntax error in query
    SyntaxException(1005, "42601"),
    /// Invalid arguments
    BadArguments(1006, "22000"),
    /// Illegal data type
    IllegalDataType(1007, "22000"),
    /// Unknown function
    UnknownFunction(1008, "42883"),
    /// Bad data value type
    BadDataValueType(1010, "22000"),
    /// Unknown aggregate function
    UnknownAggregateFunction(1027, "42883"),
    /// Number of arguments doesn't match
    NumberArgumentsNotMatch(1028, "42000"),
    /// Invalid view dependency
    ViewDependencyError(1029, "42000"),
    /// Semantic error
    SemanticError(1065, "42000"),

    // Data Structure Errors [1016-1018, 1030, 1114]
    /// Empty data
    EmptyData(1016, "22000"),
    /// Data structure mismatch
    DataStructMissMatch(1017, "22000"),
    /// Bad data array length
    BadDataArrayLength(1018, "22000"),
    /// Empty data from server
    EmptyDataFromServer(1030),
    /// Column data type mismatch
    UnmatchColumnDataType(1114, "22000"),

    // Network and Communication Errors [1036-1038]
    /// Bad address format
    BadAddressFormat(1036, "22000"),
    /// DNS parse error
    DnsParseError(1037, "58000"),
    /// Cannot connect to node
    CannotConnectNode(1038, "58000"),

    // Session and Query Errors [1041-1044, 1053, 1127, 1136]
    /// Too many connections for user
    TooManyUserConnections(1041, "53000"),
    /// The session was terminated, for example by SQL `KILL CONNECTION`.
    /// MySQL reports `1152/08S01`.
    AbortedSession(1042, "08000"),
    /// Legacy fallback when propagating an interruption without its original cause.
    /// Prefer the specific cause when it is available.
    AbortedQuery(1043, "57000"),
    /// Query was closed
    ClosedQuery(1044, "55000"),
    /// The target of KILL was not found; the caller's session is unaffected.
    UnknownSession(1053, "42704"),
    /// Query not found
    UnknownQuery(1127, "55000"),
    /// The result of an earlier HTTP query submission could not be recovered.
    /// Not 40003 (statement completion unknown): class 40 invites a retry.
    QuerySubmissionOutcomeUnknown(1136, "08007"),

    // External Query Stops [1150-1169]
    // is_abort() uses this range and also recognizes the legacy 1042 and 1043.
    // Stop codes identify who stopped the query or which deadline expired. Do not
    // allocate execution, transport, or commit-outcome errors here.
    /// Stopped by SQL `KILL QUERY`, including while queued. The session stays open.
    /// MySQL reports `1317/70100`.
    QueryKilled(1150, "57000"),
    /// Canceled by a client through the HTTP `/v1/query/{id}/kill` API.
    /// The endpoint acknowledges cancellation; this code is the query error.
    QueryCanceledByClient(1151, "57000"),
    /// The execution pipeline exceeded `max_execute_time_in_seconds`.
    /// MySQL uses `1105/HY000` because opensrv-mysql does not expose errno `3024`.
    QueryTimeout(1152, "57000"),
    /// The HTTP query's result expired under `http_handler_result_timeout_secs`.
    /// This deadline is based on result access, not pipeline execution time.
    QueryResultTimeout(1153, "57000"),
    /// The server chose this query to stop under memory contention.
    /// A query exceeding its own memory limit reports `MemoryExceedsLimit` instead.
    QueryKilledForMemory(1154, "53200"),
    /// The server stopped the query during shutdown. MySQL reports `1053/08S01`.
    ServerShutdown(1155, "57P01"),

    // Internal System Errors [1000-1100, 1104, 1122-1123]
    /// Failed to initialize Prometheus
    InitPrometheusFailure(1047),
    /// Numeric overflow
    Overflow(1049, "22003"),
    /// Panic was caught during unwind
    UnwindError(1104),
    /// Operation timed out
    Timeout(1122, "57000"),
    /// Data is outdated
    Outdated(1123, "55000"),
    /// Unknown exception
    UnknownException(1067),
    /// Tokio runtime error
    TokioError(1068),

    // Permission and Security Errors [1052, 1061-1063, 1066, 2506]
    /// TLS configuration failure
    TLSConfigurationFailure(1052, "58000"),
    /// Illegal grant
    IllegalGrant(1061, "42501"),
    /// Management mode permission denied
    ManagementModePermissionDenied(1062, "42501"),
    /// Permission denied
    PermissionDenied(1063, "42501"),
    /// Need to change password
    NeedChangePasswordDenied(1066, "28000"),
    /// Stage permission denied
    StagePermissionDenied(2506, "42501"),

    // Data Format and Parsing Errors [1046, 1057, 1060, 1064, 1072, 1074-1081, 1090, 1201-1202, 2507-2509, 2513]
    /// Bad bytes
    BadBytes(1046, "22000"),
    /// SHA1 check failed
    SHA1CheckFailed(1057, "22000"),
    /// String parsing error
    StrParseError(1060, "22000"),
    /// Unmarshalling error
    UnmarshalError(1064, "22000"),
    /// HTTP resource not found
    HttpNotFound(1072, "55000"),
    /// Unknown format
    UnknownFormat(1074, "22000"),
    /// Unknown compression type
    UnknownCompressionType(1075, "22000"),
    /// Invalid compression data
    InvalidCompressionData(1076, "22000"),
    /// Invalid timezone
    InvalidTimezone(1078, "22000"),
    /// Invalid date
    InvalidDate(1079, "22007"),
    /// Invalid timestamp
    InvalidTimestamp(1080, "22007"),
    /// Invalid cluster keys
    InvalidClusterKeys(1081, "42000"),
    /// Geometry error
    GeometryError(1090, "22000"),
    /// Parquet file is invalid
    ParquetFileInvalid(1201, "22000"),
    /// Invalid UTF-8 string
    InvalidUtf8String(1202, "22000"),
    /// Unknown file format
    UnknownFileFormat(2507, "42704"),
    /// Illegal file format
    IllegalFileFormat(2508, "22000"),
    /// File format already exists
    FileFormatAlreadyExists(2509, "42000"),
    // TODO(#21296): Review the generic Jiff error conversion and classify invalid input
    // at the call site instead of assigning a data SQLSTATE to every Jiff error.
    /// Jiff error
    JiffError(2513, "XX000"),

    // Cluster and Resource Management Errors [1035, 1045, 1082, 1101, 2401-2411]
    /// Cluster node not found
    NotFoundClusterNode(1035, "58000"),
    /// Cannot listen on port
    CannotListenerPort(1045, "58000"),
    /// Unknown fragment exchange
    UnknownFragmentExchange(1082),
    /// Tenant is empty
    TenantIsEmpty(1101),
    /// Cluster unknown node
    ClusterUnknownNode(2401, "58000"),
    /// Cluster node already exists
    ClusterNodeAlreadyExists(2402),
    /// Invalid warehouse
    InvalidWarehouse(2403, "55000"),
    /// No resources available
    NoResourcesAvailable(2404, "53000"),
    /// Warehouse already exists
    WarehouseAlreadyExists(2405, "42000"),
    /// Unknown warehouse
    UnknownWarehouse(2406, "42704"),
    /// Warehouse operate conflict
    WarehouseOperateConflict(2407, "55000"),
    /// Empty nodes for warehouse
    EmptyNodesForWarehouse(2408, "55000"),
    /// Warehouse cluster already exists
    WarehouseClusterAlreadyExists(2409, "42000"),
    /// Warehouse cluster not exists
    WarehouseClusterNotExists(2410, "42704"),
    /// Memory usage exceeds configured limit
    MemoryExceedsLimit(2411, "53200"),

    // Table Structure and Operation Errors [1102-1103, 1106-1111, 1113-1118, 1121-1122, 1130-1135]
    /// Index out of bounds
    IndexOutOfBounds(1102, "22000"),
    /// Layout error
    LayoutError(1103),
    /// Table info error
    TableInfoError(1106),
    /// Read table data error
    ReadTableDataError(1107, "58000"),
    /// Add column exists error
    AddColumnExistError(1108, "42000"),
    /// Drop column empty error
    DropColumnEmptyError(1109, "42000"),
    /// Table with internal column name
    TableWithInternalColumnName(1110, "42000"),
    /// License denied
    LicenceDenied(1112, "42501"),
    /// Unknown datamask
    UnknownDatamask(1113, "42704"),
    /// Virtual column error
    VirtualColumnError(1115, "42000"),
    /// Virtual column already exists
    VirtualColumnAlreadyExists(1116, "42000"),
    /// Column referenced by computed column
    ColumnReferencedByComputedColumn(1117, "42000"),
    /// Unclustered table
    UnclusteredTable(1118, "55000"),
    /// Unmatch mask policy return type
    UnmatchMaskPolicyReturnType(1121, "22000"),
    /// Empty share endpoint config
    EmptyShareEndpointConfig(1130),
    /// Unknown row policy
    UnknownRowAccessPolicy(1131, "42704"),
    /// Alter Table error
    AlterTableError(1132, "42000"),
    /// Constraint error
    ConstraintError(1133, "23000"),
    /// Unknown row policy
    UnknownMaskPolicy(1134, "42704"),
    /// Multiple source rows matched the same target row in a mutation
    MultipleSourceRowsMatched(1135, "21000"),

    // Sequence Errors [1124-1126, 3101-3102]
    /// Out of sequence range
    OutofSequenceRange(1124, "22003"),
    /// Wrong sequence count
    WrongSequenceCount(1125, "42000"),
    /// Unknown sequence
    UnknownSequence(1126, "42704"),
    // TODO(#21296): Split sequence lookup, range, and storage errors before reclassifying.
    /// Sequence error
    SequenceError(3101, "XX000"),
    /// AutoIncrement error
    AutoIncrementError(3102, "22003"),

    // Virtual Column Errors [1128-1129]
    /// Virtual column ID out of bound
    VirtualColumnIdOutBound(1129, "55000"),
    /// Too many virtual columns
    VirtualColumnTooMany(1128, "54000"),

    // Table Engine Errors [1301-1303, 2701-2703]
    /// Table option is invalid
    TableOptionInvalid(1301, "42000"),
    /// Table engine not supported
    TableEngineNotSupported(1302, "42000"),
    /// Table schema mismatch
    TableSchemaMismatch(1303, "42000"),
    /// Unknown database engine
    UnknownDatabaseEngine(2701, "42000"),
    /// Unknown table engine
    UnknownTableEngine(2702, "42000"),
    /// Unsupported engine params
    UnsupportedEngineParams(2703, "42000"),

    // Table reference Errors [2745-2748]
    /// Unknown reference
    UnknownReference(2745, "42704"),
    /// Reference already exists
    ReferenceAlreadyExists(2746, "42000"),
    /// Illegal reference
    IllegalReference(2747, "42000"),
    /// Reference expired
    ReferenceExpired(2748, "55000"),

    // License Errors [1401-1404]
    /// License key parse error
    LicenseKeyParseError(1401),
    // TODO(#21296): Separate invalid license metadata from missing feature entitlement.
    /// License key is invalid
    LicenseKeyInvalid(1402, "XX000"),
    /// Enterprise feature not enabled
    EnterpriseFeatureNotEnable(1403, "42000"),
    /// License key expired
    LicenseKeyExpired(1404, "42000"),

    // Index Errors [1503, 1601-1603, 2720-2726]
    /// Column referenced by index
    ColumnReferencedByIndex(1111, "42000"),
    /// Invalid row ID index
    InvalidRowIdIndex(1503, "42000"),
    /// Unsupported index
    UnsupportedIndex(1601, "42000"),
    /// Refresh index error
    RefreshIndexError(1602),
    /// Index option invalid
    IndexOptionInvalid(1603, "42000"),
    /// Create index with drop time
    CreateIndexWithDropTime(2720, "42000"),
    /// Index already exists
    IndexAlreadyExists(2721, "42000"),
    /// Unknown index
    UnknownIndex(2722, "42704"),
    /// Drop index with drop time
    DropIndexWithDropTime(2723, "42000"),
    /// Get index with drop time
    GetIndexWithDropTime(2724, "42000"),
    /// Duplicated index column ID
    DuplicatedIndexColumnId(2725, "42000"),
    /// Index column ID not found
    IndexColumnIdNotFound(2726, "42704"),

    // Tag Errors [2750-2754]
    /// Tag already exists
    TagAlreadyExists(2750, "42000"),
    /// Unknown tag
    UnknownTag(2751, "42704"),
    /// Invalid value for tag
    NotAllowedTagValue(2752, "42000"),
    /// Tag still has references
    TagHasReferences(2753, "55000"),
    /// Tag has unrecognized references
    TagHasUnrecognizedReferences(2754, "55000"),

    // Cloud and Integration Errors [1701-1704]
    /// Cloud control connect error
    CloudControlConnectError(1701, "58000"),
    /// Cloud control not enabled
    CloudControlNotEnabled(1702, "42000"),
    /// Illegal cloud control message format
    IllegalCloudControlMessageFormat(1703, "58000"),
    /// Cloud control rejected a notification request
    CloudControlNotificationRejected(1704, "58000"),

    // UDF and Extension Errors [1810, 2601-2607]
    // TODO(#21296): Split user UDF/UDAF execution errors from runtime and worker failures.
    /// UDF runtime error
    UDFRuntimeError(1810, "XX000"),
    /// Illegal UDF format
    IllegalUDFFormat(2601, "42000"),
    /// Unknown UDF
    UnknownUDF(2602, "42883"),
    /// Udf already exists
    UdfAlreadyExists(2603, "42000"),
    /// UDF server connect error
    UDFServerConnectError(2604, "58000"),
    /// UDF schema mismatch
    UDFSchemaMismatch(2605, "42000"),
    /// Unsupported data type
    UnsupportedDataType(2606, "42000"),
    /// UDF data error
    UDFDataError(2607, "22000"),

    // Task Errors [2611-2614]
    /// Unknown Task
    UnknownTask(2611, "42704"),
    /// Task already exists
    TaskAlreadyExists(2612, "42000"),
    /// Task timezone invalid
    TaskTimezoneInvalid(2613, "42000"),
    /// Task cron invalid
    TaskCronInvalid(2614, "42000"),
    /// Task schedule and after conflict
    TaskScheduleAndAfterConflict(2615, "42000"),
    /// Task when condition not met
    TaskWhenConditionNotMet(2616, "42000"),

    // Search and External Service Errors [1901-1903, 1910]
    /// Tantivy error
    TantivyError(1901, "58000"),
    /// Tantivy open read error
    TantivyOpenReadError(1902, "58000"),
    /// Tantivy query parser error
    TantivyQueryParserError(1903, "42000"),
    /// Reqwest error
    ReqwestError(1910, "58000"),

    // Meta Service Core Errors [2001-2005, 2012-2016]
    /// Meta service error
    MetaServiceError(2001, "58000"),
    /// Invalid configuration
    InvalidConfig(2002, "58000"),
    /// Meta storage error
    MetaStorageError(2003, "58000"),
    /// Invalid argument
    InvalidArgument(2004, "22000"),
    /// Invalid reply
    InvalidReply(2005, "58000"),
    /// Table not writable
    TableNotWritable(2012, "55000"),
    /// Table historical data not found
    TableHistoricalDataNotFound(2013, "55000"),
    /// Duplicated upsert files
    DuplicatedUpsertFiles(2014, "22000"),
    /// Table already locked
    TableAlreadyLocked(2015, "55000"),
    /// Lease expired
    LeaseExpired(2016, "55000"),

    // User and Role Management Errors [2201-2218]
    /// Unknown user
    UnknownUser(2201, "42704"),
    /// User already exists
    UserAlreadyExists(2202, "42000"),
    /// Illegal user info format
    IllegalUserInfoFormat(2203, "22000"),
    /// Unknown role
    UnknownRole(2204, "42704"),
    /// Invalid role
    InvalidRole(2206, "42000"),
    /// Unknown network policy
    UnknownNetworkPolicy(2207, "42704"),
    /// Network policy already exists
    NetworkPolicyAlreadyExists(2208, "42000"),
    /// Illegal network policy
    IllegalNetworkPolicy(2209, "22000"),
    /// Network policy is used by user
    NetworkPolicyIsUsedByUser(2210, "55000"),
    /// Unknown password policy
    UnknownPasswordPolicy(2211, "42704"),
    /// Password policy already exists
    PasswordPolicyAlreadyExists(2212, "42000"),
    /// Illegal password policy
    IllegalPasswordPolicy(2213, "22000"),
    /// Password policy is used by user
    PasswordPolicyIsUsedByUser(2214, "55000"),
    // TODO(#21296): Split password-policy rejections during CREATE/ALTER USER
    // from login lockouts before assigning them different SQLSTATE classes.
    /// Invalid password
    InvalidPassword(2215, "28000"),
    /// Role already exists
    RoleAlreadyExists(2216, "42000"),
    /// Illegal role
    IllegalRole(2217, "42000"),
    /// Illegal user
    IllegalUser(2218, "42000"),

    // Database and Catalog Management Errors [2301-2317, 2321, 2323-2330]
    /// Database already exists
    DatabaseAlreadyExists(2301, "42000"),
    /// Table already exists
    TableAlreadyExists(2302, "42P07"),
    /// Database version mismatch
    DatabaseVersionMismatched(2303, "40000"),
    /// View already exists
    ViewAlreadyExists(2306, "42P07"),
    /// Create table with drop time
    CreateTableWithDropTime(2307, "42000"),
    /// Undrop table already exists
    UndropTableAlreadyExists(2308, "55000"),
    /// Undrop table has no history
    UndropTableHasNoHistory(2309, "55000"),
    /// Create database with drop time
    CreateDatabaseWithDropTime(2310, "42000"),
    /// Undrop database has no history
    UndropDbHasNoHistory(2312, "55000"),
    /// Undrop table with no drop time
    UndropTableWithNoDropTime(2313, "42000"),
    /// Drop table with drop time
    DropTableWithDropTime(2314, "42000"),
    /// Drop database with drop time
    DropDbWithDropTime(2315, "42000"),
    /// Undrop database with no drop time
    UndropDbWithNoDropTime(2316, "42000"),
    /// Metadata transaction retry limit reached
    TxnRetryMaxTimes(2317, "40000"),
    /// Datamask already exists
    DatamaskAlreadyExists(2321, "42000"),
    /// Create as drop table without drop time
    CreateAsDropTableWithoutDropTime(2323, "42000"),
    /// Row Policy already exists
    RowAccessPolicyAlreadyExists(2324, "42000"),
    /// General failures met while garbage collecting database meta
    GeneralDbGcFailure(2325, "58000"),
    /// Undrop table blocked by vacuum retention guard
    UndropTableRetentionGuard(2326, "55000"),
    /// Table snapshot expired
    TableSnapshotExpired(2327, "55000"),
    /// Invalid materialized view metadata or state
    InvalidMaterializedView(2328, "55000"),
    /// Materialized view already exists
    MaterializedViewAlreadyExists(2329, "42P07"),
    /// Invalid table clone request or lineage state
    InvalidTableClone(2330, "42000"),

    // Stage and Connection Errors [2501-2505, 2510-2512]
    /// Unknown stage
    UnknownStage(2501, "42704"),
    /// Stage already exists
    StageAlreadyExists(2502, "42000"),
    /// Illegal user stage format
    IllegalUserStageFormat(2503, "22000"),
    /// Stage file already exists
    StageFileAlreadyExists(2504, "42000"),
    /// Illegal stage file format
    IllegalStageFileFormat(2505, "22000"),
    /// Unknown connection
    UnknownConnection(2510, "42704"),
    /// Illegal connection
    IllegalConnection(2511, "42000"),
    /// Connection already exists
    ConnectionAlreadyExists(2512, "42000"),

    // Stream and Dynamic Table Errors [2730-2733, 2735, 2740]
    /// Unknown stream
    UnknownStream(2730, "42704"),
    /// Unknown stream ID
    UnknownStreamId(2731, "42704"),
    /// Stream already exists
    StreamAlreadyExists(2732, "42000"),
    /// Illegal stream
    IllegalStream(2733, "22000"),
    /// With option invalid
    WithOptionInvalid(2735, "42000"),
    /// Illegal dynamic table
    IllegalDynamicTable(2740, "42000"),

    // Variable and Configuration Errors [2801-2803]
    /// Unknown variable
    UnknownVariable(2801, "42704"),
    /// Only support ASCII chars
    OnlySupportAsciiChars(2802, "22000"),
    /// Wrong value for variable
    WrongValueForVariable(2803, "22000"),

    // Tenant and Quota Errors [2901-2903]
    /// Illegal tenant quota format
    IllegalTenantQuotaFormat(2901, "22000"),
    /// Tenant quota unknown
    TenantQuotaUnknown(2902, "42704"),
    /// Tenant quota exceeded
    TenantQuotaExceeded(2903, "53000"),

    // Script and Procedure Errors [3128-3132]
    /// Script semantic error
    ScriptSemanticError(3128, "42000"),
    // TODO(#21296): Split script THROW and step-limit errors from executor invariant failures.
    /// Script execution error
    ScriptExecutionError(3129, "XX000"),
    /// Unknown procedure
    UnknownProcedure(3130, "42883"),
    /// Procedure already exists
    ProcedureAlreadyExists(3131, "42000"),
    /// Illegal procedure format
    IllegalProcedureFormat(3132, "42000"),

    // Storage and I/O Errors [2719, 3001-3002, 3901-3905, 4000]
    /// Share storage error
    ShareStorageError(2719, "58000"),
    /// Storage not found
    StorageNotFound(3001, "58000"),
    /// Storage permission denied
    StoragePermissionDenied(3002, "42501"),
    /// Storage unavailable
    StorageUnavailable(3901, "58000"),
    /// Storage unsupported
    StorageUnsupported(3902, "42000"),
    /// Storage insecure
    StorageInsecure(3903, "58000"),
    /// Deprecated index format
    DeprecatedIndexFormat(3904, "42000"),
    /// Invalid operation
    InvalidOperation(3905, "55000"),
    /// Storage other error
    StorageOther(4000, "58000"),

    // Dictionary Errors [3113-3115]
    /// Dictionary already exists
    DictionaryAlreadyExists(3113, "42000"),
    /// Unknown dictionary
    UnknownDictionary(3114, "42704"),
    /// Dictionary source error
    DictionarySourceError(3115, "HV000"),

    // Workload Management Errors [3140-3143]
    /// Invalid workload
    InvalidWorkload(3140, "42000"),
    /// Already exists workload
    AlreadyExistsWorkload(3141, "42000"),
    /// Unknown workload
    UnknownWorkload(3142, "42704"),
    /// Workload operate conflict
    WorkloadOperateConflict(3143, "55000"),
    UnknownWorkloadQuotas(3144, "42704"),

    // Table Maintenance Errors [4012]
    /// No need to compact
    NoNeedToCompact(4012, "55000"),

    // Table Write and Commit Errors [4022-4049]
    // Numeric codes are version-dependent: 4022 used to mean SnapshotTimestampConflict.
    // Do not reuse the retired codes 2009, 2011, 2322, 2734, and 4001, or the
    // legacy codes 4004 (InvalidSessionState), 4011
    // (NoNeedToRecluster), 4013 (UnsupportedClusterType), and 4021 (RefreshTableInfoFailure).

    // Metadata publication errors [4022-4023]; 4023 is unassigned.
    /// Meta rejected publication of a new table because its table ID history did not match.
    /// Previously 2322.
    CommitTableMetaError(4022, "58000"),

    // Write conflicts and exhausted conflict retries [4024-4028]
    /// Optimistic concurrency retries were exhausted. Previously 2011.
    OCCRetryFailure(4024, "40000"),
    /// The table metadata version no longer matches. Previously 2009.
    TableVersionMismatched(4025, "40000"),
    /// The stream metadata version no longer matches. Previously 2734.
    StreamVersionMismatched(4026, "40000"),
    /// The concurrent writes cannot be reconciled. Previously 4001.
    UnresolvableConflict(4027, "40000"),
    /// The snapshot timestamp guard rejected publication. Previously 4022.
    SnapshotTimestampConflict(4028, "40000"),

    // SQL Transaction State Errors [4050-4051]
    // Do not reuse the retired transaction error codes 4002 and 4003.
    /// Current transaction is aborted
    CurrentTransactionIsAborted(4050, "25000"),
    /// The state needed to resume an explicit transaction was not found
    TransactionNotFound(4051, "25000"),

    // Service Status Errors [5002]
    /// Already stopped
    AlreadyStopped(5002, "55000"),

    // Service and Authentication Errors [5100-5104]
    /// Authentication failure
    AuthenticateFailure(5100, "28000"),
    // 5101-5104 were used by the removed HTTP session and refresh tokens.

    // Client Session Errors [5110-5115]
    /// Session Idle too long, only used for worksheet for now
    SessionTimeout(5110, "08000"),
    /// Server side state lost, because the server restarted or the request was
    /// routed to a node other than the one holding the state
    SessionLost(5111, "08000"),
    /// Unexpected session state, maybe bug of client or server
    InvalidSessionState(5112),
    /// The node the session is pinned to (X-DATABEND-STICKY-NODE) is no longer
    /// in the cluster, so its session state (temp tables, transaction) is gone
    /// for sure. Clients should drop the sticky state and reconnect.
    SessionNodeLost(5113, "08000"),
}

#[cfg(test)]
mod tests {
    use super::ERROR_STATES;
    use crate::ErrorCode;

    #[test]
    fn test_reserved_error_codes() {
        // New uses of the reserved range should be reviewed as query-stop reasons.
        let mut assigned_abort_codes: Vec<_> = ERROR_STATES
            .iter()
            .map(|&(code, _)| code)
            .filter(|code| (1150..=1169).contains(code))
            .collect();
        assigned_abort_codes.sort_unstable();
        assert_eq!(assigned_abort_codes, [1150, 1151, 1152, 1153, 1154, 1155]);

        for retired in [2009, 2011, 2322, 2734, 4001] {
            assert!(
                !ERROR_STATES.iter().any(|&(code, _)| code == retired),
                "retired error code {retired}"
            );
        }
    }

    #[test]
    fn test_sqlstates() {
        let class_codes = [
            "00000", "08000", "21000", "22000", "23000", "25000", "28000", "3D000", "40000",
            "42000", "53000", "54000", "55000", "57000", "58000", "HV000", "XX000",
        ];
        // First-version subclasses from #21298. Omit 42P06 (duplicate schema),
        // since DatabaseAlreadyExists uses the class rather than that subclass.
        let subclasses = [
            "08006", "08007", "22003", "22007", "22012", "22P02", "40001", "42501", "42601",
            "42703", "42704", "42710", "42723", "42883", "42P01", "42P07", "53200", "57014",
            "57P01",
        ];
        for &(code, state) in ERROR_STATES {
            assert_eq!(state.len(), 5, "invalid SQLSTATE for {code}: {state}");
            assert!(
                state
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            );
            assert!(
                class_codes.contains(&state) || subclasses.contains(&state),
                "{code}: {state}"
            );
            assert_eq!(state == "00000", code == ErrorCode::OK);
        }
    }

    #[test]
    fn test_default_sqlstate() {
        assert_eq!(ErrorCode::Internal("").sql_state(), "XX000");
    }

    #[test]
    fn test_node_errors_are_system_errors() {
        assert_eq!(ErrorCode::DnsParseError("").sql_state(), "58000");
        assert_eq!(ErrorCode::CannotConnectNode("").sql_state(), "58000");
    }

    #[test]
    fn test_connection_sqlstates() {
        assert_eq!(ErrorCode::UnknownSession("").sql_state(), "42704");

        let mut connection_codes: Vec<_> = ERROR_STATES
            .iter()
            .filter_map(|&(code, state)| state.starts_with("08").then_some(code))
            .collect();
        connection_codes.sort_unstable();
        assert_eq!(connection_codes, [1042, 1136, 5110, 5111, 5113]);
    }

    #[test]
    fn test_abort_classification() {
        for error in [
            ErrorCode::AbortedSession(""),
            ErrorCode::aborting(),
            ErrorCode::QueryKilled(""),
            ErrorCode::QueryCanceledByClient(""),
            ErrorCode::QueryTimeout(""),
            ErrorCode::QueryResultTimeout(""),
            ErrorCode::QueryKilledForMemory(""),
            ErrorCode::ServerShutdown(""),
        ] {
            assert!(error.is_abort(), "{error}");
            assert_eq!(error.is_abort_propagation(), error.code() == 1043);
        }
        for error in [
            ErrorCode::Internal(""),
            ErrorCode::CannotConnectNode(""),
            ErrorCode::MemoryExceedsLimit(""),
        ] {
            assert!(!error.is_abort(), "{error}");
        }
    }

    #[test]
    fn test_write_and_commit_error_codes() {
        assert_eq!(ErrorCode::COMMIT_TABLE_META_ERROR, 4022);
        assert_eq!(ErrorCode::OCCRetryFailure("").code(), 4024);
        assert_eq!(ErrorCode::TABLE_VERSION_MISMATCHED, 4025);
        assert_eq!(ErrorCode::STREAM_VERSION_MISMATCHED, 4026);
        assert_eq!(ErrorCode::UNRESOLVABLE_CONFLICT, 4027);
        assert_eq!(ErrorCode::SNAPSHOT_TIMESTAMP_CONFLICT, 4028);
    }

    #[test]
    fn test_unwind_error_keeps_code_1104() {
        let err = ErrorCode::UnwindError("captured from unwind");

        assert_eq!(err.code(), 1104);
        assert_eq!(err.name(), "UnwindError");
    }

    #[test]
    fn test_memory_exceeds_limit_keeps_code_2411() {
        let err = ErrorCode::MemoryExceedsLimit("memory usage exceeds limit");

        assert_eq!(err.code(), 2411);
        assert_eq!(err.name(), "MemoryExceedsLimit");
    }
}
