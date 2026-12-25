use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_type_check_async_functions() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "nextval_uses_sequence_adapter",
            description: "nextval should validate the sequence through the type-check adapter and build an async function.",
            setup_sqls: &[],
            sql: "nextval(seq)",
        },
        SqlTestCase {
            name: "read_file_uses_stage_adapter",
            description: "Two-argument read_file should resolve the stage through the type-check adapter.",
            setup_sqls: &[],
            sql: "read_file('@stage', 'file.txt')",
        },
        SqlTestCase {
            name: "read_file_rejects_invalid_arity",
            description: "read_file should validate its one-or-two argument shape during async-function lowering.",
            setup_sqls: &[],
            sql: "read_file()",
        },
        SqlTestCase {
            name: "read_file_requires_stage_path",
            description: "A single-argument read_file call should require an @stage path when the location is constant.",
            setup_sqls: &[],
            sql: "read_file('not_stage_path')",
        },
        SqlTestCase {
            name: "async_functions_cannot_be_nested",
            description: "Async functions should remain rejected while resolving another async function argument.",
            setup_sqls: &[],
            sql: "read_file(read_file('@s/file.txt'))",
        },
        SqlTestCase {
            name: "nextval_requires_identifier_argument",
            description: "nextval should reject non-identifier arguments before sequence resolution.",
            setup_sqls: &[],
            sql: "nextval(1)",
        },
        SqlTestCase {
            name: "nextval_rejects_multipart_identifier",
            description: "nextval should accept only a one-part sequence identifier.",
            setup_sqls: &[],
            sql: "nextval(db.seq)",
        },
        SqlTestCase {
            name: "get_presigned_url_bare_stage",
            description: "get_presigned_url should accept bare @stage syntax and resolve stage info.",
            setup_sqls: &[],
            sql: "get_presigned_url(@stage, 'dir/file.xlsx')",
        },
        SqlTestCase {
            name: "get_presigned_url_with_expire",
            description: "get_presigned_url should accept quoted @stage and an expiration duration in seconds.",
            setup_sqls: &[],
            sql: "get_presigned_url('@stage', 'dir/file.xlsx', 600)",
        },
        SqlTestCase {
            name: "get_presigned_url_rejects_invalid_arity",
            description: "get_presigned_url should require two or three arguments.",
            setup_sqls: &[],
            sql: "get_presigned_url('@stage')",
        },
        SqlTestCase {
            name: "get_presigned_url_rejects_non_positive_expire",
            description: "get_presigned_url should reject zero or negative constant expiration.",
            setup_sqls: &[],
            sql: "get_presigned_url(@stage, 'file.xlsx', 0)",
        },
        SqlTestCase {
            name: "get_presigned_url_rejects_stage_subpath",
            description: "get_presigned_url stage argument must be a stage name without a subpath.",
            setup_sqls: &[],
            sql: "get_presigned_url(@stage/sub, 'file.xlsx')",
        },
    ];

    run_type_check_cases("async_functions.txt", &cases).await
}
