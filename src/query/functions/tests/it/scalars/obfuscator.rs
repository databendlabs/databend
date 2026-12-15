// Copyright 2022 Datafuse Labs.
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

use databend_common_expression::FromData;
use databend_common_expression::types::*;
use goldenfile::Mint;

use super::run_ast;

#[test]
fn test_feistel_obfuscate() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("obfuscator.txt").unwrap();

    run_ast(file, "feistel_obfuscate(a,0)", &[(
        "a",
        Int64Type::from_data(vec![1i64, -30, 1024, 10000, i64::MAX, i64::MIN, 0]),
    )]);
    run_ast(file, "feistel_obfuscate(a,0)", &[(
        "a",
        UInt64Type::from_data(vec![1u64, 30, 1024, u64::MAX, u64::MIN]),
    )]);
    run_ast(file, "feistel_obfuscate(a,0)", &[(
        "a",
        Float32Type::from_data(vec![0.0, -0.0, 30.0, f32::MIN, f32::MAX]),
    )]);
    run_ast(file, "feistel_obfuscate(a,0)", &[(
        "a",
        Float64Type::from_data(vec![0.0, -0.0, 30.0, f64::MIN, f64::MAX]),
    )]);
    run_ast(file, "feistel_obfuscate(null,0)", &[]);
}

#[test]
fn test_markov_generate() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("markov.txt").unwrap();

    // A model of the right type without contexts: an empty determinator generates an empty
    // string, and any other fails to find its context.
    let model = "[(1::UInt32, 1::UInt32, 0::UInt32, {1:1}::Map(UInt32, UInt32))]";
    let params = r#"'{"order":5,"sliding_window_size":8}'"#;
    run_ast(
        file,
        format!("markov_generate({model}, {params}, 0, '')"),
        &[],
    );
    run_ast(
        file,
        format!("markov_generate({model}, {params}, 0, d)"),
        &[("d", StringType::from_data(vec!["", ""]))],
    );
    run_ast(
        file,
        format!("markov_generate({model}, {params}, 0, d)"),
        &[("d", StringType::from_data(vec!["", "a"]))],
    );
    run_ast(file, format!("markov_generate({model}, '{{}}', 0, '')"), &[
    ]);
    run_ast(file, format!("markov_generate({model}, p, 0, '')"), &[(
        "p",
        StringType::from_data(vec![
            r#"{"order":5,"sliding_window_size":8}"#,
            r#"{"order":0,"sliding_window_size":8}"#,
        ]),
    )]);
    run_ast(file, "markov_generate([1], '{}', 0, d)", &[(
        "d",
        StringType::from_data(vec!["a", "b"]),
    )]);

    // A model of order 1 over 'a' and 'b': every context, the beginning, 'a' or 'b', may go on
    // with either. Its hashes are the CRC32 of each context code point, sorted.
    let model = "[(2732478330::UInt32, 3::UInt32, 1::UInt32, {97:1, 98:1}::Map(UInt32, UInt32)), \
                 (2959859860::UInt32, 3::UInt32, 1::UInt32, {97:1, 98:1}::Map(UInt32, UInt32)), \
                 (4294967295::UInt32, 3::UInt32, 1::UInt32, {97:1, 98:1}::Map(UInt32, UInt32))]";
    let params = r#"'{"order":1,"sliding_window_size":8}'"#;
    // A seed column is read by row, also when the other arguments are constants.
    run_ast(
        file,
        format!("markov_generate({model}, {params}, s, 'abcdefgh')"),
        &[("s", UInt64Type::from_data(vec![0u64, 1, 2, 3]))],
    );
    run_ast(
        file,
        format!("markov_generate({model}, {params}, s, d)"),
        &[
            ("s", UInt64Type::from_data(vec![0u64, 1, 0, 1])),
            (
                "d",
                StringType::from_data(vec!["abcdefgh", "abcdefgh", "abcdefgh", "abcdefgh"]),
            ),
        ],
    );
}
