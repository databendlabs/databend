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

use std::io::Write;

use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::Value;
use databend_common_expression::type_check;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::Decimal128Type;
use databend_common_expression::types::Decimal256Type;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::StringType;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::*;
use databend_common_functions::BUILTIN_FUNCTIONS;
use goldenfile::Mint;

use super::parser;
use super::run_ast;

#[test]
fn test_string() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("string.txt").unwrap();

    test_upper(file);
    test_lower(file);
    test_bit_length(file);
    test_octet_length(file);
    test_char_length(file);
    test_quote(file);
    test_reverse(file);
    test_ascii(file);
    test_ltrim(file);
    test_rtrim(file);
    test_trim_leading(file);
    test_trim_trailing(file);
    test_trim_both(file);
    test_trim(file);
    test_concat(file);
    test_bin(file);
    test_oct(file);
    test_hex(file);
    test_conv(file);
    test_pad(file);
    test_replace(file);
    test_translate(file);
    test_strcmp(file);
    test_locate(file);
    test_char(file);
    test_soundex(file);
    test_ord(file);
    test_repeat(file);
    test_insert(file);
    test_space(file);
    test_left(file);
    test_right(file);
    test_substr(file);
    test_split(file);
    test_to_uuid(file);
}

fn test_upper(file: &mut impl Write) {
    run_ast(file, "upper('Abc')", &[]);
    run_ast(file, "upper('Dobrý den')", &[]);
    run_ast(file, "upper('ß😀山')", &[]);
    run_ast(file, "upper(NULL)", &[]);
    run_ast(file, "ucase(a)", &[(
        "a",
        StringType::from_data(vec!["Abc", "Dobrý den", "ß😀山"]),
    )]);
}

fn test_lower(file: &mut impl Write) {
    run_ast(file, "lower('Abc')", &[]);
    run_ast(file, "lower('DOBRÝ DEN')", &[]);
    run_ast(file, "lower('İ😀山')", &[]);
    run_ast(file, "lower(NULL)", &[]);
    run_ast(file, "lcase(a)", &[(
        "a",
        StringType::from_data(vec!["Abc", "DOBRÝ DEN", "İ😀山"]),
    )]);
}

fn test_bit_length(file: &mut impl Write) {
    run_ast(file, "bit_length('latin')", &[]);
    run_ast(file, "bit_length('CAFÉ')", &[]);
    run_ast(file, "bit_length('数据库')", &[]);
    run_ast(file, "bit_length('НОЧЬ НА ОКРАИНЕ МОСКВЫ')", &[]);
    run_ast(file, "bit_length('قاعدة البيانات')", &[]);
    run_ast(file, "bit_length(NULL)", &[]);
    run_ast(file, "bit_length(a)", &[(
        "a",
        StringType::from_data(vec!["latin", "кириллица", "кириллица and latin"]),
    )]);
}

fn test_octet_length(file: &mut impl Write) {
    run_ast(file, "octet_length('latin')", &[]);
    run_ast(file, "octet_length('CAFÉ')", &[]);
    run_ast(file, "octet_length('数据库')", &[]);
    run_ast(file, "octet_length('НОЧЬ НА ОКРАИНЕ МОСКВЫ')", &[]);
    run_ast(file, "octet_length('قاعدة البيانات')", &[]);
    run_ast(file, "octet_length(NULL)", &[]);
    run_ast(file, "octet_length(a)", &[(
        "a",
        StringType::from_data(vec!["latin", "кириллица", "кириллица and latin"]),
    )]);
}

fn test_char_length(file: &mut impl Write) {
    run_ast(file, "char_length('latin')", &[]);
    run_ast(file, "char_length('CAFÉ')", &[]);
    run_ast(file, "char_length('数据库')", &[]);
    run_ast(file, "char_length('НОЧЬ НА ОКРАИНЕ МОСКВЫ')", &[]);
    run_ast(file, "char_length('قاعدة البيانات')", &[]);
    run_ast(file, "char_length(NULL)", &[]);
    run_ast(file, "character_length(a)", &[(
        "a",
        StringType::from_data(vec!["latin", "кириллица", "кириллица and latin"]),
    )]);
}

fn test_quote(file: &mut impl Write) {
    run_ast(file, r#"quote('a\0b')"#, &[]);
    run_ast(file, r#"quote('a\'b')"#, &[]);
    run_ast(file, r#"quote('a\"b')"#, &[]);
    run_ast(file, r#"quote('a\bb')"#, &[]);
    run_ast(file, r#"quote('a\nb')"#, &[]);
    run_ast(file, r#"quote('a\rb')"#, &[]);
    run_ast(file, r#"quote('a\tb')"#, &[]);
    run_ast(file, r#"quote('a\\b')"#, &[]);
    run_ast(file, "quote('你好')", &[]);
    run_ast(file, "quote('ß😀山')", &[]);
    run_ast(file, "quote('Dobrý den')", &[]);
    run_ast(file, "quote(Null)", &[]);
    run_ast(file, "quote(a)", &[(
        "a",
        StringType::from_data(vec![r#"a\0b"#, r#"a\'b"#, r#"a\nb"#]),
    )])
}

fn test_reverse(file: &mut impl Write) {
    run_ast(file, "reverse('abc')", &[]);
    run_ast(file, "reverse('a')", &[]);
    run_ast(file, "reverse('')", &[]);
    run_ast(file, "reverse('你好')", &[]);
    run_ast(file, "reverse('ß😀山')", &[]);
    run_ast(file, "reverse('Dobrý den')", &[]);
    run_ast(file, "reverse(Null)", &[]);
    run_ast(file, "reverse(a)", &[(
        "a",
        StringType::from_data(vec!["abc", "a", ""]),
    )])
}

fn test_ascii(file: &mut impl Write) {
    run_ast(file, "ascii('1')", &[]);
    run_ast(file, "ascii('123')", &[]);
    run_ast(file, "ascii('-1')", &[]);
    run_ast(file, "ascii('')", &[]);
    run_ast(file, "ascii('你好')", &[]);
    run_ast(file, "ascii('😀123')", &[]);
    run_ast(file, "ascii(Null)", &[]);
    run_ast(file, "ascii(a)", &[(
        "a",
        StringType::from_data(vec!["1", "123", "-1", "你好"]),
    )]);
    run_ast(file, "ascii(b)", &[("b", StringType::from_data(vec![""]))]);
}

fn test_ltrim(file: &mut impl Write) {
    run_ast(file, "ltrim('   abc   ')", &[]);
    run_ast(file, "ltrim('  ')", &[]);
    run_ast(file, "ltrim('  你  好  ')", &[]);
    run_ast(file, "ltrim('  분산 데이터베이스    ')", &[]);
    run_ast(file, "ltrim('   あなたのことが好きです   ')", &[
    ]);
    run_ast(file, "ltrim(NULL)", &[]);
    run_ast(file, "ltrim(a)", &[(
        "a",
        StringType::from_data(vec!["abc", "   abc", "   abc   ", "abc   "]),
    )]);
    run_ast(file, "ltrim(' aa','')", &[]);
    run_ast(file, "ltrim('\\taa')", &[]);
    run_ast(file, "ltrim('#000000123','0#')", &[]);
}

fn test_rtrim(file: &mut impl Write) {
    run_ast(file, "rtrim('   abc   ')", &[]);
    run_ast(file, "rtrim('  ')", &[]);
    run_ast(file, "rtrim('  你  好  ')", &[]);
    run_ast(file, "rtrim('  분산 데이터베이스    ')", &[]);
    run_ast(file, "rtrim('   あなたのことが好きです   ')", &[
    ]);
    run_ast(file, "rtrim(NULL)", &[]);
    run_ast(file, "rtrim(a)", &[(
        "a",
        StringType::from_data(vec!["abc", "   abc", "   abc   ", "abc   "]),
    )]);
    run_ast(file, "rtrim('aa ','')", &[]);
    run_ast(file, "rtrim('aa\\t')", &[]);
    run_ast(file, "rtrim('$125.00','0.')", &[]);
}

fn test_trim_leading(file: &mut impl Write) {
    run_ast(file, "trim_leading('aaabbaaa', 'a')", &[]);
    run_ast(file, "trim_leading('aaabbaaa', 'aa')", &[]);
    run_ast(file, "trim_leading('aaaaaaaa', 'a')", &[]);
    run_ast(file, "trim_leading('aaabbaaa', 'b')", &[]);
    run_ast(file, "trim_leading(NULL, 'a')", &[]);
    run_ast(file, "trim_leading('aaaaaaaa', NULL)", &[]);
    run_ast(file, "trim_leading('aaaaaaaa', '')", &[]);
    run_ast(file, "trim_leading('분산 데이터베이스', '분산 ')", &[]);
    run_ast(
        file,
        "trim_leading('あなたのことが好きです', 'あなたの')",
        &[],
    );

    let table = [
        (
            "a",
            StringType::from_data(vec!["aabbaa", "bbccbb", "ccddcc", "aabbaa"]),
        ),
        ("b", StringType::from_data(vec!["a", "b", "c", ""])),
    ];

    run_ast(file, "trim_leading(a, 'a')", &table);
    run_ast(file, "trim_leading(a, b)", &table);
    run_ast(file, "trim_leading('aba', b)", &table);
}

fn test_trim_trailing(file: &mut impl Write) {
    run_ast(file, "trim_trailing('aaabbaaa', 'a')", &[]);
    run_ast(file, "trim_trailing('aaabbaaa', 'aa')", &[]);
    run_ast(file, "trim_trailing('aaaaaaaa', 'a')", &[]);
    run_ast(file, "trim_trailing('aaabbaaa', 'b')", &[]);
    run_ast(file, "trim_trailing(NULL, 'a')", &[]);
    run_ast(file, "trim_trailing('aaaaaaaa', NULL)", &[]);
    run_ast(file, "trim_trailing('aaaaaaaa', '')", &[]);
    run_ast(file, "trim_trailing('분산 데이터베이스', '베이스')", &[]);
    run_ast(
        file,
        "trim_trailing('あなたのことが好きです', '好きです')",
        &[],
    );

    let table = [
        (
            "a",
            StringType::from_data(vec!["aabbaa", "bbccbb", "ccddcc", "aabbaa"]),
        ),
        ("b", StringType::from_data(vec!["a", "b", "c", ""])),
    ];

    run_ast(file, "trim_trailing(a, 'b')", &table);
    run_ast(file, "trim_trailing(a, b)", &table);
    run_ast(file, "trim_trailing('aba', b)", &table);
}

fn test_trim_both(file: &mut impl Write) {
    run_ast(file, "trim_both('aaabbaaa', 'a')", &[]);
    run_ast(file, "trim_both('aaabbaaa', 'aa')", &[]);
    run_ast(file, "trim_both('aaaaaaaa', 'a')", &[]);
    run_ast(file, "trim_both('aaabbaaa', 'b')", &[]);
    run_ast(file, "trim_both(NULL, 'a')", &[]);
    run_ast(file, "trim_both('aaaaaaaa', NULL)", &[]);
    run_ast(file, "trim_both('aaaaaaaa', '')", &[]);
    run_ast(file, "trim_both('  你  好  ', ' ')", &[]);
    run_ast(file, "trim_both('  분산 데이터베이스    ', ' ')", &[
    ]);
    run_ast(file, "trim_both('   あなたのことが好きです   ', ' ')", &[]);

    let table = [
        (
            "a",
            StringType::from_data(vec!["aabbaa", "bbccbb", "ccddcc", "aabbaa"]),
        ),
        ("b", StringType::from_data(vec!["a", "b", "c", ""])),
    ];

    run_ast(file, "trim_both(a, 'a')", &table);
    run_ast(file, "trim_both(a, b)", &table);
    run_ast(file, "trim_both('aba', b)", &table);
}

fn test_trim_with_from(file: &mut impl Write, trim_where: &str) {
    assert!(matches!(trim_where, "both" | "leading" | "trailing"));

    run_ast(
        file,
        format!("trim({} 'a' from 'aaabbaaa')", trim_where).as_str(),
        &[],
    );
    run_ast(
        file,
        format!("trim({} 'aa' from 'aaabbaaa')", trim_where).as_str(),
        &[],
    );
    run_ast(
        file,
        format!("trim({} 'a' from 'aaaaaaaa')", trim_where).as_str(),
        &[],
    );
    run_ast(
        file,
        format!("trim({} 'b' from 'aaabbaaa')", trim_where).as_str(),
        &[],
    );
    run_ast(
        file,
        format!("trim({} 'a' from NULL)", trim_where).as_str(),
        &[],
    );
    run_ast(
        file,
        format!("trim({} NULL from 'aaaaaaaa')", trim_where).as_str(),
        &[],
    );

    let table = [
        (
            "a",
            StringType::from_data(vec!["aabbaa", "bbccbb", "ccddcc"]),
        ),
        ("b", StringType::from_data(vec!["a", "b", "c"])),
    ];

    run_ast(
        file,
        format!("trim({} 'a' from a)", trim_where).as_str(),
        &table,
    );
    run_ast(
        file,
        format!("trim({} b from a)", trim_where).as_str(),
        &table,
    );
    run_ast(
        file,
        format!("trim({} a from a)", trim_where).as_str(),
        &table,
    );
    run_ast(
        file,
        format!("trim({} b from 'aba')", trim_where).as_str(),
        &table,
    );
}

fn test_trim(file: &mut impl Write) {
    // TRIM(<expr>)
    run_ast(file, "trim('   abc   ')", &[]);
    run_ast(file, "trim('  ')", &[]);
    run_ast(file, "trim('  你  好  ')", &[]);
    run_ast(file, "trim('  분산 데이터베이스    ')", &[]);
    run_ast(file, "trim('   あなたのことが好きです   ')", &[]);
    run_ast(file, "trim(NULL)", &[]);
    run_ast(file, "trim(a)", &[(
        "a",
        StringType::from_data(vec!["abc", "   abc", "   abc   ", "abc   "]),
    )]);
    run_ast(file, "trim('\\ta\\t')", &[]);
    run_ast(file, "trim('*-*ABC-*-','*-')", &[]);

    // TRIM([[BOTH | LEADING | TRAILING] <expr> FROM] <expr>)
    test_trim_with_from(file, "both");
    test_trim_with_from(file, "leading");
    test_trim_with_from(file, "trailing");
}

fn test_concat(file: &mut impl Write) {
    run_ast(file, "concat('5', 3, 4)", &[]);
    run_ast(file, "concat('5', '3', '4')", &[]);
    run_ast(file, "concat(NULL, '3', '4')", &[]);
    run_ast(
        file,
        "concat('忠犬ハチ公', 'CAFÉ', '数据库', 'قاعدة البيانات', 'НОЧЬ НА ОКРАИНЕ МОСКВЫ')",
        &[],
    );
    run_ast(file, "concat(a, '3', '4', '5')", &[(
        "a",
        StringType::from_data(vec!["abc", "   abc", "   abc   ", "abc   "]),
    )]);

    run_ast(file, "concat(a, '3')", &[(
        "a",
        StringType::from_data_with_validity(vec!["a", "b", "c", "d"], vec![
            true, true, false, true,
        ]),
    )]);

    run_ast(file, "concat_ws('-', '3', null, '4', null, '5')", &[]);
    run_ast(file, "concat_ws(NULL, '3', '4')", &[]);
    run_ast(
        file,
        "concat_ws(',', '忠犬ハチ公', 'CAFÉ', '数据库', 'قاعدة البيانات', 'НОЧЬ НА ОКРАИНЕ МОСКВЫ')",
        &[],
    );
    run_ast(file, "concat_ws(a, '3', '4', '5')", &[(
        "a",
        StringType::from_data(vec![",", "-", ",", "-"]),
    )]);

    run_ast(file, "concat_ws(a, '3')", &[(
        "a",
        StringType::from_data_with_validity(vec!["a", "b", "c", "d"], vec![
            true, true, false, true,
        ]),
    )]);
    run_ast(file, "concat_ws(a, '3', '4')", &[(
        "a",
        StringType::from_data_with_validity(vec!["a", "b", "c", "d"], vec![
            true, true, false, true,
        ]),
    )]);

    run_ast(file, "concat_ws('', a, 2)", &[(
        "a",
        BooleanType::from_data(vec![false; 3]),
    )]);

    let size = DecimalSize::new(10, 0).unwrap();
    run_ast(file, "concat_ws(NULL, a, 2)", &[(
        "a",
        Decimal128Type::from_data_with_size([0, 1, 2], Some(size)),
    )]);

    run_ast(file, "concat(4, a, 2)", &[(
        "a",
        Decimal128Type::from_data_with_size([0, 1, 2], Some(size)),
    )]);
}

fn test_bin(file: &mut impl Write) {
    let columns = &[
        ("a", Int8Type::from_data(vec![-1i8, 2, 3])),
        (
            "a2",
            UInt8Type::from_data_with_validity(vec![1u8, 2, 3], vec![true, true, false]),
        ),
        ("b", Int16Type::from_data(vec![2i16, 4, 6])),
        ("c", UInt32Type::from_data(vec![10u32, 20, 30])),
        ("d", Float64Type::from_data(vec![10f64, -20f64, 30f64])),
        ("e", StringType::from_data(vec!["abc", "def", "databend"])),
    ];
    run_ast(file, "bin(a)", columns);
    run_ast(file, "bin(a2)", columns);
    run_ast(file, "bin(b)", columns);
    run_ast(file, "bin(c)", columns);
    run_ast(file, "bin(d)", columns);
    run_ast(file, "bin(e)", columns);
}

fn test_oct(file: &mut impl Write) {
    let columns = &[
        ("a", Int8Type::from_data(vec![-1i8, 2, 3])),
        (
            "a2",
            UInt8Type::from_data_with_validity(vec![1u8, 2, 3], vec![true, true, false]),
        ),
        ("b", Int16Type::from_data(vec![2i16, 4, 6])),
        ("c", UInt32Type::from_data(vec![10u32, 20, 30])),
        ("d", Float64Type::from_data(vec![10f64, -20f64, 30f64])),
        ("e", StringType::from_data(vec!["abc", "def", "databend"])),
    ];
    run_ast(file, "oct(a)", columns);
    run_ast(file, "oct(a2)", columns);
    run_ast(file, "oct(b)", columns);
    run_ast(file, "oct(c)", columns);
    run_ast(file, "oct(d)", columns);
    run_ast(file, "oct(e)", columns);
}

fn test_hex(file: &mut impl Write) {
    let columns = &[
        ("a", Int8Type::from_data(vec![-1i8, 2, 3])),
        (
            "a2",
            UInt8Type::from_data_with_validity(vec![1u8, 2, 3], vec![true, true, false]),
        ),
        ("b", Int16Type::from_data(vec![2i16, 4, 6])),
        ("c", UInt32Type::from_data(vec![10u32, 20, 30])),
        ("d", Float64Type::from_data(vec![10f64, -20f64, 30f64])),
        ("e", StringType::from_data(vec!["abc", "def", "databend"])),
    ];
    run_ast(file, "hex(a)", columns);
    run_ast(file, "hex(a2)", columns);
    run_ast(file, "hex(b)", columns);
    run_ast(file, "hex(c)", columns);
    run_ast(file, "hex(d)", columns);
    run_ast(file, "hex(e)", columns);
    run_ast(file, "to_hex(c)", columns);
    run_ast(file, "to_hex(e)", columns);
}

fn test_conv(file: &mut impl Write) {
    run_ast(file, "conv('a', 16, 10)", &[]);
    run_ast(file, "conv('6E', 18, 8)", &[]);
    run_ast(file, "conv('zz', 36, 10)", &[]);
    run_ast(file, "conv('11', 2, 36)", &[]);
    run_ast(file, "conv(10, 10, 2)", &[]);
    run_ast(file, "conv(10, 16, 10)", &[]);
    run_ast(file, "conv(15, 10, 16)", &[]);
    run_ast(file, "conv(-128, 10, 8)", &[]);
    run_ast(file, "conv(-17, 10, -18)", &[]);
    run_ast(file, "conv('FFFFFFFFFFFFFFFF', 16, -10)", &[]);
    run_ast(file, "conv('11', -2, 10)", &[]);

    let columns = &[
        ("a", StringType::from_data(vec!["10", "a", "zz"])),
        (
            "b",
            Int64Type::from_data_with_validity(vec![2i64, 16, 36], vec![true, false, true]),
        ),
        ("c", Int64Type::from_data(vec![10i64, 10, 16])),
        ("d", Int64Type::from_data(vec![10i64, 16, -128])),
    ];
    run_ast(file, "conv(a, b, c)", columns);
    run_ast(file, "conv(d, 10, 2)", columns);
}

fn test_pad(file: &mut impl Write) {
    run_ast(file, "lpad('hi', 2, '?')", &[]);
    run_ast(file, "lpad('hi', 4, '?')", &[]);
    run_ast(file, "lpad('hi', 0, '?')", &[]);
    run_ast(file, "lpad('hi', 1, '?')", &[]);
    run_ast(file, "lpad('', 1, '')", &[]);
    run_ast(file, "lpad('hi', 1, '')", &[]);
    run_ast(file, "lpad('', 1, '?')", &[]);
    run_ast(file, "lpad('hi', -1, '?')", &[]);
    run_ast(file, "lpad('hi', 2000000, '?')", &[]);
    let table = [
        ("a", StringType::from_data(vec!["hi", "test", "cc"])),
        ("b", UInt8Type::from_data(vec![0u8, 3, 5])),
        ("c", StringType::from_data(vec!["?", "x", "bb"])),
    ];
    let table_error = [
        ("a", StringType::from_data(vec!["hi"])),
        ("b", UInt8Type::from_data(vec![5])),
        ("c", StringType::from_data(vec![""])),
    ];
    run_ast(file, "lpad(a, b, c)", &table);
    run_ast(file, "lpad(a, b, c)", &table_error);
    run_ast(file, "rpad('hi', 2, '?')", &[]);
    run_ast(file, "rpad('hi', 4, '?')", &[]);
    run_ast(file, "rpad('hi', 0, '?')", &[]);
    run_ast(file, "rpad('hi', 1, '?')", &[]);
    run_ast(file, "rpad('', 1, '')", &[]);
    run_ast(file, "rpad('hi', 1, '')", &[]);
    run_ast(file, "rpad('', 1, '?')", &[]);
    run_ast(file, "rpad('hi', -1, '?')", &[]);
    run_ast(file, "rpad('hi', 2000000, '?')", &[]);
    // A long string is cut in the error, and the rest of the message is kept.
    run_ast(file, "rpad(repeat('a', 300), 301, '')", &[]);
    run_ast(file, "rpad(a, b, c)", &table);
    run_ast(file, "rpad(a, b, c)", &table_error);
}

fn test_replace(file: &mut impl Write) {
    run_ast(file, "replace('hi', '', '?')", &[]);
    run_ast(file, "replace('hi', '', 'hi')", &[]);
    run_ast(file, "replace('hi', 'i', '?')", &[]);
    run_ast(file, "replace('hi', 'x', '?')", &[]);

    let table = [
        ("a", StringType::from_data(vec!["hi", "test", "cc", "q"])),
        ("b", StringType::from_data(vec!["i", "te", "cc", ""])),
        ("c", StringType::from_data(vec!["?", "x", "bb", "q"])),
    ];
    run_ast(file, "replace(a, b, c)", &table);
}

fn test_translate(file: &mut impl Write) {
    run_ast(file, "translate('abcdefabcdef', 'dc', 'zy')", &[]);
    run_ast(file, "translate('abcdefabcdef', '', 'zy')", &[]);
    run_ast(file, "translate('abcdefabcdef', 'dc', '')", &[]);
    run_ast(file, "translate('abcdefabcdef', 'dc', 'dc')", &[]);

    let table = [
        (
            "a",
            StringType::from_data(vec!["abcdef", "abcdef", "abcdef", "abcdef"]),
        ),
        ("b", StringType::from_data(vec!["dc", "", "dc", "dc"])),
        ("c", StringType::from_data(vec!["zy", "zy", "", "dc"])),
    ];
    run_ast(file, "translate(a, b, c)", &table);
}

fn test_strcmp(file: &mut impl Write) {
    run_ast(file, "strcmp('text', 'text2')", &[]);
    run_ast(file, "strcmp('text2', 'text')", &[]);
    run_ast(file, "strcmp('hii', 'hii')", &[]);

    let table = [
        ("a", StringType::from_data(vec!["i", "h", "test", "cc"])),
        ("b", StringType::from_data(vec!["hi", "hi", "test", "ccb"])),
    ];
    run_ast(file, "strcmp(a, b)", &table);
}

fn test_locate(file: &mut impl Write) {
    run_ast(file, "locate('bar', 'foobarbar')", &[]);
    run_ast(file, "locate('', 'foobarbar')", &[]);
    run_ast(file, "locate('', '')", &[]);
    run_ast(file, "locate('好世', '你好世界')", &[]);
    run_ast(file, "instr('foobarbar', 'bar')", &[]);
    run_ast(file, "instr('foobarbar', '')", &[]);
    run_ast(file, "instr('', '')", &[]);
    run_ast(file, "position('bar' IN 'foobarbar')", &[]);
    run_ast(file, "position('' IN 'foobarbar')", &[]);
    run_ast(file, "position('' IN '')", &[]);
    run_ast(file, "position('foobarbar' IN 'bar')", &[]);
    run_ast(file, "locate('bar', 'foobarbar', 5)", &[]);
    run_ast(file, "locate('好世', '你好世界', 1)", &[]);

    let table = [
        ("a", StringType::from_data(vec!["bar", "cc", "cc", "q"])),
        (
            "b",
            StringType::from_data(vec!["foobarbar", "bdccacc", "xx", "56"]),
        ),
        ("c", UInt8Type::from_data(vec![1u8, 2, 0, 1])),
    ];
    run_ast(file, "locate(a, b, c)", &table);
}

fn test_char(file: &mut impl Write) {
    run_ast(file, "char(65,66,67)", &[]);
    run_ast(file, "char(65, null)", &[]);

    let table = [
        ("a", UInt8Type::from_data(vec![66u8, 67])),
        ("b", UInt8Type::from_data(vec![98u8, 99])),
        ("c", UInt8Type::from_data(vec![68u8, 69])),
        ("c2", UInt16Type::from_data(vec![68u16, 69])),
        (
            "a2",
            UInt8Type::from_data_with_validity(vec![66u8, 67], vec![true, false]),
        ),
    ];
    run_ast(file, "char(a, b, c)", &table);
    run_ast(file, "char(a2, b, c)", &table);
    run_ast(file, "char(c2)", &table);
}

fn test_soundex(file: &mut impl Write) {
    run_ast(file, "soundex('你好中国北京')", &[]);
    run_ast(file, "soundex('')", &[]);
    run_ast(file, "soundex('hello all folks')", &[]);
    run_ast(file, "soundex('#3556 in bugdb')", &[]);

    let table = [(
        "a",
        StringType::from_data(vec!["#🐑🐑he🐑llo🐑", "🐑he🐑llo🐑", "teacher", "TEACHER"]),
    )];
    run_ast(file, "soundex(a)", &table);
}

fn test_ord(file: &mut impl Write) {
    run_ast(file, "ord(NULL)", &[]);
    run_ast(file, "ord('и')", &[]);
    run_ast(file, "ord('早ab')", &[]);
    run_ast(file, "ord('💖')", &[]);
}

fn test_repeat(file: &mut impl Write) {
    run_ast(file, "repeat('3', NULL)", &[]);
    run_ast(file, "repeat('3', 5)", &[]);
    run_ast(file, "repeat('你好世界', 3)", &[]);
    run_ast(file, "repeat('こんにちは', 2)", &[]);
    run_ast(file, "repeat('3', 1000001)", &[]);
    let table = [("a", StringType::from_data(vec!["a", "b", "c"]))];
    run_ast(file, "repeat(a, 3)", &table);
}

fn test_insert(file: &mut impl Write) {
    let table = [("a", StringType::from_data(vec!["what", "the", "fuck"]))];

    run_ast(file, "insert('Quadratic', 3, 4, 'What', 4)", &[]);
    run_ast(file, "insert('Quadratic', 3, 4)", &[]);
    run_ast(file, "insert('Quadratic', 3, 4, a)", &table);
    run_ast(file, "insert('Quadratic', 3, 4, 'What')", &[]);
    run_ast(file, "insert('Quadratic', -1, 4, 'What')", &[]);
    run_ast(file, "insert('Quadratic', 3, 100, 'What')", &[]);
    run_ast(file, "insert('Quadratic', 3, 100, NULL)", &[]);
    run_ast(file, "insert('Quadratic', 3, NULL, 'NULL')", &[]);
    run_ast(file, "insert('Quadratic', NULL, 100, 'NULL')", &[]);
    run_ast(file, "insert('你好世界', 1, 2, 'こんにちは')", &[]);
    run_ast(file, "insert(NULL, 2, 100, 'NULL')", &[]);

    let table = [
        ("a", StringType::from_data(vec!["hi", "test", "cc", "q"])),
        ("b", UInt8Type::from_data(vec![1u8, 4, 1, 1])),
        ("c", UInt8Type::from_data(vec![3u8, 5, 1, 1])),
        ("d", StringType::from_data(vec!["xx", "zc", "12", "56"])),
    ];
    run_ast(file, "insert(a, b, c, d)", &table);
    let columns = [
        (
            "x",
            StringType::from_data_with_validity(vec!["hi", "test", "cc", "q"], vec![
                false, true, true, true,
            ]),
        ),
        (
            "y",
            UInt8Type::from_data_with_validity(vec![1u8, 4, 1, 1], vec![true, true, false, true]),
        ),
        (
            "z",
            UInt8Type::from_data_with_validity(vec![3u8, 5, 1, 1], vec![true, false, true, true]),
        ),
        (
            "u",
            StringType::from_data_with_validity(vec!["xx", "zc", "12", "56"], vec![
                false, true, true, true,
            ]),
        ),
    ];
    run_ast(file, "insert(x, y, z, u)", &columns);
}

fn test_space(file: &mut impl Write) {
    run_ast(file, "space(0)", &[]);
    run_ast(file, "space(5)", &[]);
    run_ast(file, "space(2000000)", &[]);
    run_ast(file, "space(a)", &[(
        "a",
        UInt8Type::from_data(vec![0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
    )]);
}

fn test_left(file: &mut impl Write) {
    run_ast(file, "left('', 0)", &[]);
    run_ast(file, "left('', 1)", &[]);
    run_ast(file, "left('123456789', a)", &[(
        "a",
        UInt8Type::from_data(vec![0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
    )]);
}

fn test_right(file: &mut impl Write) {
    run_ast(file, "right('', 0)", &[]);
    run_ast(file, "right('', 1)", &[]);
    run_ast(file, "right('123456789', a)", &[(
        "a",
        UInt8Type::from_data(vec![0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
    )]);
}

fn test_substr(file: &mut impl Write) {
    run_ast(file, "mid('1234567890', -3, 3)", &[]);
    run_ast(file, "mid('1234567890', -3, 4 - 1)", &[]);
    run_ast(file, "mid('1234567890', -3)", &[]);
    run_ast(file, "substring('', 0, 1)", &[]);
    run_ast(file, "substr('Sakila' from -4 for 2)", &[]);
    run_ast(file, "substr('sakila' FROM -4)", &[]);
    run_ast(file, "substr('abc',2)", &[]);
    run_ast(file, "substr('abcdef', 2, 3)", &[]);
    run_ast(file, "substr('abcdef', -2, 2)", &[]);
    run_ast(file, "substr('abcdef', 20, 1)", &[]);
    run_ast(file, "substr('你好世界', 3)", &[]);
    run_ast(file, "substr('你好世界', 3, 1)", &[]);
    run_ast(file, "substr('a你b', 2, 1)", &[]);
    run_ast(file, "substr('こんにちは', 2)", &[]);
    run_ast(file, "substr('こんにちは', 2, 1)", &[]);
    run_ast(file, "substr('abc', pos, len)", &[
        (
            "pos",
            Int8Type::from_data(vec![
                0i8, 0, 0, 0, 0, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 3, 3, 3, 3, 3, 4, 4, 4, 4, 4, -1,
                -1, -1, -1, -1, -2, -2, -2, -2, -2, -3, -3, -3, -3, -3, -4, -4, -4, -4, -4,
            ]),
        ),
        (
            "len",
            UInt8Type::from_data(vec![
                0u8, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0, 1,
                2, 3, 4, 0, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0, 1, 2, 3, 4,
            ]),
        ),
    ]);
}

fn test_split(file: &mut impl Write) {
    run_ast(file, "split('Sakila', 'il')", &[]);
    run_ast(file, "split('sakila', 'a')", &[]);
    run_ast(file, "split('abc','b')", &[]);
    run_ast(file, "split('你好世界', '好')", &[]);
    run_ast(file, "split('こんにちは', 'に')", &[]);
    run_ast(file, "split(str, sep)", &[
        (
            "str",
            StringType::from_data_with_validity(
                vec!["127.0.0.1", "aaa--bbb-BBB--ccc", "cc", "aeeceedeef"],
                vec![false, true, true, true],
            ),
        ),
        (
            "sep",
            StringType::from_data_with_validity(vec![".", "--", "cc", "ee"], vec![
                false, true, true, true,
            ]),
        ),
    ]);
}

fn test_to_uuid(file: &mut impl Write) {
    run_ast(file, "to_uuid(5::decimal(1,0))", &[]);

    let size = DecimalSize::new(10, 0).unwrap();
    run_ast(file, "to_uuid(a)", &[(
        "a",
        Decimal128Type::from_data_with_size([0, 1, 2], Some(size)),
    )]);
    run_ast(file, "to_uuid(a)", &[(
        "a",
        Decimal128Type::from_data_with_size([0, 1, 2], Some(size)).wrap_nullable(None),
    )]);
    run_ast(file, "to_uuid(a)", &[(
        "a",
        Decimal256Type::from_data_with_size([i256::from(0), i256::from(20)], Some(size)),
    )]);
    run_ast(file, "to_uuid(a)", &[(
        "a",
        Decimal256Type::from_data_with_size([i256::from(0), i256::from(20)], Some(size))
            .wrap_nullable(None),
    )]);
    run_ast(file, "to_uuid(a)", &[(
        "a",
        Decimal256Type::from_data_with_size(
            [i256::from(0), i256::from(20)],
            Some(DecimalSize::new(40, 0).unwrap()),
        ),
    )]);
}

#[test]
fn test_concat_skips_inactive_rows() {
    // The rows that select another branch, e.g. of a `CASE`, must not copy the wide
    // argument into the result.
    let wide = "x".repeat(4096);
    let columns = [
        ("s", StringType::from_data(vec!["a", "b", "c", "d"])),
        (
            "n",
            StringType::from_data_with_validity(vec!["a", "b", "c", "d"], vec![
                true, true, false, true,
            ]),
        ),
        (
            "sep",
            StringType::from_data_with_validity(vec!["-", "-", "-", "-"], vec![
                true, true, true, false,
            ]),
        ),
    ];
    let active = Bitmap::from_iter([true, false, true, true]);
    let cases = [
        (format!("concat('{wide}', s)"), vec![
            Some(format!("{wide}a")),
            None,
            Some(format!("{wide}c")),
            Some(format!("{wide}d")),
        ]),
        (format!("concat('{wide}', n)"), vec![
            Some(format!("{wide}a")),
            None,
            None,
            Some(format!("{wide}d")),
        ]),
        (format!("concat_ws(',', '{wide}', s)"), vec![
            Some(format!("{wide},a")),
            None,
            Some(format!("{wide},c")),
            Some(format!("{wide},d")),
        ]),
        (format!("concat_ws(',', '{wide}', n)"), vec![
            Some(format!("{wide},a")),
            None,
            Some(wide.clone()),
            Some(format!("{wide},d")),
        ]),
        (format!("concat_ws(sep, '{wide}', s)"), vec![
            Some(format!("{wide}-a")),
            None,
            Some(format!("{wide}-c")),
            None,
        ]),
    ];

    let block = DataBlock::new(
        columns
            .iter()
            .map(|(_, column)| column.clone().into())
            .collect(),
        4,
    );
    let func_ctx = FunctionContext::default();
    let evaluator = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS);
    for (text, expected) in cases {
        let raw_expr = parser::parse_raw_expr(
            &text,
            &columns
                .iter()
                .map(|(name, column)| (*name, column.data_type()))
                .collect::<Vec<_>>(),
            &BUILTIN_FUNCTIONS,
        );
        let expr = type_check::check(raw_expr, &BUILTIN_FUNCTIONS).unwrap();
        let Value::Column(result) = evaluator
            .partial_run(
                &expr,
                Some(active.clone()),
                &mut EvaluateOptions::default(),
                false,
            )
            .unwrap()
        else {
            panic!("expected a column result for {}", &text[..12]);
        };

        // Only the active rows hold the expected values; inactive rows are unspecified.
        for (row, expected) in expected.iter().enumerate() {
            if !active.get_bit(row) {
                continue;
            }
            let value = result.index(row).unwrap();
            assert_eq!(
                value.as_string().map(|s| s.to_string()),
                expected.clone(),
                "{}.., row {row}",
                &text[..12]
            );
        }

        let Column::String(strings) = result.remove_nullable() else {
            panic!("expected a string column for {}", &text[..12]);
        };
        let active_bytes: usize = (0..strings.len())
            .filter(|row| active.get_bit(*row))
            .map(|row| strings.index(row).unwrap().len())
            .sum();
        assert_eq!(
            strings.total_bytes_len(),
            active_bytes,
            "{}.. copies inactive rows",
            &text[..12]
        );
    }
}
