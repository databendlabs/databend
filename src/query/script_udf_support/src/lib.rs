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

#![allow(incomplete_features)]
#![feature(deref_patterns)]
#![cfg_attr(feature = "python-udf", feature(ip))]

#[cfg(feature = "script-udf")]
mod pip_diagnostics;
#[cfg(feature = "python-udf")]
mod python_egress;
#[cfg(feature = "python-udf")]
pub use python_egress::python_udf_network_proxy;

#[cfg(feature = "script-udf")]
mod script_udf {
    #[cfg(feature = "python-udf")]
    pub mod python_worker {
        include!("python_worker.rs");
    }
    mod runtime_pool {
        include!("runtime_pool.rs");
    }
    mod script_udf_limits {
        include!("script_udf_limits.rs");
    }
    mod transform_udf_script {
        include!("transform_udf_script.rs");
    }
    mod udaf_script {
        include!("udaf_script.rs");
    }

    pub use transform_udf_script::TransformUdfScript;
    pub use udaf_script::create_udaf_script_function;
}
#[cfg(not(feature = "script-udf"))]
mod script_udf_stub {
    mod transform_udf_script_stub {
        include!("transform_udf_script_stub.rs");
    }
    mod udaf_script_stub {
        include!("udaf_script_stub.rs");
    }

    pub use transform_udf_script_stub::TransformUdfScript;
    pub use udaf_script_stub::create_udaf_script_function;
}

use std::collections::BTreeMap;

use databend_common_expression::types::DataType;
use databend_common_sql::IndexType;
use databend_common_sql::Symbol;
use databend_common_sql::plans::UDFType;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ScriptUdfFunctionDesc {
    pub name: String,
    pub func_name: String,
    pub output_column: Symbol,
    pub arg_indices: Vec<IndexType>,
    pub arg_exprs: Vec<String>,
    pub data_type: Box<DataType>,
    pub headers: BTreeMap<String, String>,
    pub udf_type: UDFType,
}

#[cfg(feature = "script-udf")]
pub use script_udf::TransformUdfScript;
#[cfg(feature = "script-udf")]
pub use script_udf::create_udaf_script_function;
#[cfg(feature = "python-udf")]
pub use script_udf::python_worker::PYTHON_WORKER_ARG;
#[cfg(feature = "python-udf")]
pub use script_udf::python_worker::PythonPipelineLease;
#[cfg(feature = "python-udf")]
pub use script_udf::python_worker::PythonQueryWorkers;
#[cfg(feature = "python-udf")]
pub use script_udf::python_worker::PythonWorkerConfig;
#[cfg(feature = "python-udf")]
pub use script_udf::python_worker::PythonWorkerManager;
#[cfg(feature = "python-udf")]
pub use script_udf::python_worker::run_python_udf_worker;
#[cfg(not(feature = "script-udf"))]
pub use script_udf_stub::TransformUdfScript;
#[cfg(not(feature = "script-udf"))]
pub use script_udf_stub::create_udaf_script_function;
