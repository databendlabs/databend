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

use std::sync::Arc;

use chrono::Utc;
use databend_common_ast::ast::DataMaskPolicy;
use databend_common_ast::ast::FormatOptions;
use databend_common_ast::ast::format_sql;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_meta_app::data_mask::CreateDatamaskReq;
use databend_common_meta_app::data_mask::DataMaskNameIdent;
use databend_common_meta_app::data_mask::DatamaskMeta;
use databend_common_meta_app::data_mask::DropDatamaskReq;
use databend_common_meta_app::tenant::Tenant;

#[derive(Clone, Debug, PartialEq)]
pub struct CreateDatamaskPolicyPlan {
    pub if_not_exists: bool,
    pub tenant: Tenant,
    pub name: String,
    pub policy: DataMaskPolicy,
}

impl CreateDatamaskPolicyPlan {
    pub fn schema(&self) -> DataSchemaRef {
        Arc::new(DataSchema::empty())
    }
}

impl TryFrom<CreateDatamaskPolicyPlan> for CreateDatamaskReq {
    type Error = ErrorCode;

    fn try_from(p: CreateDatamaskPolicyPlan) -> Result<Self> {
        Ok(CreateDatamaskReq {
            name: DataMaskNameIdent::new(p.tenant.clone(), &p.name),
            data_mask_meta: DatamaskMeta {
                // CRITICAL: Normalize parameter names to lowercase at creation time
                // This ensures consistent matching when applying masking policies.
                // SQL identifiers are case-insensitive, so we use lowercase as canonical form.
                args: p
                    .policy
                    .args
                    .iter()
                    .map(|arg| {
                        (
                            arg.arg_name.to_lowercase(), // Normalize to lowercase
                            arg.arg_type.to_string(),
                        )
                    })
                    .collect(),
                return_type: p.policy.return_type.to_string(),
                body: format_sql(&p.policy.body, FormatOptions::PERSISTED)?,
                comment: p.policy.comment,
                create_on: Utc::now(),
                update_on: None,
            },
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct DropDatamaskPolicyPlan {
    pub if_exists: bool,
    pub tenant: Tenant,
    pub name: String,
}

impl DropDatamaskPolicyPlan {
    pub fn schema(&self) -> DataSchemaRef {
        Arc::new(DataSchema::empty())
    }
}

impl From<DropDatamaskPolicyPlan> for DropDatamaskReq {
    fn from(p: DropDatamaskPolicyPlan) -> Self {
        DropDatamaskReq {
            if_exists: p.if_exists,
            name: DataMaskNameIdent::new(&p.tenant, &p.name),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct DescDatamaskPolicyPlan {
    pub name: String,
}

impl DescDatamaskPolicyPlan {
    pub fn schema(&self) -> DataSchemaRef {
        Arc::new(DataSchema::new(vec![
            DataField::new("Name", DataType::String),
            DataField::new("Created On", DataType::String),
            DataField::new("Signature", DataType::String),
            DataField::new("Return Type", DataType::String),
            DataField::new("Body", DataType::String),
            DataField::new("Comment", DataType::String),
        ]))
    }
}
