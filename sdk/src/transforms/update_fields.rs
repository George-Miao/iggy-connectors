// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::{FieldValue, Transform, TransformType};
use crate::{DecodedMessage, Error, TopicMetadata};
use serde::{Deserialize, Serialize};

/// A field to be updated in messages
#[derive(Debug, Serialize, Deserialize)]
pub struct Field {
    /// JSON field name.
    pub key: String,
    /// Literal or computed field value.
    pub value: FieldValue,
    /// When to apply this update.
    #[serde(default)]
    pub condition: Option<UpdateCondition>,
}

/// Configuration for the `UpdateFields` transform
#[derive(Debug, Serialize, Deserialize)]
pub struct UpdateFieldsConfig {
    /// Field rules applied to the message.
    #[serde(default)]
    pub fields: Vec<Field>,
}

/// Conditions that determine when a field should be updated
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateCondition {
    /// Write the field unconditionally.
    Always,
    /// Only update an existing field.
    KeyExists,
    /// Only add a missing field.
    KeyNotExists,
}

/// Transform that updates fields in JSON messages based on conditions
pub struct UpdateFields {
    /// Field rules applied to the message.
    pub fields: Vec<Field>,
}

impl UpdateFields {
    /// Build the transform from its field rules.
    #[must_use]
    pub fn new(cfg: UpdateFieldsConfig) -> Self {
        Self { fields: cfg.fields }
    }
}

impl Transform for UpdateFields {
    fn r#type(&self) -> TransformType {
        TransformType::UpdateFields
    }

    fn transform(
        &self,
        _metadata: &TopicMetadata,
        message: DecodedMessage,
    ) -> Result<Option<DecodedMessage>, Error> {
        Ok(Some(self.transform_json(message)))
    }
}
