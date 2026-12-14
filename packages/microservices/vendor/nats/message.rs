// Adapted by NestRS from async-nats 0.53.0 for ordered topology updates. See README.md.
// Copyright 2020-2023 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::nats_driver::header::HeaderMap;
use crate::nats_driver::status::StatusCode;
use crate::nats_driver::subject::Subject;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Message {
    pub subject: Subject,

    pub reply: Option<Subject>,

    pub payload: Bytes,

    pub headers: Option<HeaderMap>,

    pub status: Option<StatusCode>,

    pub description: Option<String>,

    pub length: usize,
}

#[derive(Clone, Debug)]
pub struct OutboundMessage {
    pub subject: Subject,
    pub reply: Option<Subject>,
    pub payload: Bytes,
    pub headers: Option<HeaderMap>,
}
