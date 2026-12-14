#[derive(Default, Clone)]
pub struct RmqRecordOptions {
    pub headers: crate::PacketMetadata,
    pub mandatory: bool,
    pub persistent: Option<bool>,
    pub deliveryMode: Option<u8>,
    pub contentType: Option<String>,
    pub contentEncoding: Option<String>,
    pub expiration: Option<String>,
    pub userId: Option<String>,
    pub priority: Option<u8>,
    pub messageId: Option<String>,
    pub timestamp: Option<u64>,
    pub messageType: Option<String>,
    pub appId: Option<String>,
    pub cc: Vec<String>,
    pub bcc: Vec<String>,
}
#[derive(Clone)]
pub struct RmqRecord<T = serde_json::Value> {
    pub data: T,
    pub options: RmqRecordOptions,
}
pub struct RmqRecordBuilder<T = serde_json::Value>(RmqRecord<T>);
impl<T> RmqRecordBuilder<T> {
    pub fn new(data: T) -> Self {
        Self(RmqRecord {
            data,
            options: Default::default(),
        })
    }
    pub fn setData(mut self, data: T) -> Self {
        self.0.data = data;
        self
    }
    pub fn setOptions(mut self, value: RmqRecordOptions) -> Self {
        self.0.options = value;
        self
    }

    pub fn build(self) -> RmqRecord<T> {
        self.0
    }
}
impl RmqRecordOptions {
    pub fn properties(
        &self,
        persistent: bool,
    ) -> Result<amqprs::BasicProperties, crate::RpcException> {
        use crate::interfaces::rmq_options::{headers, rmqError};
        let mut table = headers(self.headers.clone())?;
        for (key, addresses) in [("CC", &self.cc), ("BCC", &self.bcc)] {
            if addresses.is_empty() {
                continue;
            }
            let values = addresses
                .iter()
                .map(|s| {
                    s.clone()
                        .try_into()
                        .map(amqprs::FieldValue::S)
                        .map_err(rmqError)
                })
                .collect::<Result<Vec<_>, _>>()?;
            table.insert(
                key.to_owned().try_into().map_err(rmqError)?,
                amqprs::FieldValue::A(values.try_into().map_err(rmqError)?),
            );
        }
        let mut properties = amqprs::BasicProperties::default();
        properties
            .with_headers(table)
            .with_content_type("application/json")
            .with_persistence(self.persistent.unwrap_or(persistent));
        if let Some(mode) = self.deliveryMode {
            if !matches!(mode, 1 | 2) {
                return Err(crate::RpcException::new("Invalid delivery mode"));
            }
            properties.with_delivery_mode(mode);
        }
        if let Some(v) = self.timestamp {
            properties.with_timestamp(v);
        }
        if let Some(v) = self.priority {
            properties.with_priority(v);
        }
        if let Some(v) = &self.contentType {
            if v.len() > 255 {
                return Err(crate::RpcException::new(
                    "AMQP contentType exceeds 255 bytes",
                ));
            }
            properties.with_content_type(v);
        }
        if let Some(v) = &self.contentEncoding {
            if v.len() > 255 {
                return Err(crate::RpcException::new(
                    "AMQP contentEncoding exceeds 255 bytes",
                ));
            }
            properties.with_content_encoding(v);
        }
        if let Some(v) = &self.userId {
            if v.len() > 255 {
                return Err(crate::RpcException::new("AMQP userId exceeds 255 bytes"));
            }
            properties.with_user_id(v);
        }
        if let Some(v) = &self.expiration {
            if v.len() > 255 {
                return Err(crate::RpcException::new(
                    "AMQP expiration exceeds 255 bytes",
                ));
            }
            properties.with_expiration(v);
        }
        if let Some(v) = &self.messageId {
            if v.len() > 255 {
                return Err(crate::RpcException::new("AMQP messageId exceeds 255 bytes"));
            }
            properties.with_message_id(v);
        }
        if let Some(v) = &self.messageType {
            if v.len() > 255 {
                return Err(crate::RpcException::new(
                    "AMQP messageType exceeds 255 bytes",
                ));
            }
            properties.with_message_type(v);
        }
        if let Some(v) = &self.appId {
            if v.len() > 255 {
                return Err(crate::RpcException::new("AMQP appId exceeds 255 bytes"));
            }
            properties.with_app_id(v);
        }
        Ok(properties)
    }
}
