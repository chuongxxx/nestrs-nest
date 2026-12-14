use std::collections::BTreeMap;
pub type PreviousAssignment = BTreeMap<String, i32>;
pub type Assignment = BTreeMap<String, BTreeMap<String, Vec<i32>>>;
pub struct KafkaReplyPartitionAssigner;
impl KafkaReplyPartitionAssigner {
    pub const NAME: &'static str = "NestReplyPartitionAssigner";
    pub const VERSION: u8 = 1;
    pub fn userData(previous: &PreviousAssignment) -> Vec<u8> {
        serde_json::json!({"previousAssignment":previous})
            .to_string()
            .into_bytes()
    }
    pub fn decodePreviousAssignment(bytes: &[u8]) -> PreviousAssignment {
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(bytes) else {
            return BTreeMap::new();
        };
        value
            .get("previousAssignment")
            .and_then(|v| v.as_object())
            .into_iter()
            .flatten()
            .filter_map(|(k, v)| Some((k.clone(), i32::try_from(v.as_u64()?).ok()?)))
            .collect()
    }
    pub fn assign(
        members: &BTreeMap<String, PreviousAssignment>,
        topics: &[(String, Vec<i32>)],
    ) -> Assignment {
        let mut result = Assignment::new();
        if members.is_empty() {
            return result;
        }
        let ids: Vec<_> = members.keys().collect();
        let mut cursor = 0;
        for (topic, partitions) in topics {
            let mut available = partitions.clone();
            for (id, previous) in members {
                let target = result
                    .entry(id.clone())
                    .or_default()
                    .entry(topic.clone())
                    .or_default();
                if let Some(pos) = previous
                    .get(topic)
                    .and_then(|p| available.iter().position(|candidate| candidate == p))
                {
                    target.push(available.remove(pos))
                }
            }
            let mut available = available.into_iter();
            for assignment in result.values_mut() {
                let target = assignment.get_mut(topic).unwrap();
                if target.is_empty() {
                    target.extend(available.next());
                }
            }
            for partition in available {
                result
                    .get_mut(ids[cursor % ids.len()])
                    .unwrap()
                    .get_mut(topic)
                    .unwrap()
                    .push(partition);
                cursor += 1;
            }
        }
        result
    }
}

impl KafkaReplyPartitionAssigner {
    /// Group ownership comes from librdkafka. Nest advertises the lowest partition the member owns per topic.
    pub fn owned(list: &rdkafka::TopicPartitionList) -> PreviousAssignment {
        let mut result = PreviousAssignment::new();
        for part in list.elements() {
            let id = part.partition();
            if id >= 0 {
                result
                    .entry(part.topic().to_owned())
                    .and_modify(|n| *n = (*n).min(id))
                    .or_insert(id);
            }
        }
        result
    }
}
