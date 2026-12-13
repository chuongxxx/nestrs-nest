pub fn withoutArrayGaps<T>(array: impl IntoIterator<Item = Option<T>>) -> Vec<T> {
    array.into_iter().flatten().collect()
}

pub fn isArrayIndex(key: &str) -> bool {
    key.parse::<u32>()
        .is_ok_and(|i| i != u32::MAX && i.to_string() == key)
}

/// Sparse form inputs must distinguish absent indices from explicit JSON null.
/// Store only present indices, even for a field such as tags[4294967294].
#[derive(Clone, Debug, PartialEq)]
pub enum FormValue {
    Leaf(crate::HttpValue),
    Object(std::collections::BTreeMap<String, FormValue>),
    Array(Vec<FormValue>),
    Sparse(std::collections::BTreeMap<u32, FormValue>),
}

pub fn closeArrayGaps(value: &mut FormValue) {
    let mut pending = vec![value];
    while let Some(node) = pending.pop() {
        if let FormValue::Sparse(entries) = node {
            let items = std::mem::take(entries).into_values().collect();
            *node = FormValue::Array(items);
        }
        match node {
            FormValue::Array(items) => pending.extend(items.iter_mut()),
            FormValue::Object(fields) => pending.extend(fields.values_mut()),
            FormValue::Leaf(_) => {}
            FormValue::Sparse(_) => unreachable!(),
        }
    }
}

impl FormValue {
    /// Traverse only populated keys. A sparse index must never determine
    /// allocation size, and a present Null is still a real array element.
    pub fn toHttpValue(&self) -> crate::HttpValue {
        enum Step<'a> {
            Visit(&'a FormValue),
            Array(usize),
            Object(Vec<String>),
        }
        let mut work = vec![Step::Visit(self)];
        let mut output = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                Step::Visit(Self::Leaf(value)) => output.push(value.clone()),
                Step::Visit(Self::Sparse(items)) => {
                    work.push(Step::Array(items.len()));
                    work.extend(items.values().rev().map(Step::Visit));
                }
                Step::Visit(Self::Array(items)) => {
                    work.push(Step::Array(items.len()));
                    work.extend(items.iter().rev().map(Step::Visit));
                }
                Step::Visit(Self::Object(fields)) => {
                    work.push(Step::Object(fields.keys().cloned().collect()));
                    work.extend(fields.values().rev().map(Step::Visit));
                }
                Step::Array(len) => {
                    let items = output.split_off(output.len() - len);
                    output.push(crate::HttpValue::Array(items));
                }
                Step::Object(keys) => {
                    let values = output.split_off(output.len() - keys.len());
                    output.push(crate::HttpValue::Object(
                        keys.into_iter().zip(values).collect(),
                    ));
                }
            }
        }
        output.pop().expect("one root value")
    }
}
