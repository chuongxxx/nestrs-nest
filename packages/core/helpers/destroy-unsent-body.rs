use crate::{
    injector::instance_wrapper::Instance,
    router::streaming_body::{StreamingBody, getSource, openStreamingBody},
};
pub async fn destroyUnsentBody(value: &Instance) {
    discardBody(value);
}
pub(crate) fn discardBody(value: &Instance) {
    let cancel = |body: &StreamingBody| {
        if let Ok(mut stream) = openStreamingBody(body) { stream.cancel(); }
    };
    if let Some(stream) = value.downcast_ref::<crate::NativeResultStream>() {
        stream.discard();
    } else if let Some(file) = value.downcast_ref::<nest_common::StreamableFile>() {
        cancel(file.getStream());
    } else if let Some(body) = getSource(value) {
        cancel(body);
    }
}
