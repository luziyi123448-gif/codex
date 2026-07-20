use super::THREAD_DRAINING_ERROR_CODE;
use super::thread_draining_error;
use codex_protocol::ThreadId;

#[test]
fn thread_draining_error_has_stable_machine_readable_code() {
    let thread_id = ThreadId::new();
    let error = thread_draining_error(thread_id);
    let data = error.data.expect("thread draining error data");

    assert_eq!(data["thread_error_code"], THREAD_DRAINING_ERROR_CODE);
    assert_eq!(data["thread_id"], thread_id.to_string());
    assert!(error.message.contains("is closing"));
}
