use super::*;

#[test]
fn a_closed_output_pipe_exits_141_and_other_failures_1() {
    use std::io::{Error, ErrorKind};
    let broken = CliError::Output(Error::from(ErrorKind::BrokenPipe));
    assert!(broken.is_broken_pipe());
    assert_eq!(broken.exit_code(), 141);

    let other = CliError::Output(Error::from(ErrorKind::PermissionDenied));
    assert!(!other.is_broken_pipe());
    assert_eq!(other.exit_code(), 1);
    assert_eq!(
        CliError::Storage(StorageError::Generic("x".into())).exit_code(),
        1
    );
}
