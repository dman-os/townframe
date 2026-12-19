//! `wasi:random/random`: the host's own entropy source (the OS natively, `crypto.getRandomValues`
//! in a browser, through `getrandom`). A guest seeds its hash maps and nonces from it, so it
//! must be real entropy, unlike `insecure-seed`.

use wcmp::Error;
use wcmp::Linker;

use super::identifier;

const RANDOM: &str = "wasi:random/random@0.3.0";

/// A guest may ask for at most this many bytes per call. The WIT `list<u8>` return is built in
/// host memory, so an unbounded `max-len` from a guest is a host allocation of the guest's
/// choosing.
const MAX_RANDOM_OCTETS: u64 = 16 * 1024 * 1024;

pub(super) fn define_random<T: 'static>(linker: &mut Linker<T>) -> Result<(), Error> {
    let mut random = linker.instance(&identifier(RANDOM));
    random.func_wrap("get-random-bytes", |_, (max_len,): (u64,)| {
        if max_len > MAX_RANDOM_OCTETS {
            return Err(Error::Unsupported {
                feature: format!("`wasi:random/random#get-random-bytes` of {max_len} bytes"),
            });
        }
        let mut bytes = vec![0; max_len as usize];
        getrandom::fill(&mut bytes).map_err(entropy_failed)?;
        Ok((bytes,))
    })?;
    random.func_wrap("get-random-u64", |_, (): ()| {
        let mut bytes = [0; 8];
        getrandom::fill(&mut bytes).map_err(entropy_failed)?;
        Ok((u64::from_le_bytes(bytes),))
    })
}

fn entropy_failed(error: getrandom::Error) -> Error {
    Error::Internal {
        message: format!("the host has no entropy: {error}"),
    }
}
