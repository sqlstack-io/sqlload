//! Just enough DER to find a certificate's signature algorithm.

use crate::postgres_tls::constants::{DER_LENGTH_BYTES, DER_LONG_FORM};

/// The contents of the DER element at the start of `der` (a one-byte tag), and what follows it.
pub(crate) fn der_element(der: &[u8]) -> Option<(&[u8], &[u8])> {
    let (_, rest) = der.split_first()?;
    let (&first, rest) = rest.split_first()?;
    let (length, rest) = match first {
        short if short < DER_LONG_FORM => (usize::from(short), rest),
        long => {
            let count = usize::from(long & !DER_LONG_FORM);
            let bytes = rest.get(..count).filter(|_| count <= DER_LENGTH_BYTES)?;
            let length = bytes
                .iter()
                .fold(0usize, |length, byte| (length << 8) | usize::from(*byte));
            (length, &rest[count..])
        }
    };
    (rest.len() >= length).then(|| rest.split_at(length))
}
