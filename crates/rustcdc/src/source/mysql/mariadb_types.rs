//! MariaDB's `uuid`, `inet4` and `inet6`.
//!
//! A snapshot reads them as text. The binlog holds their bytes under the type of a
//! `BINARY(n)`, so only the catalogue tells which one a column is.

use std::net::{Ipv4Addr, Ipv6Addr};

/// The server's text for a value given as hex, `None` when `declared` is not one of these types.
pub(super) fn text(declared: &str, hex: &str) -> Option<String> {
    match declared.to_ascii_lowercase().as_str() {
        "uuid" if hex.len() == 32 => Some(format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        )),
        "inet4" => {
            let bits = u32::from_str_radix(hex, 16).ok()?;
            Some(Ipv4Addr::from_bits(bits).to_string())
        }
        "inet6" => Some(inet6(Ipv6Addr::from_bits(
            u128::from_str_radix(hex, 16).ok()?,
        ))),
        _ => None,
    }
}

/// `Display` for an address, except that the server also writes one with 96 leading zero bits
/// with its last four bytes as IPv4.
fn inet6(address: Ipv6Addr) -> String {
    match address.segments() {
        [0, 0, 0, 0, 0, 0, high, low] if high != 0 => {
            let bits = (u32::from(high) << 16) | u32::from(low);
            format!("::{}", Ipv4Addr::from_bits(bits))
        }
        _ => address.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::text;

    #[test]
    fn bytes_read_as_the_servers_text() {
        for (declared, hex, want) in [
            (
                "uuid",
                "123e4567e89b12d3a456426655440000",
                "123e4567-e89b-12d3-a456-426655440000",
            ),
            ("inet4", "0a000001", "10.0.0.1"),
            (
                "inet6",
                "20010db8000000000000ff0000428329",
                "2001:db8::ff00:42:8329",
            ),
            (
                "inet6",
                "00000000000000000000ffffc0000201",
                "::ffff:192.0.2.1",
            ),
            ("inet6", "000000000000000000000000c0000201", "::192.0.2.1"),
            ("inet6", "00000000000000000000000000000001", "::1"),
        ] {
            assert_eq!(text(declared, hex).as_deref(), Some(want), "{declared}");
        }
        assert_eq!(text("binary(16)", "0a000001"), None);
    }
}
