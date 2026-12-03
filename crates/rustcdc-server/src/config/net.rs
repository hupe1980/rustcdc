//! The one answer to "is this URL's host this machine?", for every rule that lets plaintext
//! through to loopback and nowhere else.

/// Whether `url` names a loopback host: `localhost`, `127.0.0.0/8` or `::1`.
///
/// Decided on the parsed host, not its rendering: `url` writes an IPv6 host with its
/// brackets, which is how a string comparison against `"::1"` came to refuse `[::1]`.
pub(crate) fn is_loopback(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// [`is_loopback`] for a URL still in text; one that does not parse is not loopback.
pub(crate) fn is_loopback_url(url: &str) -> bool {
    url::Url::parse(url.trim()).is_ok_and(|url| is_loopback(&url))
}

#[cfg(test)]
mod tests {
    use super::is_loopback_url;

    #[test]
    fn loopback_in_every_spelling_and_nothing_else() {
        for url in [
            "http://localhost:8080",
            "http://LOCALHOST",
            "http://127.0.0.1:1",
            "http://127.0.0.2",
            "http://[::1]:8080/x",
        ] {
            assert!(is_loopback_url(url), "{url}");
        }
        for url in [
            "http://example.com",
            "http://localhost.example.com",
            "http://10.0.0.1",
            "http://[::2]",
            "not a url",
            "http://127.0.0.1.example.com",
        ] {
            assert!(!is_loopback_url(url), "{url}");
        }
    }
}
