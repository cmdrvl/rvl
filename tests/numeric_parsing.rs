use rvl::numeric::parse::parse_numeric;

fn parsed(input: &[u8]) -> String {
    parse_numeric(input)
        .expect("well-formed numeric")
        .expect("numeric value")
        .to_key_string()
}

#[test]
fn parses_supported_formats() {
    assert_eq!(parsed(b"123"), "123");
    assert_eq!(parsed(b"-123"), "-123");
    assert_eq!(parsed(b"+123"), "123");
    assert_eq!(parsed(b"123.45"), "123.45");
    assert_eq!(parsed(b"-123.45"), "-123.45");
    assert_eq!(parsed(b"1e6"), "1000000");
    assert_eq!(parsed(b"-1.2E-3"), "-0.0012");

    assert_eq!(parsed(b"1,234"), "1234");
    assert_eq!(parsed(b"-1,234"), "-1234");
    assert_eq!(parsed(b"+1,234"), "1234");
    assert_eq!(parsed(b"1,234,567.89"), "1234567.89");
    assert_eq!(parsed(b"-1,234,567.89"), "-1234567.89");

    assert_eq!(parsed(b"$123.45"), "123.45");
    assert_eq!(parsed(b"$1,234.56"), "1234.56");
    assert_eq!(parsed(b"-$1,234.56"), "-1234.56");
    assert_eq!(parsed(b"$-1,234.56"), "-1234.56");
    assert_eq!(parsed(b"+$1,234.56"), "1234.56");
    assert_eq!(parsed(b"$+1,234.56"), "1234.56");

    assert_eq!(parsed(b"(123.45)"), "-123.45");
    assert_eq!(parsed(b"(1,234.56)"), "-1234.56");
    assert_eq!(parsed(b"($1,234.56)"), "-1234.56");
    assert_eq!(parsed(b"($-1,234.56)"), "-1234.56");
}

#[test]
fn rejects_invalid_formats() {
    for input in [
        b"".as_slice(),
        b"$",
        b"12,34",
        b"1,23,456",
        b"1,234,56.78",
        b",123",
        b"123,",
        b"1,234.5.6",
        b"+$-1",
        b"--1",
        b"NaN",
        b"inf",
        b"+inf",
        b"-inf",
    ] {
        assert_eq!(parse_numeric(input).expect("invalid format"), None);
    }
}
