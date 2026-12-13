use super::*;

#[test]
fn a_number_has_thousands_separators_and_a_sign() {
    for (n, want) in [
        (0, "0"),
        (7, "7"),
        (999, "999"),
        (1000, "1,000"),
        (16_104, "16,104"),
        (1_234_567, "1,234,567"),
        (-1_000, "-1,000"),
        (-999, "-999"),
        (i64::MIN, "-9,223,372,036,854,775,808"),
        (i64::MAX, "9,223,372,036,854,775,807"),
    ] {
        assert_eq!(number(n), want, "{n}");
    }
}

#[test]
fn a_number_without_its_commas_is_the_number() {
    for n in [
        -5_000_000_001_i64,
        -1,
        0,
        1,
        10,
        100,
        1_000,
        99_999,
        100_000,
        4_294_967_296,
    ] {
        assert_eq!(number(n).replace(',', "").parse::<i64>().unwrap(), n);
    }
}

#[test]
fn a_count_agrees_with_its_number() {
    assert_eq!(count(0_usize, "topic", "topics"), "0 topics");
    assert_eq!(count(1_i32, "topic", "topics"), "1 topic");
    assert_eq!(count(2_u64, "topic", "topics"), "2 topics");
    assert_eq!(count(1200_i64, "topic", "topics"), "1,200 topics");
    assert_eq!(
        count(u64::MAX, "byte", "bytes"),
        "9,223,372,036,854,775,807 bytes"
    );
}

/// The same table as `web/src/lib/format.test.ts`: the console's pages and its server say a size alike.
#[test]
fn a_size_is_its_largest_unit_with_a_tenth_below_ten() {
    const KI: u64 = 1024;
    for (n, want) in [
        (0, "0 B"),
        (1023, "1023 B"),
        (KI, "1 KiB"),
        (1536, "1.5 KiB"),
        (10 * KI - 1, "9.9 KiB"),
        (10 * KI, "10 KiB"),
        (KI * KI - 1, "1023 KiB"),
        (KI * KI, "1 MiB"),
        (8_283_750, "7.8 MiB"),
        (41_628_876, "39 MiB"),
        (KI * KI * KI, "1 GiB"),
        (5 * KI * KI * KI * KI, "5 TiB"),
        (3 * KI * KI * KI * KI * KI, "3072 TiB"),
        (u64::MAX, "16777215 TiB"),
    ] {
        assert_eq!(bytes(n), want, "{n}");
    }
}
