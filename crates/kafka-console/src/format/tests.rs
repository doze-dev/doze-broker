use super::*;

#[test]
fn a_span_is_its_two_largest_units() {
    for (secs, want) in [
        (-5, "0 s"),
        (0, "0 s"),
        (1, "1 s"),
        (41, "41 s"),
        (59, "59 s"),
        (60, "1 min"),
        (119, "1 min"),
        (3599, "59 min"),
        (3600, "1 h"),
        (3600 + 5 * 60 + 59, "1 h 5 min"),
        (86_399, "23 h 59 min"),
        (86_400, "1 d"),
        (3 * 86_400 + 4 * 3600 + 59, "3 d 4 h"),
        (3 * 86_400 + 3599, "3 d"),
    ] {
        assert_eq!(span(secs), want, "{secs}");
    }
    assert_eq!(span_ms(41_999), "41 s");
}

#[test]
fn a_longer_wait_never_reads_as_a_shorter_one() {
    // The unit may change, the order of the instants may not: compare by re-parsing the two numbers.
    let weight = |s: &str| {
        let mut parts = s.split_whitespace();
        let mut total = 0_i64;
        while let (Some(n), Some(unit)) = (parts.next(), parts.next()) {
            let n: i64 = n.parse().unwrap();
            total += n * match unit {
                "s" => 1,
                "min" => 60,
                "h" => 3600,
                "d" => 86_400,
                other => panic!("{other}"),
            };
        }
        total
    };
    let mut last = 0;
    for secs in (0..400_000).step_by(7) {
        let w = weight(&span(secs));
        assert!(w >= last && w <= secs, "{secs}: {w}");
        last = w;
    }
}

#[test]
fn milliseconds_turn_to_seconds_at_a_thousand() {
    assert_eq!(millis(0), "0 ms");
    assert_eq!(millis(2), "2 ms");
    assert_eq!(millis(999), "999 ms");
    assert_eq!(millis(1000), "1.0 s");
    assert_eq!(millis(1450), "1.4 s");
}

#[test]
fn civil_time_matches_known_instants() {
    // 2026-11-06 18:02:07 UTC, and the epoch, and a leap day, and a negative instant.
    let c = civil(1_793_988_127_000);
    assert_eq!(
        (c.year, c.month, c.day, c.hour, c.minute, c.second),
        (2026, 11, 6, 18, 2, 7)
    );
    assert_eq!(civil(0).year, 1970);
    let c = civil(951_782_400_000);
    assert_eq!((c.year, c.month, c.day), (2000, 2, 29));
    let c = civil(-1);
    assert_eq!(
        (c.year, c.month, c.day, c.hour, c.minute, c.second),
        (1969, 12, 31, 23, 59, 59)
    );
    assert_eq!(date_time(1_793_988_127_000), "Nov 6 18:02 UTC");
    assert_eq!(clock(1_793_988_127_000), "18:02:07");
}

#[test]
fn every_day_for_two_hundred_years_has_a_valid_date_and_follows_the_one_before() {
    let mut last = civil(0);
    for day in 1..73_000_i64 {
        let c = civil(day * 86_400_000 + 3_723_000);
        assert!(
            (1..=12).contains(&c.month) && (1..=31).contains(&c.day),
            "{day}"
        );
        assert_eq!((c.hour, c.minute, c.second), (1, 2, 3));
        let next_day = (c.year, c.month, c.day) > (last.year, last.month, last.day);
        assert!(next_day, "{day}: {c:?} after {last:?}");
        last = c;
    }
}
