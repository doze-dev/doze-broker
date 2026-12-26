//! How an amount is said, on every page and in every report: a count of things (`1 topic`, `1,204 records`), a number
//! grouped by thousands (`12,345`), and a size in bytes (`512 B`, `4.5 KiB`, `128 MiB`). The console, doze's kafka panel
//! and `doze-broker data` all say amounts here, and the console's TypeScript says them by the same rules
//! (`web/src/lib/format.ts`).

/// `12,345`, `-1,000`: grouped by thousands with commas.
#[must_use]
pub fn number(n: i64) -> String {
    let digits = n.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if n < 0 {
        out.push('-');
    }
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `1 topic`, `3 topics`, `1,204 records`: a count and the word for it, one or many.
#[must_use]
pub fn count(n: impl TryInto<i64>, one: &str, many: &str) -> String {
    let n: i64 = n.try_into().unwrap_or(i64::MAX);
    format!("{} {}", number(n), if n == 1 { one } else { many })
}

/// A size in bytes, in binary units: `512 B`, `1 KiB`, `4.5 KiB`, `7.9 MiB`, `128 MiB`. The largest unit there is at
/// least one of; below ten of it a tenth is said unless it is zero, from ten up only whole units. Always rounded down,
/// so a size never reads as more than it is (and never as `1024` of the unit below).
#[must_use]
pub fn bytes(n: u64) -> String {
    const UNITS: [&str; 4] = ["KiB", "MiB", "GiB", "TiB"];
    if n < 1024 {
        return format!("{n} B");
    }
    let mut unit = 0;
    while unit + 1 < UNITS.len() && n >> (10 * (unit + 2)) > 0 {
        unit += 1;
    }
    let shift = 10 * (unit + 1);
    let whole = n >> shift;
    let tenths = ((n & ((1 << shift) - 1)) * 10) >> shift;
    let name = UNITS.get(unit).copied().unwrap_or("TiB");
    if whole >= 10 || tenths == 0 {
        format!("{whole} {name}")
    } else {
        format!("{whole}.{tenths} {name}")
    }
}

#[cfg(test)]
mod tests;
