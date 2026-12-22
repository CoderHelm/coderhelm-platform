//! The ports programs in the machine listen on, from the kernel's own list.

use std::collections::BTreeSet;

/// CoderHelm's own ports, never a person's app.
const OURS: [u16; 2] = [7680, 7681];

pub fn listening() -> Vec<u16> {
    let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default();
    parse(&[read("/proc/net/tcp"), read("/proc/net/tcp6")])
}

/// The listening ports in `/proc/net/tcp` tables, lowest first.
pub fn parse(tables: &[String]) -> Vec<u16> {
    const LISTEN: &str = "0A";
    tables
        .iter()
        .flat_map(|t| t.lines().skip(1))
        .filter_map(|l| {
            let mut cols = l.split_whitespace().skip(1);
            let local = cols.next()?;
            let _remote = cols.next()?;
            (cols.next()? == LISTEN).then_some(())?;
            u16::from_str_radix(local.rsplit(':').next()?, 16).ok()
        })
        .filter(|p| !OURS.contains(p))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_listening_ports_and_never_our_own() {
        let t = "  sl  local_address rem_address   st tx_queue\n\
                 0: 0100007F:1435 00000000:0000 0A 0:0\n\
                 1: 00000000:1E01 00000000:0000 0A 0:0\n\
                 2: 0100007F:1435 0100007F:C001 01 0:0\n";
        let six = "  sl  local_address rem_address   st\n\
                   0: 00000000000000000000000000000000:0BB8 0:0 0A 0:0\n";
        assert_eq!(parse(&[t.into(), six.into()]), [3000, 5173]);
    }
}
