use crate::local_blob;

use super::*;

#[test]
fn spec_index_002_eviction() {
    let bytes = Builder::bytes_for(8);
    let probes = Probes::new(b"absent");

    for (payload_limit, entry_limit) in [(2 * bytes, 3), (3 * bytes, 2)] {
        let [
            (first, first_summary),
            (second, second_summary),
            (third, third_summary),
        ] = [1, 2, 3].map(entry);
        let mut summaries = Summaries::new(payload_limit, entry_limit);
        assert!(matches!(
            summaries.check(&first, &probes),
            SummaryCheck::Build
        ));
        assert!(matches!(
            summaries.check(&second, &probes),
            SummaryCheck::Build
        ));
        assert!(matches!(
            summaries.check(&third, &probes),
            SummaryCheck::Build
        ));
        summaries.insert(first, first_summary);
        summaries.insert(first, entry(1).1);
        summaries.insert(second, second_summary);
        summaries.insert(third, third_summary);
        assert!(!summaries.filters.contains_key(&first));
        assert!(summaries.filters.contains_key(&second));
        assert!(summaries.filters.contains_key(&third));
        assert_eq!(summaries.order.len(), 2);
        assert_eq!(summaries.bytes, 2 * bytes);
    }
}

#[test]
fn repeated_oversized_summary_scans_keep_hits_and_admit_a_new_working_set() {
    let probes = Probes::new(b"absent");
    let bytes = Builder::bytes_for(8);

    for (payload_limit, entry_limit) in [(32 * bytes, 64), (64 * bytes, 32)] {
        let mut summaries = Summaries::new(payload_limit, entry_limit);
        for index in 0..48 {
            assert!(!visit(&mut summaries, &probes, index));
        }
        for _ in 0..4 {
            let hits = (0..48)
                .filter(|&index| visit(&mut summaries, &probes, index))
                .count();
            assert!(hits >= 30, "{hits} summaries retained");
        }
        for _ in 0..256 {
            for index in 100..104 {
                visit(&mut summaries, &probes, index);
            }
        }
        for index in 100..104 {
            assert!(visit(&mut summaries, &probes, index));
        }
        assert_eq!(summaries.order.len(), 32);
        assert_eq!(summaries.bytes, 32 * bytes);
    }
}

fn visit(summaries: &mut Summaries, probes: &Probes, index: u64) -> bool {
    let data = index.to_le_bytes();
    let content = Content::new(&local_blob(data.to_vec())).unwrap();
    match summaries.check(&content, probes) {
        SummaryCheck::Decided(false) => true,
        SummaryCheck::Decided(true) => panic!("absent literal matched"),
        SummaryCheck::Read | SummaryCheck::Reuse => false,
        SummaryCheck::Build => {
            let mut builder = Builder::new(data.len() as u64);
            builder.extend(&data);
            summaries.insert(content, builder.finish());
            false
        }
    }
}

fn entry(index: u64) -> (Content, Summary) {
    let data = index.to_le_bytes();
    let content = Content::new(&local_blob(data.to_vec())).unwrap();
    let mut builder = Builder::new(data.len() as u64);
    builder.extend(&data);
    (content, builder.finish())
}

#[test]
fn capacity_bypass_does_not_report_summary_reuse() {
    let (content, summary) = entry(1);
    let probes = Probes::new(&1_u64.to_le_bytes()[..2]);
    let mut bypassed = Summaries::new(0, 0);
    assert!(matches!(
        bypassed.check(&content, &probes),
        SummaryCheck::Read
    ));
    let mut retained = Summaries::new(summary.bytes(), 1);
    retained.insert(content, summary);
    assert!(matches!(
        retained.check(&content, &probes),
        SummaryCheck::Reuse
    ));
}
