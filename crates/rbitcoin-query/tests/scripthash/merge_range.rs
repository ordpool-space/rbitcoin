//! `merge_before` and `merge_from`: the answers of several lists read
//! from one bound, joined without skipping an entry a list has not given.

use rbitcoin_primitives::Fk;
use rbitcoin_query::scripthash::{merge_before, merge_from};

fn fks(v: &[u64]) -> Vec<Fk> {
    v.iter().map(|&f| Fk(f)).collect()
}

/// A list that gave only its newest 3 below the bound may hold unread
/// entries below its first: the join keeps nothing below 5, though another
/// list gave 1 and 2. A list that gave fewer than 3 is whole, as is one
/// marked complete, and does not cut.
#[test]
fn merge_before_cuts_at_the_highest_first_of_a_partial_list() {
    let got = merge_before(3, vec![(fks(&[5, 6, 8]), false), (fks(&[1, 2, 9]), true)]);
    assert_eq!(got, fks(&[5, 6, 8, 9]));
    let got = merge_before(
        3,
        vec![(fks(&[5, 6, 8]), false), (fks(&[2, 7, 9, 10]), false)],
    );
    assert_eq!(got, fks(&[5, 6, 7, 8, 9, 10]));
    let got = merge_before(3, vec![(fks(&[5, 6]), false), (fks(&[1, 9]), false)]);
    assert_eq!(got, fks(&[1, 5, 6, 9]), "both whole");
    let got = merge_before(2, vec![(fks(&[4, 4, 7]), false), (fks(&[7]), true)]);
    assert_eq!(got, fks(&[4, 7]), "each once");
}

/// [`merge_before`] from a lower bound: nothing above the lowest last fk
/// of a list that gave only its oldest `n`.
#[test]
fn merge_from_cuts_at_the_lowest_last_of_a_partial_list() {
    let got = merge_from(3, vec![(fks(&[5, 6, 8]), false), (fks(&[1, 2, 9]), true)]);
    assert_eq!(got, fks(&[1, 2, 5, 6, 8]));
    let got = merge_from(
        3,
        vec![(fks(&[5, 6, 8]), false), (fks(&[1, 2, 3, 4]), false)],
    );
    assert_eq!(got, fks(&[1, 2, 3, 4]));
    let got = merge_from(3, vec![(fks(&[5, 6]), false), (fks(&[1, 9]), false)]);
    assert_eq!(got, fks(&[1, 5, 6, 9]), "both whole");
}
