pub(super) struct Matcher<'a> {
    needle: &'a [u8],
    fallback: Vec<usize>,
}

impl<'a> Matcher<'a> {
    pub(super) fn new(needle: &'a [u8]) -> Self {
        let mut fallback = vec![0; needle.len()];
        let mut prefix = 0;
        for (index, &byte) in needle.iter().enumerate().skip(1) {
            prefix = advance(needle, &fallback, prefix, byte);
            fallback[index] = prefix;
        }
        Self { needle, fallback }
    }

    pub(super) fn contains(&self, bytes: &[u8], matched: &mut usize) -> bool {
        let first = self.needle[0];
        if self.needle.len() == 1 {
            return bytes.contains(&first);
        }
        for block in bytes.chunks(64) {
            if *matched == 0 && !block.contains(&first) {
                continue;
            }
            for &byte in block {
                *matched = advance(self.needle, &self.fallback, *matched, byte);
                if *matched == self.needle.len() {
                    return true;
                }
            }
        }
        false
    }
}

fn advance(needle: &[u8], fallback: &[usize], mut matched: usize, byte: u8) -> usize {
    while matched > 0 && needle[matched] != byte {
        matched = fallback[matched - 1];
    }
    matched + usize::from(needle[matched] == byte)
}
