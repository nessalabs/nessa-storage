use std::sync::OnceLock;

pub(super) struct Matcher<'a> {
    needle: &'a [u8],
    fallback: OnceLock<Vec<usize>>,
}

impl<'a> Matcher<'a> {
    pub(super) fn new(needle: &'a [u8]) -> Self {
        Self {
            needle,
            fallback: OnceLock::new(),
        }
    }

    fn fallback(&self) -> &[usize] {
        self.fallback.get_or_init(|| {
            let mut fallback = vec![0; self.needle.len()];
            let mut prefix = 0;
            for (index, &byte) in self.needle.iter().enumerate().skip(1) {
                prefix = advance(self.needle, &fallback, prefix, byte);
                fallback[index] = prefix;
            }
            fallback
        })
    }

    pub(super) fn needle_len(&self) -> usize {
        self.needle.len()
    }

    pub(super) fn contains(&self, bytes: &[u8], matched: &mut usize) -> bool {
        let first = self.needle[0];
        if self.needle.len() == 1 {
            return bytes.contains(&first);
        }
        let fallback = self.fallback();
        for block in bytes.chunks(64) {
            if *matched == 0 && !block.contains(&first) {
                continue;
            }
            for &byte in block {
                *matched = advance(self.needle, fallback, *matched, byte);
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
