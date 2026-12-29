const GRAM_BYTES: usize = 5;
const GRAM_MASK: u64 = (1 << (GRAM_BYTES * 8)) - 1;
const MAX_PROBES: usize = 16;
const MAX_WORDS: usize = 256 * 1024 / size_of::<u64>();

pub(super) struct Probes(Vec<Probe>);

struct Probe {
    word: u32,
    bits: u64,
}

impl Probe {
    fn new(gram: u64) -> Self {
        let hash = (gram ^ (gram >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let hash = hash ^ (hash >> 31);
        Self {
            word: hash as u32,
            bits: (1 << ((hash >> 32) & 63))
                | (1 << ((hash >> 38) & 63))
                | (1 << ((hash >> 44) & 63)),
        }
    }

    fn index(&self, words: usize) -> usize {
        ((u64::from(self.word) * words as u64) >> 32) as usize
    }
}

impl Probes {
    pub(super) fn new(needle: &[u8]) -> Self {
        let windows = needle.windows(GRAM_BYTES);
        let count = windows.len();
        if count <= MAX_PROBES {
            return Self(windows.map(Self::probe).collect());
        }
        Self(
            (0..MAX_PROBES)
                .map(|sample| {
                    let start = sample * (count - 1) / (MAX_PROBES - 1);
                    Self::probe(&needle[start..start + GRAM_BYTES])
                })
                .collect(),
        )
    }

    fn probe(bytes: &[u8]) -> Probe {
        Probe::new(bytes.iter().fold(0, |gram, &byte| roll(gram, byte)))
    }
}

pub(super) struct Summary(Box<[u64]>);

impl Summary {
    pub(super) fn bytes(&self) -> usize {
        size_of_val(self.0.as_ref())
    }

    pub(super) fn excludes(&self, probes: &Probes) -> bool {
        probes.0.iter().any(|probe| {
            let word = self.0[probe.index(self.0.len())];
            word & probe.bits != probe.bits
        })
    }
}

pub(super) struct Builder {
    summary: Summary,
    gram: u64,
    needed: usize,
}

impl Builder {
    pub(super) fn bytes_for(size: u64) -> usize {
        Self::words_for(size) * size_of::<u64>()
    }

    fn words_for(size: u64) -> usize {
        let windows = size.saturating_sub(GRAM_BYTES as u64 - 1);
        let words = windows.div_ceil(3 * size_of::<u64>() as u64);
        words.clamp(1, MAX_WORDS as u64) as usize
    }

    pub(super) fn new(size: u64) -> Self {
        Self {
            summary: Summary(vec![0; Self::words_for(size)].into_boxed_slice()),
            gram: 0,
            needed: GRAM_BYTES - 1,
        }
    }

    pub(super) fn extend(&mut self, bytes: &[u8]) {
        let (prefix, rest) = bytes.split_at(self.needed.min(bytes.len()));
        self.needed -= prefix.len();
        let mut gram = self.gram;
        for &byte in prefix {
            gram = roll(gram, byte);
        }

        let words = self.summary.0.len();
        for &byte in rest {
            gram = roll(gram, byte);
            let probe = Probe::new(gram);
            self.summary.0[probe.index(words)] |= probe.bits;
        }
        self.gram = gram;
    }

    pub(super) fn finish(self) -> Summary {
        self.summary
    }
}

fn roll(gram: u64, byte: u8) -> u64 {
    ((gram << 8) | u64::from(byte)) & GRAM_MASK
}
