use crate::CHUNK_BYTES;

pub(super) const GRAM_BYTES: usize = 5;
const GRAM_MASK: u64 = (1 << (GRAM_BYTES * 8)) - 1;
const MAX_GRAM_PROBES: usize = 16;
const MAX_BIGRAM_PROBES: usize = 5;
const MAX_WORDS: usize = 256 * 1024 / size_of::<u64>();
const BYTE_WORDS: usize = 256 / u64::BITS as usize;
const MAX_BIGRAM_WORDS: usize = 512 / size_of::<u64>();
const GRAM_WORDS_PER_BIGRAM_WORD: usize = 7;

pub(super) struct Probes(ProbeSet);

enum ProbeSet {
    Byte(u8),
    Sequence {
        required: [u64; BYTE_WORDS],
        bigrams: Vec<Probe>,
        grams: Vec<Probe>,
    },
}

struct Probe {
    word: u32,
    bits: u64,
}

impl Probe {
    fn gram(gram: u64) -> Self {
        let hash = gram_hash(gram);
        Self {
            word: hash as u32,
            bits: gram_bits(hash),
        }
    }

    fn bigram(pair: u16) -> Self {
        let pair = u32::from(pair);
        let hash = (pair ^ (pair << 7)).wrapping_mul(0x9e37_79b1);
        let hash = hash ^ (hash >> 16);
        Self {
            word: hash,
            bits: (1 << (hash & 63)) | (1 << ((hash >> 6) & 63)),
        }
    }

    fn index(&self, words: usize) -> usize {
        ((u64::from(self.word) * words as u64) >> 32) as usize
    }

    fn missing(&self, words: &[u64]) -> bool {
        words[self.index(words.len())] & self.bits != self.bits
    }

    fn mark(&self, words: &mut [u64]) {
        words[self.index(words.len())] |= self.bits;
    }
}

impl Probes {
    pub(super) fn new(needle: &[u8]) -> Self {
        if let [byte] = needle {
            return Self(ProbeSet::Byte(*byte));
        }

        let mut required = [0; BYTE_WORDS];
        for &byte in needle {
            required[byte_word(byte)] |= byte_bit(byte);
        }
        Self(ProbeSet::Sequence {
            required,
            bigrams: Self::sample(needle, 2, MAX_BIGRAM_PROBES, |pair| {
                Probe::bigram(u16::from_be_bytes([pair[0], pair[1]]))
            }),
            grams: Self::sample(needle, GRAM_BYTES, MAX_GRAM_PROBES, |bytes| {
                Probe::gram(bytes.iter().fold(0, |gram, &byte| roll(gram, byte)))
            }),
        })
    }

    fn sample(
        needle: &[u8],
        width: usize,
        limit: usize,
        probe: impl Fn(&[u8]) -> Probe,
    ) -> Vec<Probe> {
        let windows = needle.windows(width);
        let count = windows.len();
        if count <= limit {
            return windows.map(probe).collect();
        }
        (0..limit)
            .map(|sample| {
                let start = sample * (count - 1) / (limit - 1);
                probe(&needle[start..start + width])
            })
            .collect()
    }
}

pub(super) struct Summary(Box<[u64]>);

impl Summary {
    pub(super) fn bytes(&self) -> usize {
        size_of_val(self.0.as_ref())
    }

    pub(super) fn packed_bytes_for(size: u64) -> usize {
        packed_word_count(size, Builder::words_for(size)) * size_of::<u64>()
    }

    pub(super) fn packed_words(&self, size: u64) -> impl Iterator<Item = u64> + '_ {
        let (unchanged, folded) = self.0.split_at(unfolded_word_count(size, self.0.len()));
        unchanged.iter().copied().chain(
            folded
                .chunks(2)
                .map(|pair| pair[0] | pair.get(1).copied().unwrap_or(0)),
        )
    }

    pub(super) fn restore_packed(
        size: u64,
        mut packed: impl ExactSizeIterator<Item = u64>,
    ) -> Option<Self> {
        let total = Builder::words_for(size);
        if packed.len() != packed_word_count(size, total) {
            return None;
        }
        let prefix = unfolded_word_count(size, total);
        let mut words = Vec::with_capacity(total);
        words.extend(packed.by_ref().take(prefix));
        words.extend(packed.flat_map(|word| [word; 2]).take(total - prefix));
        Some(Self(words.into_boxed_slice()))
    }

    pub(super) fn decision(&self, probes: &Probes) -> Option<bool> {
        let (bytes, filters) = self.0.split_at(BYTE_WORDS);
        match &probes.0 {
            ProbeSet::Byte(byte) => Some(bytes[byte_word(*byte)] & byte_bit(*byte) != 0),
            ProbeSet::Sequence {
                required,
                bigrams,
                grams,
            } => {
                if bytes
                    .iter()
                    .zip(required)
                    .any(|(seen, need)| seen & need != *need)
                {
                    return Some(false);
                }
                let (short_filter, long_filter) = filters.split_at(bigram_words(filters.len()));
                let excluded = grams.iter().any(|probe| probe.missing(long_filter))
                    || bigrams.iter().any(|probe| probe.missing(short_filter));
                excluded.then_some(false)
            }
        }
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
        let grams = words.clamp(1, (MAX_WORDS - BYTE_WORDS - MAX_BIGRAM_WORDS) as u64) as usize;
        let bigrams = grams
            .div_ceil(GRAM_WORDS_PER_BIGRAM_WORD)
            .min(MAX_BIGRAM_WORDS);
        BYTE_WORDS + bigrams + grams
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
        let (presence, filters) = self.summary.0.split_at_mut(BYTE_WORDS);
        let (bigrams, grams) = filters.split_at_mut(bigram_words(filters.len()));
        let mut gram = self.gram;
        for &byte in prefix {
            gram = roll(gram, byte);
            presence[byte_word(byte)] |= byte_bit(byte);
            if self.needed < GRAM_BYTES - 1 {
                Probe::bigram(gram as u16).mark(bigrams);
            }
            self.needed -= 1;
        }

        for &byte in rest {
            gram = roll(gram, byte);
            presence[byte_word(byte)] |= byte_bit(byte);
            Probe::bigram(gram as u16).mark(bigrams);
            Probe::gram(gram).mark(grams);
        }
        self.gram = gram;
    }

    pub(super) fn finish(self) -> Summary {
        self.summary
    }
}

fn bigram_words(filters: usize) -> usize {
    filters
        .div_ceil(GRAM_WORDS_PER_BIGRAM_WORD + 1)
        .min(MAX_BIGRAM_WORDS)
}

fn unfolded_word_count(size: u64, total: usize) -> usize {
    if size <= CHUNK_BYTES as u64 {
        BYTE_WORDS + bigram_words(total - BYTE_WORDS)
    } else {
        total
    }
}

fn packed_word_count(size: u64, total: usize) -> usize {
    let prefix = unfolded_word_count(size, total);
    prefix + (total - prefix).div_ceil(2)
}

fn byte_word(byte: u8) -> usize {
    usize::from(byte >> 6)
}

fn byte_bit(byte: u8) -> u64 {
    1 << (byte & 63)
}

pub(super) fn roll(gram: u64, byte: u8) -> u64 {
    ((gram << 8) | u64::from(byte)) & GRAM_MASK
}

pub(super) fn gram_hash(gram: u64) -> u64 {
    let hash = (gram ^ (gram >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

pub(super) fn gram_bits(hash: u64) -> u64 {
    (1 << ((hash >> 32) & 63)) | (1 << ((hash >> 38) & 63)) | (1 << ((hash >> 44) & 63))
}
